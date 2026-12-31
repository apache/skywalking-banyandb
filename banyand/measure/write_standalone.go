// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package measure

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	obsservice "github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

var subjectField = index.FieldKey{TagName: index.IndexModeName}

type writeCallback struct {
	l                   *logger.Logger
	schemaRepo          *schemaRepo
	pm                  protector.Memory
	drops               *common.WriteDrops
	maxDiskUsagePercent int
	// skipActiveSeries keeps the writes of this listener out of the active series count.
	skipActiveSeries bool
}

// withoutActiveSeries returns a copy of the write callback cb whose writes are not counted as active series.
func withoutActiveSeries(cb *writeCallback) bus.MessageListener {
	w := *cb
	w.skipActiveSeries = true
	return &w
}

func setUpWriteCallback(l *logger.Logger, schemaRepo *schemaRepo, maxDiskUsagePercent int, pm protector.Memory,
	dropped meter.Counter,
) *writeCallback {
	if maxDiskUsagePercent > 100 {
		maxDiskUsagePercent = 100
	}
	return &writeCallback{
		l:                   l,
		schemaRepo:          schemaRepo,
		maxDiskUsagePercent: maxDiskUsagePercent,
		pm:                  pm,
		drops:               common.NewWriteDrops[resourceSchema.Group](dropped, schemaRepo),
	}
}

func (w *writeCallback) CheckHealth() *common.Error {
	if w.pm != nil && w.pm.State() == protector.StateHigh {
		return common.NewErrorWithStatus(modelv1.Status_STATUS_SERVER_BUSY, "memory pressure is high, the batch is not written")
	}
	if w.maxDiskUsagePercent < 1 {
		return common.NewErrorWithStatus(modelv1.Status_STATUS_DISK_FULL, "measure is readonly because \"measure-retention-high-watermark\" is 0")
	}
	diskPercent := obsservice.GetPathUsedPercent(w.schemaRepo.path)
	if diskPercent < w.maxDiskUsagePercent {
		return nil
	}
	w.l.Warn().Int("maxPercent", w.maxDiskUsagePercent).Int("diskPercent", diskPercent).Msg("disk usage is too high, stop writing")
	return common.NewErrorWithStatus(modelv1.Status_STATUS_DISK_FULL, "disk usage is too high, stop writing")
}

func processDataPoint(dpt *dataPointsInTable, req *measurev1.WriteRequest, writeEvent *measurev1.InternalWriteRequest,
	stm *measure, is indexSchema, ts int64, metadata *commonv1.Metadata, spec *measurev1.DataPointSpec,
) (uint64, error) {
	series := &pbv1.Series{
		Subject:      metadata.Name,
		EntityValues: writeEvent.EntityValues,
	}
	if err := series.Marshal(); err != nil {
		return 0, fmt.Errorf("cannot marshal series: %w", err)
	}

	if stm.schema.IndexMode {
		fields := handleIndexMode(stm.schema, req, is.indexRuleLocators, spec)
		fields = appendEntityTagsToIndexFields(fields, stm, series)
		doc := index.Document{
			DocID:        uint64(series.ID),
			EntityValues: series.Buffer,
			Fields:       fields,
			Version:      req.DataPoint.Version,
			Timestamp:    ts,
		}

		if pos, exists := dpt.indexModeDocMap[doc.DocID]; exists {
			dpt.indexModeDocs[pos] = doc
		} else {
			dpt.indexModeDocMap[doc.DocID] = len(dpt.indexModeDocs)
			dpt.indexModeDocs = append(dpt.indexModeDocs, doc)
		}
		return uint64(series.ID), nil
	}

	fields := appendDataPoints(dpt, ts, series.ID, stm.GetSchema(), req, is.indexRuleLocators, spec)

	doc := index.Document{
		DocID:        uint64(series.ID),
		EntityValues: series.Buffer,
		Fields:       fields,
	}

	if pos, exists := dpt.metadataDocMap[doc.DocID]; exists {
		dpt.metadataDocs[pos] = doc
	} else {
		dpt.metadataDocMap[doc.DocID] = len(dpt.metadataDocs)
		dpt.metadataDocs = append(dpt.metadataDocs, doc)
	}
	return uint64(series.ID), nil
}

// handle stores the data point of writeEvent and, unless skipTopN, feeds it into Top-N aggregation.
func (w *writeCallback) handle(ctx context.Context, dst map[string]*dataPointsInGroup, writeEvent *measurev1.InternalWriteRequest,
	metadata *commonv1.Metadata, spec *measurev1.DataPointSpec, skipTopN bool,
) (map[string]*dataPointsInGroup, error) {
	req := writeEvent.Request
	t := req.DataPoint.Timestamp.AsTime().Local()
	if err := timestamp.Check(t); err != nil {
		return nil, common.NewRowDropError(common.DropReasonInvalidTimestamp, fmt.Errorf("invalid timestamp: %w", err))
	}
	ts := t.UnixNano()

	gn := metadata.Group
	tsdb, err := w.schemaRepo.loadTSDB(gn)
	if err != nil {
		return nil, common.NewRowDropError(common.DropReasonGroupNotFound, fmt.Errorf("cannot load tsdb for group %s: %w", gn, err))
	}
	dpg, ok := dst[gn]
	if !ok {
		dpg = &dataPointsInGroup{
			tsdb:     tsdb,
			tables:   make([]*dataPointsInTable, 0),
			segments: make([]storage.Segment[*tsTable, option], 0),
		}
		if !w.skipActiveSeries {
			dpg.activeSeries = storage.ActiveSeriesOf(tsdb)
		}
		dst[gn] = dpg
	}
	if dpg.latestTS < ts {
		dpg.latestTS = ts
	}

	var dpt *dataPointsInTable
	shardID := common.ShardID(writeEvent.ShardId)
	for i := range dpg.tables {
		if dpg.tables[i].timeRange.Contains(ts) && dpg.tables[i].shardID == shardID {
			dpt = dpg.tables[i]
			break
		}
	}
	stm, ok := w.schemaRepo.loadMeasure(metadata)
	if !ok {
		return nil, common.NewRowDropError(common.DropReasonSchemaNotFound, fmt.Errorf("cannot find measure definition: %s", metadata))
	}
	fLen := len(req.DataPoint.GetTagFamilies())
	if fLen < 1 {
		return nil, fmt.Errorf("%s has no tag family", metadata)
	}
	if fLen > len(stm.schema.GetTagFamilies()) {
		return nil, fmt.Errorf("%s has more tag families than %s", metadata, stm.schema)
	}
	is := stm.indexSchema.Load().(indexSchema)
	if len(is.indexRuleLocators.TagFamilyTRule) != len(stm.GetSchema().GetTagFamilies()) {
		logger.Panicf("metadata crashed, tag family rule length %d, tag family length %d",
			len(is.indexRuleLocators.TagFamilyTRule), len(stm.GetSchema().GetTagFamilies()))
	}

	if dpt == nil {
		var segment storage.Segment[*tsTable, option]
		for _, seg := range dpg.segments {
			if seg.GetTimeRange().Contains(ts) {
				segment = seg
			}
		}
		if segment == nil {
			segment, err = tsdb.CreateSegmentIfNotExist(t)
			if err != nil {
				return nil, fmt.Errorf("cannot create segment: %w", err)
			}
			dpg.segments = append(dpg.segments, segment)
		}
		var tstb *tsTable
		tstb, err = segment.CreateTSTableIfNotExist(shardID)
		if err != nil {
			return nil, fmt.Errorf("cannot create ts table: %w", err)
		}
		dpt = newDpt(segment, segment.GetTimeRange(), stm.schema.IndexMode, tstb, shardID)
		dpg.tables = append(dpg.tables, dpt)
	}

	countActive := stm.countActiveSeries && dpg.activeSeries != nil
	before := len(dpt.metadataDocs) + len(dpt.indexModeDocs)
	sid, err := processDataPoint(dpt, req, writeEvent, stm, is, ts, metadata, spec)
	if err != nil {
		return nil, err
	}
	if countActive && len(dpt.metadataDocs)+len(dpt.indexModeDocs) > before {
		if dpt.activeSeriesIDs == nil {
			dpt.activeSeriesIDs = generateActiveSeriesIDs()
		}
		*dpt.activeSeriesIDs = append(*dpt.activeSeriesIDs, sid)
	}
	if !skipTopN {
		w.schemaRepo.inFlow(ctx, stm.GetSchema(), sid, writeEvent.EntityValues, req.DataPoint, spec)
	}
	return dst, nil
}

func appendDataPoints(dest *dataPointsInTable, ts int64, sid common.SeriesID, schema *databasev1.Measure,
	req *measurev1.WriteRequest, locator partition.IndexRuleLocator, spec *measurev1.DataPointSpec,
) []index.Field {
	tagFamily, fields := handleTagFamily(schema, req, locator, spec)
	if dest.dataPoints == nil {
		dest.dataPoints = generateDataPoints()
		dest.dataPoints.reset()
	}
	dataPoints := dest.dataPoints
	dataPoints.tagFamilies = append(dataPoints.tagFamilies, tagFamily)
	dataPoints.timestamps = append(dataPoints.timestamps, ts)
	dataPoints.versions = append(dataPoints.versions, req.DataPoint.Version)
	dataPoints.seriesIDs = append(dataPoints.seriesIDs, sid)

	var specFieldMap map[string]int
	if spec != nil {
		specFieldMap = make(map[string]int)
		for i, fieldName := range spec.GetFieldNames() {
			specFieldMap[fieldName] = i
		}
	}

	field := nameValues{}
	for i := range schema.GetFields() {
		schemaField := schema.GetFields()[i]
		var v *modelv1.FieldValue
		if spec != nil {
			if specIdx, ok := specFieldMap[schemaField.GetName()]; ok && specIdx < len(req.DataPoint.Fields) {
				v = req.DataPoint.Fields[specIdx]
			} else {
				v = pbv1.NullFieldValue
			}
		} else {
			if len(req.DataPoint.Fields) <= i {
				v = pbv1.NullFieldValue
			} else {
				v = req.DataPoint.Fields[i]
			}
		}
		field.values = append(field.values, encodeFieldValue(
			schemaField.GetName(),
			schemaField.FieldType,
			v,
		))
	}
	dataPoints.fields = append(dataPoints.fields, field)

	dest.dataPoints = dataPoints
	return fields
}

func newDpt(segment storage.Segment[*tsTable, option], timeRange timestamp.TimeRange,
	indexMode bool, tstb *tsTable, shardID common.ShardID,
) *dataPointsInTable {
	dpt := &dataPointsInTable{
		timeRange:      timeRange,
		tsTable:        tstb,
		metadataDocMap: make(map[uint64]int),
		segment:        segment,
		shardID:        shardID,
	}
	if indexMode {
		dpt.indexModeDocMap = make(map[uint64]int)
	}

	return dpt
}

func handleTagFamily(schema *databasev1.Measure, req *measurev1.WriteRequest,
	locator partition.IndexRuleLocator, spec *measurev1.DataPointSpec,
) ([]nameValues, []index.Field) {
	tagFamilies := make([]nameValues, 0, len(schema.TagFamilies))
	specFamilyMap, specTagMaps := buildSpecMaps(spec)

	var fields []index.Field
	for i := range schema.GetTagFamilies() {
		tagFamilySpec := schema.GetTagFamilies()[i]
		tfr := locator.TagFamilyTRule[i]
		srcFamily, specTagMap := getSourceFamilyAndTagMap(spec, tagFamilySpec, req, i, specFamilyMap, specTagMaps)

		tf := nameValues{
			name: tagFamilySpec.Name,
		}
		for j := range tagFamilySpec.Tags {
			t := tagFamilySpec.Tags[j]

			var tagValue *modelv1.TagValue
			if spec != nil {
				if srcFamily != nil && specTagMap != nil {
					if srcTagIdx, ok := specTagMap[t.Name]; ok && srcTagIdx < len(srcFamily.Tags) {
						tagValue = srcFamily.Tags[srcTagIdx]
					}
				}
				if tagValue == nil {
					tagValue = pbv1.NullTagValue
				}
			} else {
				if srcFamily == nil || len(srcFamily.Tags) <= j {
					tagValue = pbv1.NullTagValue
				} else {
					tagValue = srcFamily.Tags[j]
				}
			}

			encodeTagValue := encodeTagValue(t.Name, t.Type, tagValue)
			r, ok := tfr[t.Name]
			if ok {
				fieldKey := index.FieldKey{}
				fieldKey.IndexRuleID = r.GetMetadata().GetId()
				fieldKey.Analyzer = r.Analyzer
				if encodeTagValue.value != nil {
					f := index.NewBytesField(fieldKey, encodeTagValue.value)
					f.Store = true
					f.Index = true
					f.NoSort = r.GetNoSort()
					f.MarkNumericTag(t.Type, tagValue)
					fields = append(fields, f)
				} else {
					for _, val := range encodeTagValue.valueArr {
						f := index.NewBytesField(fieldKey, val)
						f.Store = true
						f.Index = true
						f.NoSort = r.GetNoSort()
						fields = append(fields, f)
					}
				}
				releaseNameValue(encodeTagValue)
				continue
			}
			_, isEntity := locator.EntitySet[t.Name]
			if isEntity {
				releaseNameValue(encodeTagValue)
				continue
			}
			tf.values = append(tf.values, encodeTagValue)
		}
		if len(tf.values) > 0 {
			tagFamilies = append(tagFamilies, tf)
		}
	}
	return tagFamilies, fields
}

func handleIndexMode(schema *databasev1.Measure, req *measurev1.WriteRequest,
	locator partition.IndexRuleLocator, spec *measurev1.DataPointSpec,
) []index.Field {
	specFamilyMap, specTagMaps := buildSpecMaps(spec)

	var fields []index.Field
	for i := range schema.GetTagFamilies() {
		tagFamilySpec := schema.GetTagFamilies()[i]
		tfr := locator.TagFamilyTRule[i]
		srcFamily, specTagMap := getSourceFamilyAndTagMap(spec, tagFamilySpec, req, i, specFamilyMap, specTagMaps)

		for j := range tagFamilySpec.Tags {
			t := tagFamilySpec.Tags[j]

			var tagValue *modelv1.TagValue
			if spec != nil {
				if srcFamily != nil && specTagMap != nil {
					if srcTagIdx, ok := specTagMap[t.Name]; ok && srcTagIdx < len(srcFamily.Tags) {
						tagValue = srcFamily.Tags[srcTagIdx]
					}
				}
				if tagValue == nil {
					tagValue = pbv1.NullTagValue
				}
			} else {
				if srcFamily == nil || len(srcFamily.Tags) <= j {
					tagValue = pbv1.NullTagValue
				} else {
					tagValue = srcFamily.Tags[j]
				}
			}

			encodeTagValue := encodeTagValue(t.Name, t.Type, tagValue)
			r, toIndex := tfr[t.Name]
			fieldKey := index.FieldKey{}
			if toIndex {
				fieldKey.IndexRuleID = r.GetMetadata().GetId()
				fieldKey.Analyzer = r.Analyzer
			} else {
				fieldKey.TagName = t.Name
			}
			if encodeTagValue.value != nil {
				f := index.NewBytesField(fieldKey, encodeTagValue.value)
				f.Store = true
				f.Index = toIndex
				f.NoSort = r.GetNoSort()
				if toIndex {
					f.MarkNumericTag(t.Type, tagValue)
				}
				fields = append(fields, f)
			} else {
				for _, val := range encodeTagValue.valueArr {
					f := index.NewBytesField(fieldKey, val)
					f.Store = true
					f.Index = toIndex
					f.NoSort = r.GetNoSort()
					fields = append(fields, f)
				}
			}
			releaseNameValue(encodeTagValue)
		}
	}
	return fields
}

func appendEntityTagsToIndexFields(fields []index.Field, stm *measure, series *pbv1.Series) []index.Field {
	f := index.NewStringField(subjectField, series.Subject)
	f.Index = true
	f.NoSort = true
	fields = append(fields, f)
	is := stm.indexSchema.Load().(indexSchema)
	for i := range stm.schema.Entity.TagNames {
		if _, exists := is.indexTagMap[stm.schema.Entity.TagNames[i]]; exists {
			continue
		}
		tagName := stm.schema.Entity.TagNames[i]
		var t *databasev1.TagSpec
		for j := range stm.schema.TagFamilies {
			for k := range stm.schema.TagFamilies[j].Tags {
				if stm.schema.TagFamilies[j].Tags[k].Name == tagName {
					t = stm.schema.TagFamilies[j].Tags[k]
				}
			}
		}

		encodeTagValue := encodeTagValue(
			t.Name,
			t.Type,
			series.EntityValues[i])
		if encodeTagValue.value != nil {
			f = index.NewBytesField(index.FieldKey{TagName: index.IndexModeEntityTagPrefix + t.Name}, encodeTagValue.value)
			f.Index = true
			f.NoSort = true
			fields = append(fields, f)
		}
		releaseNameValue(encodeTagValue)
	}
	return fields
}

// decodeWriteEvent returns the write request an event carries and whether it skips Top-N
// aggregation, which only a data import's in-process write does.
// errInvalidEventType is the error decodeWriteEvent returns for an event of a type a measure
// write does not take.
var errInvalidEventType = errors.New("invalid event data type")

func decodeWriteEvent(event any) (*measurev1.InternalWriteRequest, bool, error) {
	switch e := event.(type) {
	case *measurev1.InternalWriteRequest:
		return e, false, nil
	case *data.ImportedMeasureWrite:
		return e.InternalWriteRequest, true, nil
	case []byte:
		writeEvent := &measurev1.InternalWriteRequest{}
		if err := proto.Unmarshal(e, writeEvent); err != nil {
			return nil, false, fmt.Errorf("unmarshal event: %w", err)
		}
		return writeEvent, false, nil
	default:
		return nil, false, fmt.Errorf("%w %T", errInvalidEventType, event)
	}
}

func (w *writeCallback) Rev(ctx context.Context, message bus.Message) (resp bus.Message) {
	events, ok := message.Data().([]any)
	if !ok {
		w.l.Warn().Msg("invalid event data type")
		w.drops.SkipMessage(ctx, common.DropReasonInvalidType)
		return
	}
	if len(events) < 1 {
		w.l.Warn().Msg("empty event")
		return
	}
	groups := make(map[string]*dataPointsInGroup)
	var metadata *commonv1.Metadata
	var spec *measurev1.DataPointSpec
	for i := range events {
		writeEvent, skipTopN, err := decodeWriteEvent(events[i])
		if err != nil {
			w.l.Error().Err(err).Msg("cannot decode write event")
			reason := common.DropReasonDecode
			if errors.Is(err, errInvalidEventType) {
				reason = common.DropReasonInvalidType
			}
			w.drops.SkipRow(ctx, i, "", reason, fmt.Errorf("measure: cannot decode write event: %w", err))
			continue
		}
		req := writeEvent.Request
		if req != nil && req.GetMetadata() != nil {
			metadata = req.GetMetadata()
		}
		if req != nil && req.GetDataPointSpec() != nil {
			spec = req.GetDataPointSpec()
		}
		newGroups, handleErr := w.handle(ctx, groups, writeEvent, metadata, spec, skipTopN)
		if handleErr != nil {
			w.l.Error().Err(handleErr).RawJSON("written", logger.Proto(writeEvent)).Msg("cannot handle write event")
			w.drops.SkipRow(ctx, i, metadata.GetGroup(), common.ReasonOf(handleErr), fmt.Errorf("measure %s/%s: %w", metadata.GetGroup(), metadata.GetName(), handleErr))
			continue
		}
		groups = newGroups
	}
	for groupName := range groups {
		g := groups[groupName]
		for j := range g.tables {
			dps := g.tables[j]
			if dps.tsTable != nil && dps.dataPoints != nil {
				dps.tsTable.mustAddDataPoints(dps.dataPoints)
			}
			if dps.dataPoints != nil {
				releaseDataPoints(dps.dataPoints)
			}
			if dps.activeSeriesIDs != nil {
				g.activeSeries.AddIDs(dps.shardID, *dps.activeSeriesIDs)
				releaseActiveSeriesIDs(dps.activeSeriesIDs)
				dps.activeSeriesIDs = nil
			}
			if len(dps.metadataDocs) == 0 && len(dps.indexModeDocs) == 0 {
				continue
			}
			// A shutdown may have closed the segment while this write held it; the closed
			// index reports storage.ErrSegmentClosed, which is not retried.
			indexDB := dps.segment.IndexDB()
			if len(dps.metadataDocs) > 0 {
				// Inserting a series that exists is a no-op, so the write may be retried.
				err := indexDB.Insert(dps.metadataDocs)
				if err != nil && !errors.Is(err, storage.ErrSegmentClosed) {
					err = common.RetryWrite(ctx, func() error { return indexDB.Insert(dps.metadataDocs) })
				}
				if err != nil {
					w.l.Error().Err(err).Msg("cannot write metadata")
					common.RecordWriteFailure(ctx, fmt.Errorf("measure group %s: cannot write series metadata: %w", groupName, err))
				}
			}
			if len(dps.indexModeDocs) > 0 {
				// Documents are upserted, so the write may be retried.
				err := indexDB.Update(dps.indexModeDocs)
				if err != nil && !errors.Is(err, storage.ErrSegmentClosed) {
					err = common.RetryWrite(ctx, func() error { return indexDB.Update(dps.indexModeDocs) })
				}
				if err != nil {
					w.l.Error().Err(err).Msg("cannot write index")
					common.RecordWriteFailure(ctx, fmt.Errorf("measure group %s: cannot write index-mode documents: %w", groupName, err))
				}
			}
		}
		for _, segment := range g.segments {
			segment.DecRef()
		}
		g.tsdb.Tick(g.latestTS)
	}
	return
}

// fieldTypeToValueType returns the type encodeFieldValue stores a field of fieldType with.
func fieldTypeToValueType(fieldType databasev1.FieldType) pbv1.ValueType {
	switch fieldType {
	case databasev1.FieldType_FIELD_TYPE_INT:
		return pbv1.ValueTypeInt64
	case databasev1.FieldType_FIELD_TYPE_FLOAT:
		return pbv1.ValueTypeFloat64
	case databasev1.FieldType_FIELD_TYPE_STRING:
		return pbv1.ValueTypeStr
	case databasev1.FieldType_FIELD_TYPE_DATA_BINARY:
		return pbv1.ValueTypeBinaryData
	default:
		return pbv1.ValueTypeUnknown
	}
}

func encodeFieldValue(name string, fieldType databasev1.FieldType, fieldValue *modelv1.FieldValue) *nameValue {
	nv := &nameValue{name: name}
	switch fieldType {
	case databasev1.FieldType_FIELD_TYPE_INT:
		nv.valueType = pbv1.ValueTypeInt64
		if fieldValue.GetInt() != nil {
			nv.value = convert.Int64ToBytes(fieldValue.GetInt().GetValue())
		}
	case databasev1.FieldType_FIELD_TYPE_FLOAT:
		nv.valueType = pbv1.ValueTypeFloat64
		if fieldValue.GetFloat() != nil {
			nv.value = convert.Float64ToBytes(fieldValue.GetFloat().GetValue())
		}
	case databasev1.FieldType_FIELD_TYPE_STRING:
		nv.valueType = pbv1.ValueTypeStr
		if fieldValue.GetStr() != nil {
			nv.value = []byte(fieldValue.GetStr().GetValue())
		}
	case databasev1.FieldType_FIELD_TYPE_DATA_BINARY:
		nv.valueType = pbv1.ValueTypeBinaryData
		if fieldValue.GetBinaryData() != nil {
			nv.value = bytes.Clone(fieldValue.GetBinaryData())
		}
	default:
		logger.Panicf("unsupported field value type: %T", fieldValue.GetValue())
	}
	return nv
}

func buildSpecMaps(spec *measurev1.DataPointSpec) (map[string]int, map[string]map[string]int) {
	if spec == nil {
		return nil, nil
	}
	specFamilyMap := make(map[string]int)
	specTagMaps := make(map[string]map[string]int)
	for i, specFamily := range spec.GetTagFamilySpec() {
		specFamilyMap[specFamily.GetName()] = i
		tagMap := make(map[string]int)
		for j, tagName := range specFamily.GetTagNames() {
			tagMap[tagName] = j
		}
		specTagMaps[specFamily.GetName()] = tagMap
	}
	return specFamilyMap, specTagMaps
}

func getSourceFamilyAndTagMap(spec *measurev1.DataPointSpec, tagFamilySpec *databasev1.TagFamilySpec,
	req *measurev1.WriteRequest, i int, specFamilyMap map[string]int,
	specTagMaps map[string]map[string]int,
) (*modelv1.TagFamilyForWrite, map[string]int) {
	var srcFamily *modelv1.TagFamilyForWrite
	var specTagMap map[string]int
	if spec != nil {
		specIdx, ok := specFamilyMap[tagFamilySpec.Name]
		if ok && specIdx < len(req.DataPoint.TagFamilies) {
			srcFamily = req.DataPoint.TagFamilies[specIdx]
		}
		specTagMap = specTagMaps[tagFamilySpec.Name]
	} else if len(req.DataPoint.TagFamilies) > i {
		srcFamily = req.DataPoint.TagFamilies[i]
	}
	return srcFamily, specTagMap
}

func encodeTagValue(name string, tagType databasev1.TagType, tagValue *modelv1.TagValue) *nameValue {
	nv := generateNameValue()
	nv.name = name
	switch tagType {
	case databasev1.TagType_TAG_TYPE_INT:
		nv.valueType = pbv1.ValueTypeInt64
		if tagValue.GetInt() != nil {
			nv.value = convert.Int64ToBytes(tagValue.GetInt().GetValue())
		}
	case databasev1.TagType_TAG_TYPE_STRING:
		nv.valueType = pbv1.ValueTypeStr
		if tagValue.GetStr() != nil {
			nv.value = convert.StringToBytes(tagValue.GetStr().GetValue())
		}
	case databasev1.TagType_TAG_TYPE_DATA_BINARY:
		nv.valueType = pbv1.ValueTypeBinaryData
		if tagValue.GetBinaryData() != nil {
			nv.value = bytes.Clone(tagValue.GetBinaryData())
		}
	case databasev1.TagType_TAG_TYPE_INT_ARRAY:
		nv.valueType = pbv1.ValueTypeInt64Arr
		if tagValue.GetIntArray() == nil {
			return nv
		}
		nv.valueArr = make([][]byte, len(tagValue.GetIntArray().Value))
		for i := range tagValue.GetIntArray().Value {
			nv.valueArr[i] = convert.Int64ToBytes(tagValue.GetIntArray().Value[i])
		}
	case databasev1.TagType_TAG_TYPE_STRING_ARRAY:
		nv.valueType = pbv1.ValueTypeStrArr
		if tagValue.GetStrArray() == nil {
			return nv
		}
		nv.valueArr = make([][]byte, len(tagValue.GetStrArray().Value))
		for i := range tagValue.GetStrArray().Value {
			nv.valueArr[i] = []byte(tagValue.GetStrArray().Value[i])
		}
	default:
		logger.Panicf("unsupported tag value type: %T", tagValue.GetValue())
	}
	return nv
}
