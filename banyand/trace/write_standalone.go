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

package trace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	obsservice "github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type writeCallback struct {
	l                   *logger.Logger
	schemaRepo          *schemaRepo
	pm                  protector.Memory
	drops               *common.WriteDrops
	maxDiskUsagePercent int
}

func setUpWriteCallback(l *logger.Logger, schemaRepo *schemaRepo, maxDiskUsagePercent int, pm protector.Memory,
	dropped meter.Counter,
) bus.MessageListener {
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
		return common.NewErrorWithStatus(modelv1.Status_STATUS_DISK_FULL, "trace is readonly because \"trace-retention-high-watermark\" is 0")
	}
	diskPercent := obsservice.GetPathUsedPercent(w.schemaRepo.path)
	if diskPercent < w.maxDiskUsagePercent {
		return nil
	}
	w.l.Warn().Int("maxPercent", w.maxDiskUsagePercent).Int("diskPercent", diskPercent).Msg("disk usage is too high, stop writing")
	return common.NewErrorWithStatus(modelv1.Status_STATUS_DISK_FULL, "disk usage is too high, stop writing")
}

// errTraceNotFound is the error a row for metadata is skipped for when this node has no trace
// definition for it. The schema is looked up before the group, so the group is checked here:
// a row for a group the node does not hold is counted as group_not_found, as stream and
// measure count it.
func errTraceNotFound(sr *schemaRepo, metadata *commonv1.Metadata) error {
	err := fmt.Errorf("cannot find trace definition: %s", metadata)
	if _, held := sr.LoadGroup(metadata.GetGroup()); !held {
		return common.NewRowDropError(common.DropReasonGroupNotFound, err)
	}
	return common.NewRowDropError(common.DropReasonSchemaNotFound, err)
}

func (w *writeCallback) handle(dst map[string]*tracesInGroup, writeEvent *tracev1.InternalWriteRequest,
	metadata *commonv1.Metadata, spec *tracev1.TagSpec,
) (map[string]*tracesInGroup, error) {
	stm, ok := w.schemaRepo.loadTrace(metadata)
	if !ok {
		return nil, errTraceNotFound(w.schemaRepo, metadata)
	}
	ts, err := rowTimestamp(stm, writeEvent.Request.Tags, spec)
	if err != nil {
		return nil, err
	}
	eg, err := w.prepareTracesInGroup(dst, metadata, ts)
	if err != nil {
		return nil, err
	}
	et, err := w.prepareTracesInTable(eg, writeEvent, ts)
	if err != nil {
		return nil, err
	}
	err = processTraces(w.schemaRepo, et, writeEvent, metadata, spec)
	if err != nil {
		return nil, err
	}
	return dst, nil
}

func (w *writeCallback) prepareTracesInGroup(dst map[string]*tracesInGroup, metadata *commonv1.Metadata, ts int64) (*tracesInGroup, error) {
	gn := metadata.Group
	tsdb, err := w.schemaRepo.loadTSDB(gn)
	if err != nil {
		return nil, common.NewRowDropError(common.DropReasonGroupNotFound, fmt.Errorf("cannot load tsdb for group %s: %w", gn, err))
	}

	eg, ok := dst[gn]
	if !ok {
		eg = &tracesInGroup{
			tsdb:     tsdb,
			tables:   make([]*tracesInTable, 0),
			segments: make([]storage.Segment[*tsTable, option], 0),
		}
		dst[gn] = eg
	}
	if eg.latestTS < ts {
		eg.latestTS = ts
	}
	return eg, nil
}

func (w *writeCallback) prepareTracesInTable(eg *tracesInGroup, writeEvent *tracev1.InternalWriteRequest, ts int64) (*tracesInTable, error) {
	var et *tracesInTable
	shardID := common.ShardID(writeEvent.ShardId)
	for i := range eg.tables {
		if eg.tables[i].timeRange.Contains(ts) && eg.tables[i].shardID == shardID {
			et = eg.tables[i]
			break
		}
	}

	if et == nil {
		var segment storage.Segment[*tsTable, option]
		for _, seg := range eg.segments {
			if seg.GetTimeRange().Contains(ts) {
				segment = seg
				break
			}
		}
		if segment == nil {
			var err error
			segment, err = eg.tsdb.CreateSegmentIfNotExist(time.Unix(0, ts))
			if err != nil {
				return nil, fmt.Errorf("cannot create segment: %w", err)
			}
			eg.segments = append(eg.segments, segment)
		}

		tstb, err := segment.CreateTSTableIfNotExist(shardID)
		if err != nil {
			return nil, fmt.Errorf("cannot create ts table: %w", err)
		}

		et = &tracesInTable{
			timeRange:   segment.GetTimeRange(),
			tsTable:     tstb,
			traces:      generateTraces(),
			segment:     segment,
			sidxReqsMap: make(map[string][]sidx.WriteRequest),
			seriesDocs: seriesDoc{
				docs:        make(index.Documents, 0),
				docIDsAdded: make(map[uint64]struct{}),
			},
			shardID: shardID,
		}
		et.traces.reset()
		eg.tables = append(eg.tables, et)
	}
	return et, nil
}

func traceSpanIDs(stm *trace, req *tracev1.WriteRequest, specMap map[string]int) (string, string, error) {
	traceIDIdx, err := getTagIndex(stm, stm.schema.TraceIdTagName, specMap)
	if err != nil {
		return "", "", err
	}
	spanIDIdx, err := getTagIndex(stm, stm.schema.SpanIdTagName, specMap)
	if err != nil {
		return "", "", err
	}
	if traceIDIdx >= len(req.Tags) || spanIDIdx >= len(req.Tags) {
		return "", "", fmt.Errorf("%s has %d tags, but the trace ID and span ID are at %d and %d", req.Metadata, len(req.Tags), traceIDIdx, spanIDIdx)
	}
	traceID := req.Tags[traceIDIdx].GetStr().GetValue()
	if traceID == "" {
		// Empty, or not a string. Stored without its ID, the span would fail every ordered query that reads its index entry.
		return "", "", fmt.Errorf("the trace ID of %s must be a non-empty string", req.Metadata)
	}
	return traceID, req.Tags[spanIDIdx].GetStr().GetValue(), nil
}

func validateTags(stm *trace, req *tracev1.WriteRequest, spec *tracev1.TagSpec) error {
	tLen := len(req.GetTags())
	if tLen < 1 {
		return fmt.Errorf("%s has no tag family", req)
	}
	if spec != nil {
		if tLen > len(spec.GetTagNames()) {
			return fmt.Errorf("request has more tags than spec: %d > %d", tLen, len(spec.GetTagNames()))
		}
	} else {
		if tLen > len(stm.schema.GetTags()) {
			return fmt.Errorf("%s has more tag than %s", req.Metadata, stm.schema)
		}
	}

	is := stm.indexSchema.Load().(indexSchema)
	if len(is.indexRuleLocators) > len(stm.GetSchema().GetTags()) {
		return fmt.Errorf("metadata crashed, tag rule length %d, tag length %d",
			len(is.indexRuleLocators), len(stm.GetSchema().GetTags()))
	}

	return nil
}

// buildRowTags returns encoded tags, their name lookup, and zero or one timestamp.
// An omitted timestamp contributes no timestamp, preserving partial-tag write behavior.
func buildRowTags(stm *trace, req *tracev1.WriteRequest, specMap map[string]int) ([]*tagValue, map[string]*tagValue, []int64) {
	tags := make([]*tagValue, 0, len(stm.schema.Tags))
	tagMap := make(map[string]*tagValue, len(stm.schema.Tags))
	var timestamps []int64
	tagSpecs := stm.GetSchema().GetTags()

	for i := range tagSpecs {
		tagSpec := tagSpecs[i]
		if tagSpec.Name == stm.schema.TraceIdTagName || tagSpec.Name == stm.schema.SpanIdTagName {
			continue
		}
		tagIdx, err := getTagIndex(stm, tagSpec.Name, specMap)
		var tagValue *modelv1.TagValue
		if err != nil || tagIdx >= len(req.Tags) {
			tagValue = pbv1.NullTagValue
		} else {
			tagValue = req.Tags[tagIdx]
		}
		if tagSpec.Name == stm.schema.TimestampTagName && tagValue != pbv1.NullTagValue {
			timestamps = append(timestamps, tagValue.GetTimestamp().AsTime().UnixNano())
		}
		tv := encodeTagValue(tagSpec.Name, tagSpec.Type, tagValue)
		tags = append(tags, tv)
		tagMap[tagSpec.Name] = tv
	}

	return tags, tagMap, timestamps
}

// buildSidxTags converts the stored tags of a span into secondary-index tags. Binary tags are
// kept only in core storage: they cannot be filtered and are never read back from the sidx.
func buildSidxTags(tags []*tagValue) []sidx.Tag {
	sidxTags := make([]sidx.Tag, 0, len(tags))
	for _, tag := range tags {
		if tag.valueType == pbv1.ValueTypeBinaryData {
			continue
		}
		if tag.valueArr != nil {
			sidxTags = append(sidxTags, sidx.Tag{
				Name:      tag.tag,
				ValueArr:  tag.valueArr,
				ValueType: tag.valueType,
			})
		} else {
			sidxTags = append(sidxTags, sidx.Tag{
				Name:      tag.tag,
				Value:     tag.value,
				ValueType: tag.valueType,
			})
		}
	}
	return sidxTags
}

func processIndexRules(stm *trace, req *tracev1.WriteRequest,
	traceID string, tagMap map[string]*tagValue, sidxTags []sidx.Tag, metadata *commonv1.Metadata, specMap map[string]int,
) (map[string][]sidx.WriteRequest, index.Documents, error) {
	sidxReqsMap := make(map[string][]sidx.WriteRequest)
	var seriesDocs index.Documents
	indexRules := stm.GetIndexRules()
	for _, indexRule := range indexRules {
		tagName := indexRule.Tags[len(indexRule.Tags)-1]
		tagIdx, err := getTagIndex(stm, tagName, specMap)
		if err != nil || tagIdx >= len(req.Tags) {
			continue
		}
		tv := tagMap[tagName]
		if tv == nil {
			continue
		}
		if tv.valueType != pbv1.ValueTypeInt64 && tv.valueType != pbv1.ValueTypeTimestamp {
			return nil, nil, fmt.Errorf("unsupported tag value type: %s", tv.tag)
		}

		var key int64
		if tv.valueType == pbv1.ValueTypeTimestamp {
			// For timestamp tags, get the unix nano timestamp as the key
			key = req.Tags[tagIdx].GetTimestamp().AsTime().UnixNano()
		} else {
			// For int64 tags, get the int value as the key
			key = req.Tags[tagIdx].GetInt().GetValue()
		}

		entityValues := make([]*modelv1.TagValue, 0, len(indexRule.Tags))
		for i, tagName := range indexRule.Tags {
			tagIdx, err := getTagIndex(stm, tagName, specMap)
			if err != nil || tagIdx >= len(req.Tags) {
				continue
			}
			if i == len(indexRule.Tags)-1 {
				break
			}
			entityValues = append(entityValues, req.Tags[tagIdx])
		}

		series := &pbv1.Series{
			Subject:      metadata.Name,
			EntityValues: entityValues,
		}
		if err := series.Marshal(); err != nil {
			return nil, nil, fmt.Errorf("cannot marshal series: %w", err)
		}

		// Filter sidxTags to remove tags that are in indexRule.Tags
		filteredSidxTags := make([]sidx.Tag, 0, len(sidxTags))
		for _, sidxTag := range sidxTags {
			shouldInclude := true
			for _, ruleTagName := range indexRule.Tags {
				if sidxTag.Name == ruleTagName {
					shouldInclude = false
					break
				}
			}
			if shouldInclude {
				filteredSidxTags = append(filteredSidxTags, sidxTag)
			}
		}

		// Add control bit at the first position for backward compatibility
		data := make([]byte, len(traceID)+1)
		data[0] = byte(idFormatV1) // Control bit indicating new format
		copy(data[1:], traceID)

		writeReq := sidx.WriteRequest{
			Data:     data,
			Tags:     filteredSidxTags,
			SeriesID: series.ID,
			Key:      key,
		}

		sidxName := indexRule.GetMetadata().GetName()
		sidxReqsMap[sidxName] = append(sidxReqsMap[sidxName], writeReq)

		seriesDocs = append(seriesDocs, index.Document{
			DocID:        uint64(series.ID),
			EntityValues: series.Buffer,
		})
	}

	return sidxReqsMap, seriesDocs, nil
}

func processTraces(schemaRepo *schemaRepo, tracesInTable *tracesInTable, writeEvent *tracev1.InternalWriteRequest,
	metadata *commonv1.Metadata, spec *tracev1.TagSpec,
) error {
	req := writeEvent.Request
	stm, ok := schemaRepo.loadTrace(metadata)
	if !ok {
		return fmt.Errorf("cannot find trace definition: %s", metadata)
	}
	if err := validateTags(stm, req, spec); err != nil {
		return err
	}
	specMap := buildSpecMap(spec)
	traceID, spanID, err := traceSpanIDs(stm, req, specMap)
	if err != nil {
		return err
	}
	tags, tagMap, timestamps := buildRowTags(stm, req, specMap)
	sidxTags := buildSidxTags(tags)
	sidxReqsMap, seriesDocs, err := processIndexRules(stm, req, traceID, tagMap, sidxTags, metadata, specMap)
	if err != nil {
		return err
	}
	for sidxName, sidxReqs := range sidxReqsMap {
		tracesInTable.sidxReqsMap[sidxName] = append(tracesInTable.sidxReqsMap[sidxName], sidxReqs...)
	}
	for _, doc := range seriesDocs {
		if _, existed := tracesInTable.seriesDocs.docIDsAdded[doc.DocID]; !existed {
			tracesInTable.seriesDocs.docs = append(tracesInTable.seriesDocs.docs, doc)
			tracesInTable.seriesDocs.docIDsAdded[doc.DocID] = struct{}{}
		}
	}
	tracesInTable.traces.traceIDs = append(tracesInTable.traces.traceIDs, traceID)
	tracesInTable.traces.spanIDs = append(tracesInTable.traces.spanIDs, spanID)
	tracesInTable.traces.spans = append(tracesInTable.traces.spans, req.Span)
	tracesInTable.traces.timestamps = append(tracesInTable.traces.timestamps, timestamps...)
	tracesInTable.traces.tags = append(tracesInTable.traces.tags, tags)
	return nil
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
	groups := make(map[string]*tracesInGroup)
	var metadata *commonv1.Metadata
	var spec *tracev1.TagSpec
	for i := range events {
		var writeEvent *tracev1.InternalWriteRequest
		switch e := events[i].(type) {
		case *tracev1.InternalWriteRequest:
			writeEvent = e
		case []byte:
			writeEvent = &tracev1.InternalWriteRequest{}
			if err := proto.Unmarshal(e, writeEvent); err != nil {
				w.l.Error().Err(err).RawJSON("written", e).Msg("fail to unmarshal event")
				w.drops.SkipRow(ctx, i, "", common.DropReasonDecode, fmt.Errorf("trace: cannot decode write event: %w", err))
				continue
			}
		default:
			w.l.Warn().Msg("invalid event data type")
			w.drops.SkipRow(ctx, i, "", common.DropReasonInvalidType, fmt.Errorf("trace: invalid event data type %T", e))
			continue
		}
		req := writeEvent.Request
		if req != nil && req.GetMetadata() != nil {
			metadata = req.GetMetadata()
		}
		if req != nil && req.GetTagSpec() != nil {
			spec = req.GetTagSpec()
		}
		newGroups, handleErr := w.handle(groups, writeEvent, metadata, spec)
		if handleErr != nil {
			w.l.Error().Err(handleErr).Msg("cannot handle write event")
			w.drops.SkipRow(ctx, i, metadata.GetGroup(), common.ReasonOf(handleErr), fmt.Errorf("trace %s/%s: %w", metadata.GetGroup(), metadata.GetName(), handleErr))
			continue
		}
		groups = newGroups
	}
	for groupName := range groups {
		g := groups[groupName]
		for j := range g.tables {
			es := g.tables[j]
			var sidxMemPartMap map[string]*sidx.MemPart
			for sidxName, sidxReqs := range es.sidxReqsMap {
				if len(sidxReqs) > 0 {
					var sidxInstance sidx.SIDX
					// Getting an instance that exists returns it, so the call may be retried.
					//nolint:contextcheck // local SIDX cache/init path eventually hits ref-count cleanup without meaningful context use
					err := common.RetryWrite(ctx, func() (getErr error) {
						sidxInstance, getErr = es.tsTable.getOrCreateSidx(sidxName)
						return getErr
					})
					if err != nil {
						w.l.Error().Err(err).Str("sidx", sidxName).Msg("cannot get or create sidx instance")
						common.RecordWriteFailure(ctx, fmt.Errorf("trace group %s: cannot get or create sidx %s: %w", groupName, sidxName, err))
						continue
					}
					minTS := es.timeRange.Start.UnixNano()
					maxTS := es.timeRange.End.UnixNano()
					var siMemPart *sidx.MemPart
					if siMemPart, err = sidxInstance.ConvertToMemPart(sidxReqs, es.timeRange.Start.UnixNano(), &minTS, &maxTS); err != nil {
						w.l.Error().Err(err).Str("sidx", sidxName).Msg("cannot write to secondary index")
						common.RecordWriteFailure(ctx, fmt.Errorf("trace group %s: cannot write sidx %s: %w", groupName, sidxName, err))
						continue
					}
					if sidxMemPartMap == nil {
						sidxMemPartMap = make(map[string]*sidx.MemPart)
					}
					sidxMemPartMap[sidxName] = siMemPart
				}
			}
			if len(es.seriesDocs.docs) > 0 {
				// A shutdown may have closed the segment while this write held it; the closed
				// index reports storage.ErrSegmentClosed, which is not retried.
				indexDB := es.segment.IndexDB()
				// A series document holds the entity only, so there is nothing to update in one that exists.
				// Inserting it again is a no-op, so the write may be retried.
				err := indexDB.Insert(es.seriesDocs.docs)
				if err != nil && !errors.Is(err, storage.ErrSegmentClosed) {
					err = common.RetryWrite(ctx, func() error { return indexDB.Insert(es.seriesDocs.docs) })
				}
				if err != nil {
					w.l.Error().Err(err).Msg("cannot write series index")
					common.RecordWriteFailure(ctx, fmt.Errorf("trace group %s: cannot write series index: %w", groupName, err))
				}
			}
			es.tsTable.mustAddTraces(es.traces, sidxMemPartMap)
			releaseTraces(es.traces)
		}
		if len(g.segments) > 0 {
			for _, segment := range g.segments {
				segment.DecRef()
			}
		}
		g.tsdb.Tick(g.latestTS)
	}
	return
}

func buildSpecMap(spec *tracev1.TagSpec) map[string]int {
	if spec == nil {
		return nil
	}
	specMap := make(map[string]int, 0)
	for i, name := range spec.GetTagNames() {
		specMap[name] = i
	}
	return specMap
}

// rowTimestamp returns the timestamp of a row in nanoseconds. A tag spec may name the timestamp tag
// at an index past the tags the row carries.
func rowTimestamp(stm *trace, tags []*modelv1.TagValue, spec *tracev1.TagSpec) (int64, error) {
	name := stm.schema.TimestampTagName
	idx, err := getTagIndex(stm, name, buildSpecMap(spec))
	if err != nil {
		return 0, err
	}
	if idx >= len(tags) {
		return 0, common.NewRowDropError(common.DropReasonInvalidTimestamp,
			fmt.Errorf("timestamp tag %q is at index %d but the row carries %d tags", name, idx, len(tags)))
	}
	t := tags[idx].GetTimestamp().AsTime().Local()
	if err = timestamp.Check(t); err != nil {
		return 0, common.NewRowDropError(common.DropReasonInvalidTimestamp, fmt.Errorf("invalid timestamp: %w", err))
	}
	return t.UnixNano(), nil
}

func getTagIndex(trace *trace, name string, specMap map[string]int) (int, error) {
	if specMap != nil {
		if idx, ok := specMap[name]; ok {
			return idx, nil
		}
		return -1, fmt.Errorf("tag %s not found in spec", name)
	}
	for i, tag := range trace.schema.Tags {
		if tag.Name == name {
			return i, nil
		}
	}
	return -1, fmt.Errorf("tag %s not found in trace %s", name, trace.name)
}

func encodeTagValue(name string, tagType databasev1.TagType, tagVal *modelv1.TagValue) *tagValue {
	tv := generateTagValue()
	tv.tag = name
	switch tagType {
	case databasev1.TagType_TAG_TYPE_INT:
		tv.valueType = pbv1.ValueTypeInt64
		if tagVal.GetInt() != nil {
			tv.value = convert.Int64ToBytes(tagVal.GetInt().GetValue())
		}
	case databasev1.TagType_TAG_TYPE_STRING:
		tv.valueType = pbv1.ValueTypeStr
		if tagVal.GetStr() != nil {
			tv.value = convert.StringToBytes(tagVal.GetStr().GetValue())
		}
	case databasev1.TagType_TAG_TYPE_DATA_BINARY:
		tv.valueType = pbv1.ValueTypeBinaryData
		if tagVal.GetBinaryData() != nil {
			tv.value = bytes.Clone(tagVal.GetBinaryData())
		}
	case databasev1.TagType_TAG_TYPE_INT_ARRAY:
		tv.valueType = pbv1.ValueTypeInt64Arr
		if tagVal.GetIntArray() == nil {
			return tv
		}
		tv.valueArr = make([][]byte, len(tagVal.GetIntArray().Value))
		for i := range tagVal.GetIntArray().Value {
			tv.valueArr[i] = convert.Int64ToBytes(tagVal.GetIntArray().Value[i])
		}
	case databasev1.TagType_TAG_TYPE_STRING_ARRAY:
		tv.valueType = pbv1.ValueTypeStrArr
		if tagVal.GetStrArray() == nil {
			return tv
		}
		tv.valueArr = make([][]byte, len(tagVal.GetStrArray().Value))
		for i := range tagVal.GetStrArray().Value {
			tv.valueArr[i] = []byte(tagVal.GetStrArray().Value[i])
		}
	case databasev1.TagType_TAG_TYPE_TIMESTAMP:
		tv.valueType = pbv1.ValueTypeTimestamp
		if tagVal.GetTimestamp() != nil {
			// Convert timestamp to 64-bit nanoseconds since epoch for efficient storage
			ts := tagVal.GetTimestamp()
			epochNanos := ts.Seconds*1e9 + int64(ts.Nanos)
			tv.value = convert.Int64ToBytes(epochNanos)
		}
	default:
		logger.Panicf("unsupported tag value type: %T", tagVal.GetValue())
	}
	return tv
}
