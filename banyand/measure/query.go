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
	"container/heap"
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/pkg/errors"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/document"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/posting/roaring"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/panicdiag"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	preloadSize    = 100
	checkDoneEvery = 128
)

var nilResult = model.MeasureQueryResult(nil)

var queryResultTracker = pool.RegisterTracker("measure.queryResult")

// Query allow to retrieve measure data points.
type Query interface {
	LoadGroup(name string) (resourceSchema.Group, bool)
	Measure(measure *commonv1.Metadata) (Measure, error)
	GetRemovalSegmentsTimeRange(group string) *timestamp.TimeRange
}

// Measure allows inspecting measure data points' details.
type Measure interface {
	Query(ctx context.Context, opts model.MeasureQueryOptions) (model.MeasureQueryResult, error)
	GetSchema() *databasev1.Measure
	GetIndexRules() []*databasev1.IndexRule
}

var _ Measure = (*measure)(nil)

type queryOptions struct {
	schemaTagTypes   map[string]pbv1.ValueType
	schemaFieldTypes map[string]pbv1.ValueType
	model.MeasureQueryOptions
	vectorized   vmeasure.VectorizedConfig
	minTimestamp int64
	maxTimestamp int64
}

type topNQueryOptions struct {
	sortDirection modelv1.Sort
	number        int32
	fieldType     databasev1.FieldType
}

func (m *measure) Query(ctx context.Context, mqo model.MeasureQueryOptions) (mqr model.MeasureQueryResult, err error) {
	startTime := time.Now()
	ctx = panicdiag.WithBreadcrumb(ctx, "start measure query", "measure", map[string]string{
		"group":   m.group,
		"measure": mqo.Name,
	})
	defer func() {
		if m.queryMetrics != nil {
			m.queryMetrics.queryLatency.Observe(time.Since(startTime).Seconds())
			if err != nil {
				m.queryMetrics.queryErrors.Inc(1)
			}
		}
	}()

	if validateErr := validateMeasureQueryOptions(mqo); validateErr != nil {
		return nil, validateErr
	}

	var tsdb storage.TSDB[*tsTable, option]
	db := m.tsdb.Load()
	if db == nil {
		tsdb, err = m.schemaRepo.loadTSDB(m.group)
		if err != nil {
			return nil, err
		}
		m.tsdb.Store(tsdb)
	} else {
		tsdb = db.(storage.TSDB[*tsTable, option])
	}

	segments, err := tsdb.SelectSegments(*mqo.TimeRange, true)
	if err != nil {
		return nil, err
	}
	if len(segments) < 1 {
		return nilResult, nil
	}
	ctx = panicdiag.WithBreadcrumb(ctx, "selected measure segments", "measure", map[string]string{
		"group":    m.group,
		"segments": fmt.Sprintf("%d", len(segments)),
	})
	segmentsNeedRelease := true
	defer func() {
		if !segmentsNeedRelease {
			return
		}
		for i := range segments {
			segments[i].DecRef()
		}
	}()

	if m.schema.IndexMode {
		segmentsNeedRelease = false
		ctx = panicdiag.WithBreadcrumb(ctx, "build indexed measure query result", "measure", map[string]string{
			"group":   m.group,
			"measure": mqo.Name,
		})
		return m.buildIndexQueryResult(ctx, mqo, segments, tsdb.ShardNum())
	}

	if validateErr := validateMeasureEntities(mqo); validateErr != nil {
		return nil, validateErr
	}

	series := make([]*pbv1.Series, len(mqo.Entities))
	for i := range mqo.Entities {
		series[i] = &pbv1.Series{
			Subject:      mqo.Name,
			EntityValues: mqo.Entities[i],
		}
	}

	if limitsSeries(mqo) {
		return m.queryLimitedSeries(ctx, mqo, series, segments, &segmentsNeedRelease)
	}
	result, _, err := m.queryRound(ctx, mqo, series, segments, 0)
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nilResult, nil
	}
	result.segments = segments
	segmentsNeedRelease = false
	m.finishResult(result, mqo)
	return result, nil
}

// schemaValueTypes returns the type the schema has now for each tag and field.
func schemaValueTypes(schema *databasev1.Measure) (tagTypes, fieldTypes map[string]pbv1.ValueType) {
	tagTypes = make(map[string]pbv1.ValueType)
	for _, tf := range schema.GetTagFamilies() {
		for _, tag := range tf.GetTags() {
			if vt := pbv1.TagValueSpecToValueType(tag.GetType()); vt != pbv1.ValueTypeUnknown {
				tagTypes[tag.GetName()] = vt
			}
		}
	}
	fieldTypes = make(map[string]pbv1.ValueType, len(schema.GetFields()))
	for _, field := range schema.GetFields() {
		if vt := pbv1.FieldTypeToValueType(field.GetFieldType()); vt != pbv1.ValueTypeUnknown {
			fieldTypes[field.GetName()] = vt
		}
	}
	return tagTypes, fieldTypes
}

// queryRound runs the series search and the block scan of a normal-mode query once, with the series search limited to
// seriesLimit series (0 asks for every series). It returns a nil result when no series matches. The result holds no
// reference to the segments: the caller keeps them, and hands them to the result it accepts. moreSeries reports that the
// series list is a proper prefix of the series the query matches.
func (m *measure) queryRound(ctx context.Context, mqo model.MeasureQueryOptions, series []*pbv1.Series,
	segments []storage.Segment[*tsTable, option], seriesLimit int,
) (_ *queryResult, moreSeries bool, err error) {
	sids, tables, tableShardIDs, caches, storedIndexValue, newTagProjection, moreSeries, err := m.searchSeriesListLimited(
		ctx, series, mqo, segments, seriesLimit)
	if err != nil {
		return nil, false, err
	}
	if len(sids) < 1 {
		return nil, false, nil
	}
	ctx = panicdiag.WithBreadcrumb(ctx, "resolved measure series", "measure", map[string]string{
		"group":  m.group,
		"series": fmt.Sprintf("%d", len(sids)),
	})
	result := &queryResult{
		ctx:              ctx,
		qm:               m.queryMetrics,
		tagProjection:    mqo.TagProjection,
		storedIndexValue: storedIndexValue,
		dp:               m.decodePool,
	}
	queryResultTracker.Acquire(result)
	queriesStarted.Add(1)
	if m.queryMetrics != nil {
		m.queryMetrics.totalQueryResultStarted.Inc(1)
	}
	defer func() {
		if err != nil {
			result.Release()
		}
	}()
	mqo.TagProjection = newTagProjection
	if mqo.Name == TopNSchemaName {
		// The blocks tell which rankings the rows belong to. The result takes the tag from the series index.
		mqo.TagProjection = []model.TagProjection{{Family: TopNTagFamily, Names: []string{topNParametersTag}}}
	}

	schemaTagTypes, schemaFieldTypes := schemaValueTypes(m.schema)

	var parts []partRef
	qo := queryOptions{
		MeasureQueryOptions: mqo,
		schemaTagTypes:      schemaTagTypes,
		schemaFieldTypes:    schemaFieldTypes,
		minTimestamp:        mqo.TimeRange.Start.UnixNano(),
		maxTimestamp:        mqo.TimeRange.End.UnixNano(),
		vectorized:          m.vectorized,
	}
	var n int
	for i := range tables {
		s := tables[i].currentSnapshot()
		if s == nil {
			continue
		}
		parts, n = s.getParts(parts, caches[i], tableShardIDs[i], qo.minTimestamp, qo.maxTimestamp)
		if n < 1 {
			s.decRef()
			continue
		}
		result.snapshots = append(result.snapshots, s)
	}

	ctx = panicdiag.WithBreadcrumb(ctx, "search measure blocks", "measure", map[string]string{
		"group": m.group,
		"parts": fmt.Sprintf("%d", len(parts)),
	})
	if err = m.searchBlocks(ctx, result, sids, parts, qo); err != nil {
		return nil, false, err
	}

	applyMeasureQueryOrdering(mqo, result)
	applyTopNOptions(mqo, result)
	return result, moreSeries, nil
}

// finishResult records the metrics of the result a normal-mode query returns and builds its batch schema.
func (m *measure) finishResult(result *queryResult, mqo model.MeasureQueryOptions) {
	if m.queryMetrics != nil {
		m.queryMetrics.resultPoints.Observe(float64(len(result.data)))
	}

	// Build the columnar BatchSchema once for PullBatch consumers (G5b).
	// IMPORTANT: use result.tagProjection (the *original* projection
	// captured before the entity/index tag strip) rather than mqo —
	// mqo.TagProjection was rewritten to newTagProjection by queryRound and no
	// longer carries entity-tag slots that the row path's copyAllTo
	// fills via storedIndexValue. The batch path's column layout must
	// match the vec adapter's expectation, which is the original
	// projection. Falls back to nil on schema-build failure; PullBatch
	// checks for nil and returns a clean error rather than degrading
	// the row-path Pull().
	// Thread GroupBy + Agg through so BuildBatchSchema emits native
	// column types for the agg-relevant columns. Every projected tag and
	// field whose schema type maps cleanly is a native typed column the
	// storage decoders (banyand/measure/batch_decode.go) fill without
	// building protobuf wrappers; only unmapped projections stay passthrough.
	result.batchSchema, _ = vmeasure.BuildBatchSchema(m.schema, model.MeasureQueryOptions{
		TagProjection:   result.tagProjection,
		FieldProjection: mqo.FieldProjection,
		GroupBy:         mqo.GroupBy,
		Agg:             mqo.Agg,
	})
}

func validateMeasureQueryOptions(mqo model.MeasureQueryOptions) error {
	if mqo.TimeRange == nil {
		return errors.New("invalid query options: timeRange are required")
	}
	if len(mqo.TagProjection) == 0 && len(mqo.FieldProjection) == 0 {
		return errors.New("invalid query options: tagProjection or fieldProjection is required")
	}
	return nil
}

func validateMeasureEntities(mqo model.MeasureQueryOptions) error {
	if len(mqo.Entities) < 1 {
		return errors.New("invalid query options: series is required")
	}
	return nil
}

func applyMeasureQueryOrdering(mqo model.MeasureQueryOptions, result *queryResult) {
	if mqo.Order == nil {
		result.ascTS = true
		result.orderByTS = true
		return
	}
	if mqo.Order.Sort == modelv1.Sort_SORT_ASC || mqo.Order.Sort == modelv1.Sort_SORT_UNSPECIFIED {
		result.ascTS = true
	}
	result.orderByTS = mqo.Order.Type == index.OrderByTypeTime
	result.aggregatesSeries = mqo.Agg != nil && mqo.Order.Type == index.OrderByTypeSeries
}

func applyTopNOptions(mqo model.MeasureQueryOptions, result *queryResult) {
	if mqo.Name != TopNSchemaName {
		return
	}
	result.topNQueryOptions = &topNQueryOptions{
		sortDirection: mqo.Sort,
		number:        mqo.Number,
		fieldType:     mqo.TopNFieldType,
	}
}

func (m *measure) searchSeriesList(ctx context.Context, series []*pbv1.Series, mqo model.MeasureQueryOptions,
	segments []storage.Segment[*tsTable, option],
) (sl []common.SeriesID, tables []*tsTable, tableShardIDs []common.ShardID, caches []storage.Cache, storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue,
	newTagProjection []model.TagProjection, err error,
) {
	sl, tables, tableShardIDs, caches, storedIndexValue, newTagProjection, _, err = m.searchSeriesListLimited(ctx, series, mqo, segments, 0)
	return sl, tables, tableShardIDs, caches, storedIndexValue, newTagProjection, err
}

// searchSeriesListLimited is searchSeriesList with the series search of every segment limited to seriesLimit series (0 asks
// for every series; the limit applies only to an index-rule order). The merged list is then a prefix of the list the
// unlimited search returns: each segment's list is a prefix of its full list, so the merge is right only up to the point
// where a truncated list runs out, because the series that list left out could rank anywhere after its last one. The merge
// stops there and reports moreSeries.
func (m *measure) searchSeriesListLimited(ctx context.Context, series []*pbv1.Series, mqo model.MeasureQueryOptions,
	segments []storage.Segment[*tsTable, option], seriesLimit int,
) (sl []common.SeriesID, tables []*tsTable, tableShardIDs []common.ShardID, caches []storage.Cache, storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue,
	newTagProjection []model.TagProjection, moreSeries bool, err error,
) {
	var indexProjection []index.FieldKey
	var multiValueProjection map[string]struct{}
	fieldToValueType := make(map[string]document.TagNameWithType)
	var projectedEntityOffsets map[string]int
	newTagProjection = make([]model.TagProjection, 0)
	is := m.indexSchema.Load().(indexSchema)
	for _, tp := range mqo.TagProjection {
		var tagProjection model.TagProjection
	TAG:
		for _, n := range tp.Names {
			for i := range m.schema.GetEntity().GetTagNames() {
				if n == m.schema.GetEntity().GetTagNames()[i] {
					if projectedEntityOffsets == nil {
						projectedEntityOffsets = make(map[string]int)
					}
					projectedEntityOffsets[n] = i
					continue TAG
				}
			}
			if is.fieldIndexLocation != nil {
				if fields, ok := is.fieldIndexLocation[tp.Family]; ok {
					if field, ok := fields[n]; ok {
						indexProjection = append(indexProjection, field.Key)
						multiValueProjection = document.AddArrayProjection(multiValueProjection, field.Key, field.Type)
						fieldToValueType[field.Key.Marshal()] = document.TagNameWithType{
							FieldName: n,
							Type:      field.Type,
						}
						continue TAG
					}
				}
			}
			tagProjection.Family = tp.Family
			tagProjection.Names = append(tagProjection.Names, n)
		}
		if tagProjection.Family != "" {
			newTagProjection = append(newTagProjection, tagProjection)
		}
	}

	// Collect all search results first
	var segResults []*segResult
	var needsSorting bool
	seriesFilter := roaring.NewPostingList()

	for i := range segments {
		sd, sortedValues, err := segments[i].IndexDB().Search(ctx, series, storage.IndexSearchOpts{
			Criteria:             mqo.Criteria,
			PatternRequests:      mqo.PatternRequests,
			Fields:               mqo.Fields,
			Order:                mqo.Order,
			Limit:                seriesLimit,
			PreloadSize:          preloadSize,
			Projection:           indexProjection,
			MultiValueProjection: multiValueProjection,
		})
		if err != nil {
			return nil, nil, nil, nil, nil, nil, false, err
		}
		if len(sd.SeriesList) > 0 {
			tt, shardIDs, cc := segments[i].TablesWithShardIDs()
			tables = append(tables, tt...)
			tableShardIDs = append(tableShardIDs, shardIDs...)
			caches = append(caches, cc...)

			// Create segResult for this segment
			sr := &segResult{
				SeriesData:   sd,
				SortedValues: sortedValues,
				I:            0,
			}
			segResults = append(segResults, sr)

			// Check if we need sorting
			if mqo.Order != nil && sortedValues != nil {
				needsSorting = true
			}
		}
	}

	// Sort if needed, otherwise use original order
	if needsSorting && len(segResults) > 0 {
		// Use segResultHeap to sort
		segHeap := &segResultHeap{
			Results:  segResults,
			SortDesc: mqo.Order.Sort == modelv1.Sort_SORT_DESC,
		}
		heap.Init(segHeap)

		// Extract sorted series IDs
		for segHeap.Len() > 0 {
			top := heap.Pop(segHeap).(*segResult)
			series := top.SeriesList[top.I]

			if seriesFilter.Contains(uint64(series.ID)) {
				// Move to next in this segment
				top.I++
				if top.I < len(top.SeriesList) {
					heap.Push(segHeap, top)
				} else if top.MoreSeries {
					moreSeries = true
					break
				}
				continue
			}

			seriesFilter.Insert(uint64(series.ID))
			sl = append(sl, series.ID)

			// Build storedIndexValue for this series
			var fieldResult map[string][]byte
			if top.Fields != nil && top.I < len(top.Fields) {
				fieldResult = top.Fields[top.I]
			}
			storedIndexValue = m.buildStoredIndexValue(
				series.ID,
				series.EntityValues,
				fieldResult,
				top.MultiValueRow(top.I),
				projectedEntityOffsets,
				fieldToValueType,
				storedIndexValue,
			)

			// Move to next in this segment
			top.I++
			if top.I < len(top.SeriesList) {
				heap.Push(segHeap, top)
			} else if top.MoreSeries {
				moreSeries = true
				break
			}
		}
	} else {
		// Original logic when no sorting is needed
		for _, sr := range segResults {
			for j := range sr.SeriesList {
				if seriesFilter.Contains(uint64(sr.SeriesList[j].ID)) {
					continue
				}
				seriesFilter.Insert(uint64(sr.SeriesList[j].ID))
				sl = append(sl, sr.SeriesList[j].ID)

				var fieldResult map[string][]byte
				if sr.Fields != nil && j < len(sr.Fields) {
					fieldResult = sr.Fields[j]
				}
				storedIndexValue = m.buildStoredIndexValue(
					sr.SeriesList[j].ID,
					sr.SeriesList[j].EntityValues,
					fieldResult,
					sr.MultiValueRow(j),
					projectedEntityOffsets,
					fieldToValueType,
					storedIndexValue,
				)
			}
		}
	}

	return sl, tables, tableShardIDs, caches, storedIndexValue, newTagProjection, moreSeries, nil
}

func (m *measure) buildStoredIndexValue(
	seriesID common.SeriesID,
	entityValues []*modelv1.TagValue,
	fieldResult map[string][]byte,
	multiValues map[string][][]byte,
	projectedEntityOffsets map[string]int,
	fieldToValueType map[string]document.TagNameWithType,
	storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue,
) map[common.SeriesID]map[string]*modelv1.TagValue {
	if projectedEntityOffsets == nil && fieldResult == nil {
		return storedIndexValue
	}

	if storedIndexValue == nil {
		storedIndexValue = make(map[common.SeriesID]map[string]*modelv1.TagValue)
	}
	tagValues := make(map[string]*modelv1.TagValue)
	storedIndexValue[seriesID] = tagValues

	for name, offset := range projectedEntityOffsets {
		if offset < 0 || offset >= len(entityValues) {
			logger.Warningf("offset %d for tag %s is out of range for series ID %v", offset, name, seriesID)
			tagValues[name] = pbv1.NullTagValue
			continue
		}
		tagValues[name] = entityValues[offset]
	}

	for f, v := range fieldResult {
		if tnt, ok := fieldToValueType[f]; ok {
			tagValues[tnt.FieldName] = mustDecodeIndexedTagValue(tnt.Type, v, multiValues[f])
		} else {
			logger.Panicf("unknown field %s not found in fieldToValueType", f)
		}
	}

	return storedIndexValue
}

func (m *measure) buildIndexQueryResult(ctx context.Context, mqo model.MeasureQueryOptions,
	segments []storage.Segment[*tsTable, option], shardNum uint32,
) (model.MeasureQueryResult, error) {
	defer func() {
		for i := range segments {
			segments[i].DecRef()
		}
	}()
	is := m.indexSchema.Load().(indexSchema)
	r := &indexSortResult{}
	projection, projectionErr := document.BuildProjection(m.schema.GetEntity().GetTagNames(), mqo.TagProjection,
		func(family, tag string) (index.FieldKey, pbv1.ValueType, bool) {
			if is.fieldIndexLocation == nil {
				return index.FieldKey{}, 0, false
			}
			fields, ok := is.fieldIndexLocation[family]
			if !ok {
				return index.FieldKey{}, 0, false
			}
			field, ok := fields[tag]
			if !ok {
				return index.FieldKey{}, 0, false
			}
			return field.Key, field.Type, true
		})
	if projectionErr != nil {
		return nil, projectionErr
	}
	r.tfl = projection.TagFamilies
	r.shardRouter = newIndexShardRouter(m.schema, is.fieldIndexLocation, shardNum, &projection)
	opts := storage.IndexSearchOpts{
		Criteria:             mqo.Criteria,
		PatternRequests:      mqo.PatternRequests,
		Fields:               mqo.Fields,
		Subject:              mqo.Name,
		Order:                mqo.Order,
		PreloadSize:          preloadSize,
		Projection:           projection.IndexProjection,
		MultiValueProjection: projection.MultiValueProjection,
		TimeRange:            mqo.TimeRange,
	}
	results, searchErr := document.SearchIndexSegments(ctx, segments, mqo.Limit, mqo.Order, opts)
	if searchErr != nil {
		return nil, searchErr
	}
	r.segResults.Results = results
	if len(r.segResults.Results) < 1 {
		return nilResult, nil
	}

	// Set sort order based on mqo.Order.Sort
	if mqo.Order != nil && mqo.Order.Sort == modelv1.Sort_SORT_DESC {
		r.segResults.SortDesc = true
	}

	// G5b — build the columnar BatchSchema once for PullBatch consumers.
	// Errors here are non-fatal for the row-path Pull(); PullBatch will
	// return a clean error if batchSchema is nil at call time.
	r.batchSchema, _ = vmeasure.BuildBatchSchema(m.schema, mqo)

	heap.Init(&r.segResults)
	return r, nil
}

func (m *measure) searchBlocks(ctx context.Context, result *queryResult, sids []common.SeriesID, parts []partRef, qo queryOptions) error {
	defFn := startBlockScanSpan(ctx, len(sids), parts, result)
	defer defFn()
	tstIter := generateTstIter()
	defer releaseTstIter(tstIter)
	originalSids := make([]common.SeriesID, len(sids))
	copy(originalSids, sids)
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	tstIter.init(parts, sids, qo.minTimestamp, qo.maxTimestamp)
	if tstIter.Error() != nil {
		return fmt.Errorf("cannot init tstIter: %w", tstIter.Error())
	}
	var hit int
	var totalBlockBytes uint64
	quota := m.pm.AvailableBytes()
	// A scan that streams through the window scan reserves memory block by block
	// (scan_decode_pool.go), so what it must fit is a block, not its whole result. TopN
	// and the legacy test switch load every block before they merge, so they keep the
	// check of the sum.
	streaming := qo.Name != TopNSchemaName && !legacyBatchScan.Load()
	for tstIter.nextBlock() {
		if hit%checkDoneEvery == 0 {
			select {
			case <-ctx.Done():
				return errors.WithMessagef(ctx.Err(), "interrupt: scanned %d blocks, remained %d/%d parts to scan", len(result.data), len(tstIter.piHeap), len(tstIter.piPool))
			default:
			}
		}
		hit++
		bc := generateBlockCursor()
		p := tstIter.piHeap[0]
		bc.init(p.p, p.curBlock, qo)
		bc.shardID = p.shardID
		result.data = append(result.data, bc)
		totalBlockBytes += bc.bm.uncompressedSizeBytes
		if quota >= 0 {
			// A block larger than the whole quota can never be reserved, streaming or not:
			// fail before any of it is read. The scans that load everything first also
			// bound the sum.
			if used := totalBlockBytes; !streaming && used > uint64(quota) {
				return fmt.Errorf("block scan quota exceeded: used %d bytes, quota is %d bytes", used, quota)
			}
			if size := bc.bm.uncompressedSizeBytes; size > uint64(quota) {
				return fmt.Errorf("block scan quota exceeded: used %d bytes, quota is %d bytes", size, quota)
			}
		}
	}
	if tstIter.Error() != nil {
		return fmt.Errorf("cannot iterate tstIter: %w", tstIter.Error())
	}
	result.budget = newScanBudget(quota, m.decodePool)
	columns := 4 + len(qo.FieldProjection)
	for _, family := range result.tagProjection {
		columns += len(family.Names)
	}
	if err := result.budget.attachShared(ctx, columns, qo.vectorized.BatchSize, len(result.data)); err != nil {
		return err
	}
	if schema, schemaErr := vmeasure.BuildBatchSchema(m.schema, qo.MeasureQueryOptions); schemaErr == nil {
		result.budget.rowBytes = projectedRowBytes(schema)
	}
	result.admit = func(ctx context.Context) error {
		if quota >= 0 && totalBlockBytes > uint64(quota) {
			return fmt.Errorf("block scan quota exceeded: used %d bytes, quota is %d bytes", totalBlockBytes, quota)
		}
		return m.pm.AcquireResource(ctx, totalBlockBytes)
	}
	if !streaming {
		if err := result.admitWhole(ctx); err != nil {
			return err
		}
	}
	result.sidToIndex = make(map[common.SeriesID]int)
	for i, si := range originalSids {
		result.sidToIndex[si] = i
	}
	return nil
}

// Indexed arrays store each element separately, unlike the delimited data-block
// encoding. Scalar projections keep the existing last-value-wins behavior.
func mustDecodeIndexedTagValue(valueType pbv1.ValueType, value []byte, values [][]byte) *modelv1.TagValue {
	switch valueType {
	case pbv1.ValueTypeStrArr:
		if len(values) == 0 {
			return pbv1.NullTagValue
		}
		result := make([]string, len(values))
		for i, item := range values {
			result[i] = string(item)
		}
		return strArrTagValue(result)
	case pbv1.ValueTypeInt64Arr:
		if len(values) == 0 {
			return pbv1.NullTagValue
		}
		result := make([]int64, len(values))
		for i, item := range values {
			result[i] = convert.BytesToInt64(item)
		}
		return int64ArrTagValue(result)
	default:
		return mustDecodeTagValue(valueType, value)
	}
}

func mustDecodeTagValue(valueType pbv1.ValueType, value []byte) *modelv1.TagValue {
	if value == nil {
		return pbv1.NullTagValue
	}
	switch valueType {
	case pbv1.ValueTypeInt64:
		return int64TagValue(convert.BytesToInt64(value))
	case pbv1.ValueTypeStr:
		return strTagValue(string(value))
	case pbv1.ValueTypeBinaryData:
		return binaryDataTagValue(value)
	case pbv1.ValueTypeInt64Arr:
		var values []int64
		for i := 0; i < len(value); i += 8 {
			values = append(values, convert.BytesToInt64(value[i:i+8]))
		}
		return int64ArrTagValue(values)
	case pbv1.ValueTypeStrArr:
		var values []string
		bb := bigValuePool.Generate()
		defer bigValuePool.Release(bb)
		var err error
		for len(value) > 0 {
			bb.Buf, value, err = unmarshalVarArray(bb.Buf[:0], value)
			if err != nil {
				logger.Panicf("unmarshalVarArray failed: %v", err)
			}
			values = append(values, string(bb.Buf))
		}
		return strArrTagValue(values)
	default:
		logger.Panicf("unsupported value type: %v", valueType)
		return nil
	}
}

func int64TagValue(value int64) *modelv1.TagValue {
	return &modelv1.TagValue{
		Value: &modelv1.TagValue_Int{
			Int: &modelv1.Int{
				Value: value,
			},
		},
	}
}

func strTagValue(value string) *modelv1.TagValue {
	return &modelv1.TagValue{
		Value: &modelv1.TagValue_Str{
			Str: &modelv1.Str{
				Value: value,
			},
		},
	}
}

func binaryDataTagValue(value []byte) *modelv1.TagValue {
	data := make([]byte, len(value))
	copy(data, value)
	return &modelv1.TagValue{
		Value: &modelv1.TagValue_BinaryData{
			BinaryData: data,
		},
	}
}

func int64ArrTagValue(values []int64) *modelv1.TagValue {
	return &modelv1.TagValue{
		Value: &modelv1.TagValue_IntArray{
			IntArray: &modelv1.IntArray{
				Value: values,
			},
		},
	}
}

func strArrTagValue(values []string) *modelv1.TagValue {
	return &modelv1.TagValue{
		Value: &modelv1.TagValue_StrArray{
			StrArray: &modelv1.StrArray{
				Value: values,
			},
		},
	}
}

func mustDecodeFieldValue(valueType pbv1.ValueType, value []byte) *modelv1.FieldValue {
	if value == nil {
		switch valueType {
		case pbv1.ValueTypeStr:
			return pbv1.EmptyStrFieldValue
		case pbv1.ValueTypeBinaryData:
			return pbv1.EmptyBinaryFieldValue
		default:
			return pbv1.NullFieldValue
		}
	}
	switch valueType {
	case pbv1.ValueTypeInt64:
		return int64FieldValue(convert.BytesToInt64(value))
	case pbv1.ValueTypeFloat64:
		return float64FieldValue(convert.BytesToFloat64(value))
	case pbv1.ValueTypeStr:
		return strFieldValue(string(value))
	case pbv1.ValueTypeBinaryData:
		return binaryDataFieldValue(value)
	default:
		logger.Panicf("unsupported value type: %v", valueType)
		return nil
	}
}

func int64FieldValue(value int64) *modelv1.FieldValue {
	return &modelv1.FieldValue{
		Value: &modelv1.FieldValue_Int{
			Int: &modelv1.Int{
				Value: value,
			},
		},
	}
}

func float64FieldValue(value float64) *modelv1.FieldValue {
	return &modelv1.FieldValue{
		Value: &modelv1.FieldValue_Float{
			Float: &modelv1.Float{
				Value: value,
			},
		},
	}
}

func strFieldValue(value string) *modelv1.FieldValue {
	return &modelv1.FieldValue{
		Value: &modelv1.FieldValue_Str{
			Str: &modelv1.Str{
				Value: value,
			},
		},
	}
}

func binaryDataFieldValue(value []byte) *modelv1.FieldValue {
	data := make([]byte, len(value))
	copy(data, value)
	return &modelv1.FieldValue{
		Value: &modelv1.FieldValue_BinaryData{
			BinaryData: data,
		},
	}
}

type queryResult struct {
	ctx              context.Context
	qm               *queryMetrics
	topNQueryOptions *topNQueryOptions
	sidToIndex       map[common.SeriesID]int
	storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue
	batchSchema      *vectorized.BatchSchema
	scan             *windowScan
	dp               *decodePool
	budget           *scanBudget
	admit            func(ctx context.Context) error
	tagProjection    []model.TagProjection
	data             []*blockCursor
	snapshots        []*snapshot
	segments         []storage.Segment[*tsTable, option]
	hit              int
	loaded           bool
	scanPlanned      bool
	admitted         bool
	orderByTS        bool
	ascTS            bool
	aggregatesSeries bool
}

// admitWhole runs the one-shot admission of the whole result, which the paths that
// load every block before merging them need; the window scan reserves per cursor
// instead. It runs once.
func (qr *queryResult) admitWhole(ctx context.Context) error {
	if qr.admitted || qr.admit == nil {
		return nil
	}
	if err := qr.admit(ctx); err != nil {
		return err
	}
	if qr.budget != nil && qr.budget.shared != nil {
		for _, bc := range qr.data {
			if bc.res != nil {
				continue
			}
			amount := qr.budget.sharedBlockBytes(bc)
			if err := qr.budget.shared.Reserve(amount); err != nil {
				return err
			}
			qr.budget.active.Add(1)
			bc.res = &scanReservation{budget: qr.budget, sharedBytes: amount}
		}
	}
	qr.admitted = true
	return nil
}

func (qr *queryResult) Pull() *model.MeasureResult {
	select {
	case <-qr.ctx.Done():
		return &model.MeasureResult{
			Error: errors.WithMessagef(qr.ctx.Err(), "interrupt: hit %d", qr.hit),
		}
	default:
	}
	if !qr.loaded {
		if len(qr.data) == 0 {
			return nil
		}
		if err := qr.admitWhole(qr.ctx); err != nil {
			return &model.MeasureResult{Error: err}
		}

		cursorChan := make(chan int, len(qr.data))
		measureBlockLogger := logger.GetLogger("measure-query-block-loader")
		for i := 0; i < len(qr.data); i++ {
			idx := i
			go func() {
				defer func() {
					if r := recover(); r != nil {
						measureBlockLogger.Error().Interface("panic", r).Msg("panic in parallel block loader")
						cursorChan <- idx
					}
				}()
				select {
				case <-qr.ctx.Done():
					cursorChan <- idx
					return
				default:
				}
				tmpBlock := generateBlock()
				loaded := qr.data[idx].loadData(tmpBlock, false)
				// Before the cursor is handed back: releasing recycles its spare backing.
				qr.data[idx].releaseLoadBlock(tmpBlock)
				if !loaded {
					cursorChan <- idx
					return
				}
				if qr.orderByTimestampDesc() {
					qr.data[idx].idx = len(qr.data[idx].timestamps) - 1
				}
				cursorChan <- -1
			}()
		}

		blankCursorList := []int{}
		for completed := 0; completed < len(qr.data); completed++ {
			result := <-cursorChan
			if result != -1 {
				blankCursorList = append(blankCursorList, result)
			}
		}
		select {
		case <-qr.ctx.Done():
			return &model.MeasureResult{
				Error: errors.WithMessagef(qr.ctx.Err(), "interrupt: blank/total=%d/%d", len(blankCursorList), len(qr.data)),
			}
		default:
		}
		sort.Slice(blankCursorList, func(i, j int) bool {
			return blankCursorList[i] > blankCursorList[j]
		})
		for _, index := range blankCursorList {
			qr.data = append(qr.data[:index], qr.data[index+1:]...)
		}
		qr.loaded = true
		heap.Init(qr)
	}
	if len(qr.data) == 0 {
		return nil
	}
	if len(qr.data) == 1 {
		r := &model.MeasureResult{}
		bc := qr.data[0]
		bc.copyAllTo(r, qr.storedIndexValue, qr.tagProjection, qr.orderByTimestampDesc())
		qr.data = qr.data[:0]
		releaseBlockCursor(bc)
		return r
	}
	return qr.merge(qr.storedIndexValue, qr.tagProjection)
}

func (qr *queryResult) Release() {
	queryResultTracker.Release(qr)
	defer qr.budget.releaseWorkspace()
	if qr.qm != nil {
		qr.qm.totalQueryResultFinished.Inc(1)
	}
	for i, v := range qr.data {
		releaseBlockCursor(v)
		qr.data[i] = nil
	}
	qr.data = qr.data[:0]
	if qr.scan != nil {
		qr.scan.close()
	}
	for i := range qr.snapshots {
		qr.snapshots[i].decRef()
	}
	qr.snapshots = qr.snapshots[:0]
	for i := range qr.segments {
		qr.segments[i].DecRef()
	}
}

func (qr queryResult) Len() int {
	return len(qr.data)
}

func (qr queryResult) Less(i, j int) bool {
	leftTS := qr.data[i].timestamps[qr.data[i].idx]
	rightTS := qr.data[j].timestamps[qr.data[j].idx]
	leftVersion := qr.data[i].versions[qr.data[i].idx]
	rightVersion := qr.data[j].versions[qr.data[j].idx]
	if qr.orderByTS {
		if leftTS == rightTS {
			if qr.data[i].bm.seriesID == qr.data[j].bm.seriesID {
				// sort version in descending order if timestamps and seriesID are equal
				return leftVersion > rightVersion
			}
			// sort seriesID in ascending order if timestamps are equal
			return qr.data[i].bm.seriesID < qr.data[j].bm.seriesID
		}
		if qr.ascTS {
			return leftTS < rightTS
		}
		return leftTS > rightTS
	}
	leftSIDIndex := qr.sidToIndex[qr.data[i].bm.seriesID]
	rightSIDIndex := qr.sidToIndex[qr.data[j].bm.seriesID]
	if leftSIDIndex == rightSIDIndex {
		if leftTS == rightTS {
			// sort version in descending order if timestamps and seriesID are equal
			return leftVersion > rightVersion
		}
		// sort timestamps in ascending order if seriesID are equal
		return leftTS < rightTS
	}
	return leftSIDIndex < rightSIDIndex
}

func (qr queryResult) Swap(i, j int) {
	qr.data[i], qr.data[j] = qr.data[j], qr.data[i]
}

func (qr *queryResult) Push(x interface{}) {
	qr.data = append(qr.data, x.(*blockCursor))
}

func (qr *queryResult) Pop() interface{} {
	old := qr.data
	n := len(old)
	x := old[n-1]
	qr.data = old[0 : n-1]
	releaseBlockCursor(x)
	return x
}

func (qr *queryResult) orderByTimestampDesc() bool {
	return qr.orderByTS && !qr.ascTS
}

func (qr *queryResult) merge(storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue,
	tagProjection []model.TagProjection,
) *model.MeasureResult {
	step := 1
	if qr.orderByTimestampDesc() {
		step = -1
	}
	result := &model.MeasureResult{}
	var lastVersion int64
	var lastSid common.SeriesID

	var isTopN bool
	var topNLimit int32
	var topNSort modelv1.Sort
	var topNFieldType databasev1.FieldType
	var topNRankings []TopNRanking

	if qr.topNQueryOptions != nil {
		isTopN = true
		topNLimit = qr.topNQueryOptions.number
		topNSort = qr.topNQueryOptions.sortDirection
		topNFieldType = qr.topNQueryOptions.fieldType
	}

	for qr.Len() > 0 {
		topBC := qr.data[0]
		if lastSid != 0 && topBC.bm.seriesID != lastSid {
			return result
		}
		lastSid = topBC.bm.seriesID

		if len(result.Timestamps) > 0 &&
			topBC.timestamps[topBC.idx] == result.Timestamps[len(result.Timestamps)-1] {
			if isTopN {
				topNRankings = topBC.mergeTopNResult(result, storedIndexValue, topNLimit, topNSort, topNFieldType, topNRankings)
			} else if topBC.versions[topBC.idx] > lastVersion {
				topBC.replace(result, storedIndexValue)
			}
		} else {
			topBC.copyTo(result, storedIndexValue, tagProjection)
			lastVersion = topBC.versions[topBC.idx]
			if isTopN {
				topNRankings = topBC.topNRankings()
			}
		}

		topBC.idx += step

		if qr.orderByTimestampDesc() {
			if topBC.idx < 0 {
				heap.Pop(qr)
			} else {
				heap.Fix(qr, 0)
			}
		} else {
			if topBC.idx >= len(topBC.timestamps) {
				heap.Pop(qr)
			} else {
				heap.Fix(qr, 0)
			}
		}
	}

	return result
}

type (
	segResult     = document.SegResult
	segResultHeap = document.SegResultHeap
)

type segRow struct {
	sr *segResult
	i  int
}

func (r segRow) Series() *pbv1.Series { return r.sr.SeriesList[r.i] }

func (r segRow) Timestamp() int64 { return r.sr.Timestamps[r.i] }

func (r segRow) Version() int64 { return r.sr.Versions[r.i] }

func (r segRow) HasFields() bool { return r.sr.Fields != nil }

func (r segRow) Field(name string) []byte { return r.sr.Fields[r.i][name] }

func (r segRow) MultiValues(name string) [][]byte { return r.sr.MultiValues(r.i, name) }

type indexSortResult struct {
	batchSchema *vectorized.BatchSchema
	tfl         []document.TagFamilyLocation
	segResults  segResultHeap
	shardRouter indexShardRouter
}

// Pull implements model.MeasureQueryResult.
func (iqr *indexSortResult) Pull() *model.MeasureResult {
	if len(iqr.segResults.Results) < 1 {
		return nil
	}
	if len(iqr.segResults.Results) == 1 {
		if iqr.segResults.Results[0].I >= len(iqr.segResults.Results[0].SeriesList) {
			return nil
		}
		sr := iqr.segResults.Results[0]
		r := iqr.copyTo(sr)
		sr.I++
		if sr.I >= len(sr.SeriesList) {
			iqr.segResults.Results = iqr.segResults.Results[:0]
		}
		return r
	}
	top := heap.Pop(&iqr.segResults)
	sr := top.(*segResult)
	r := iqr.copyTo(sr)
	sr.I++
	if sr.I < len(sr.SeriesList) {
		heap.Push(&iqr.segResults, sr)
	}
	return r
}

func (iqr *indexSortResult) Release() {}

func (iqr *indexSortResult) copyTo(src *segResult) *model.MeasureResult {
	r := document.BuildRow(iqr.tfl, segRow{sr: src, i: src.I}, mustDecodeIndexedTagValue)
	r.ShardIDs = []common.ShardID{iqr.shardRouter.locate(src, src.I)}
	return r
}
