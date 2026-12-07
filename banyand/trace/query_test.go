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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	"github.com/apache/skywalking-banyandb/pkg/watcher"
)

func TestQueryResult(t *testing.T) {
	tests := []struct {
		wantErr      error
		name         string
		tracesList   []*traces
		traceID      string
		want         []model.TraceResult
		minTimestamp int64
		maxTimestamp int64
	}{
		{
			name:         "Test with single trace data from tsTS1",
			tracesList:   []*traces{tsTS1},
			traceID:      "trace1",
			minTimestamp: 1,
			maxTimestamp: 1,
			want: []model.TraceResult{{
				Error: nil,
				TID:   "trace1",
				Tags: []model.Tag{
					{Name: "strArrTag", Values: []*modelv1.TagValue{strArrTagValue([]string{"value1", "value2"})}},
					{Name: "strTag", Values: []*modelv1.TagValue{strTagValue("value1")}},
					{Name: "intTag", Values: []*modelv1.TagValue{int64TagValue(10)}},
				},
				Spans:   [][]byte{[]byte("span1")},
				SpanIDs: []string{"span1"},
			}},
		},
		{
			name:         "Test with multiple trace data from tsTS1 and tsTS2",
			tracesList:   []*traces{tsTS1, tsTS2},
			traceID:      "trace1",
			minTimestamp: 1,
			maxTimestamp: 2,
			want: []model.TraceResult{{
				Error: nil,
				TID:   "trace1",
				Tags: []model.Tag{
					{Name: "strArrTag", Values: []*modelv1.TagValue{strArrTagValue([]string{"value1", "value2"}), strArrTagValue([]string{"value5", "value6"})}},
					{Name: "strTag", Values: []*modelv1.TagValue{strTagValue("value1"), strTagValue("value4")}},
					{Name: "intTag", Values: []*modelv1.TagValue{int64TagValue(10), int64TagValue(40)}},
				},
				Spans:   [][]byte{[]byte("span1"), []byte("span4")},
				SpanIDs: []string{"span1", "span4"},
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			verify := func(t *testing.T, tst *tsTable) {
				defer tst.Close()
				queryOpts := queryOptions{
					schemaTagTypes: testSchemaTagTypes,
				}
				s := tst.currentSnapshot()
				require.NotNil(t, s)
				defer s.decRef()
				pp, _ := s.getParts(nil, tt.minTimestamp, tt.maxTimestamp, []string{tt.traceID})
				bma := generateBlockMetadataArray()
				defer releaseBlockMetadataArray(bma)
				ti := &tstIter{}
				groupedTids := make([][]string, len(pp))
				for i := range groupedTids {
					groupedTids[i] = []string{tt.traceID}
				}
				ti.init(bma, pp, groupedTids)

				var (
					result  queryResult
					cursors []*blockCursor
				)
				result.ctx = context.TODO()
				result.tagProjection = allTagProjections
				result.keys = map[string]int64{tt.traceID: 0}

				for ti.nextBlock() {
					bc := generateBlockCursor()
					p := ti.piPool[ti.idx]
					opts := queryOpts
					opts.TagProjection = allTagProjections
					bc.init(p.p, p.curBlock, opts)
					cursors = append(cursors, bc)
				}

				// Create cursor channel and send cursors through it
				cursorCh := make(chan scanCursorResult, len(cursors))
				for _, cursor := range cursors {
					cursorCh <- scanCursorResult{cursor: cursor}
				}
				close(cursorCh)

				cursorBatch := make(chan *scanBatch, 1)
				// Create trace batch with map structure
				traceIDMap := make(map[uint64][]string)
				traceIDMap[0] = []string{tt.traceID}
				cursorBatch <- &scanBatch{
					traceBatch: traceBatch{
						traceIDs:      traceIDMap,
						traceIDsOrder: []string{tt.traceID},
						keys:          map[string]int64{tt.traceID: 0},
					},
					cursorCh: cursorCh,
				}
				close(cursorBatch)

				// Create and close traceBatch channel (required for Release())
				result.cursorBatchCh = cursorBatch

				defer result.Release()

				var got []model.TraceResult
				for {
					r := result.Pull()
					if r == nil {
						break
					}
					got = append(got, *r)
				}

				if !errors.Is(ti.Error(), tt.wantErr) {
					t.Errorf("Unexpected error: got %v, want %v", ti.err, tt.wantErr)
				}

				if diff := cmp.Diff(got, tt.want,
					protocmp.IgnoreUnknown(), protocmp.Transform()); diff != "" {
					t.Errorf("Unexpected []pbv1.Result (-got +want):\n%s", diff)
				}
			}

			t.Run("memory snapshot", func(t *testing.T) {
				tmpPath, defFn := test.Space(require.New(t))
				defer defFn()
				tst := &tsTable{
					loopCloser:    run.NewCloser(2),
					introductions: make(chan *introduction),
					fileSystem:    fs.NewLocalFileSystem(),
					root:          tmpPath,
				}
				tst.gc.init(tst)
				flushCh := make(chan *flusherIntroduction)
				mergeCh := make(chan *mergerIntroduction)
				introducerWatcher := make(watcher.Channel, 1)
				go tst.introducerLoop(flushCh, mergeCh, introducerWatcher, 1)
				for _, traces := range tt.tracesList {
					tst.mustAddTraces(traces, nil)
					time.Sleep(100 * time.Millisecond)
				}
				verify(t, tst)
			})

			t.Run("file snapshot", func(t *testing.T) {
				// Initialize a tstIter object.
				tmpPath, defFn := test.Space(require.New(t))
				fileSystem := fs.NewLocalFileSystem()
				defer defFn()
				tst, err := newTSTable(fileSystem, tmpPath, common.Position{},
					logger.GetLogger("test"), timestamp.TimeRange{}, option{flushTimeout: 0, mergePolicy: newDefaultMergePolicyForTesting(), protector: protector.Nop{}}, nil)
				require.NoError(t, err)
				for _, traces := range tt.tracesList {
					tst.mustAddTraces(traces, nil)
					time.Sleep(100 * time.Millisecond)
				}
				// wait until every introduced mem part has been flushed to disk;
				// inspecting only snapshot.creator races with concurrent introductions
				// (a flush of part N can land while part N+1 is still a mem part).
				if len(tt.tracesList) > 0 {
					require.Eventually(t, allPartsFlushed(tst), 30*time.Second, 100*time.Millisecond,
						"mem parts not flushed to disk in time")
					tst.Close()
				}

				// reopen the table
				tst, err = newTSTable(fileSystem, tmpPath, common.Position{},
					logger.GetLogger("test"), timestamp.TimeRange{}, option{
						flushTimeout: defaultFlushTimeout, mergePolicy: newDefaultMergePolicyForTesting(),
						protector: protector.Nop{},
					}, nil)
				require.NoError(t, err)

				verify(t, tst)
			})
		})
	}
}

func TestOmitIdentityTagProjection(t *testing.T) {
	projection := &model.TagProjection{
		Family: "default",
		Names:  []string{"trace_id", "service_id", "span_id", "duration"},
	}

	got := omitIdentityTagProjection(projection, "trace_id", "span_id")

	require.Equal(t, &model.TagProjection{
		Family: "default",
		Names:  []string{"service_id", "duration"},
	}, got)
	require.Equal(t, []string{"trace_id", "service_id", "span_id", "duration"}, projection.Names)

	// Identity-only projection: all names stripped → empty Names slice (r.Tags == nil).
	identityOnly := &model.TagProjection{Family: "default", Names: []string{"trace_id", "span_id"}}
	stripped := omitIdentityTagProjection(identityOnly, "trace_id", "span_id")
	require.Empty(t, stripped.Names)

	// Nil projection passthrough.
	require.Nil(t, omitIdentityTagProjection(nil, "trace_id", "span_id"))
}

func TestSidxTagProjectionOmitsBinaryTags(t *testing.T) {
	schemaTagTypes := map[string]pbv1.ValueType{
		"trace_id":  pbv1.ValueTypeStr,
		"span_id":   pbv1.ValueTypeStr,
		"timestamp": pbv1.ValueTypeTimestamp,
		"service":   pbv1.ValueTypeStr,
		"duration":  pbv1.ValueTypeInt64,
		"data":      pbv1.ValueTypeBinaryData,
		"raw":       pbv1.ValueTypeBinaryData,
	}
	nonBinarySchemaTags := []string{"duration", "service", "timestamp"}

	t.Run("binary tags are removed", func(t *testing.T) {
		projection := &model.TagProjection{Family: "default", Names: []string{"service", "data", "duration", "raw"}}
		got := sidxTagProjection(projection, schemaTagTypes, "trace_id", "span_id")
		require.Equal(t, &model.TagProjection{Family: "default", Names: []string{"service", "duration"}}, got)
		require.Equal(t, []string{"service", "data", "duration", "raw"}, projection.Names, "the input projection must not change")
	})

	t.Run("binary-only projection falls back to the non-binary schema tags", func(t *testing.T) {
		got := sidxTagProjection(&model.TagProjection{Family: "default", Names: []string{"data"}}, schemaTagTypes, "trace_id", "span_id")
		require.Equal(t, &model.TagProjection{Family: "default", Names: nonBinarySchemaTags}, got)
	})

	t.Run("empty projection falls back to the non-binary schema tags", func(t *testing.T) {
		got := sidxTagProjection(&model.TagProjection{Names: []string{}}, schemaTagTypes, "trace_id", "span_id")
		require.Equal(t, nonBinarySchemaTags, got.Names)
	})

	t.Run("nil projection falls back to the non-binary schema tags", func(t *testing.T) {
		got := sidxTagProjection(nil, schemaTagTypes, "trace_id", "span_id")
		require.NotNil(t, got)
		require.Equal(t, nonBinarySchemaTags, got.Names)
	})

	t.Run("no non-binary schema tags leaves the projection unset", func(t *testing.T) {
		onlyBinary := map[string]pbv1.ValueType{"trace_id": pbv1.ValueTypeStr, "span_id": pbv1.ValueTypeStr, "data": pbv1.ValueTypeBinaryData}
		require.Nil(t, sidxTagProjection(&model.TagProjection{Names: []string{"data"}}, onlyBinary, "trace_id", "span_id"))
	})
}

func TestQueryResultMultipleBatches(t *testing.T) {
	tests := []struct {
		name         string
		tracesList   []*traces
		traceIDs     [][]string // Multiple batches of trace IDs
		want         []model.TraceResult
		minTimestamp int64
		maxTimestamp int64
	}{
		{
			name:         "Test with multiple batches from infinite sidx channel",
			tracesList:   []*traces{tsTS1, tsTS2},
			traceIDs:     [][]string{{"trace1"}, {"trace2"}, {"trace3"}},
			minTimestamp: 1,
			maxTimestamp: 2,
			want: []model.TraceResult{
				{
					Error: nil,
					TID:   "trace1",
					Key:   0, // Key from batch 0
					Tags: []model.Tag{
						{Name: "strArrTag", Values: []*modelv1.TagValue{strArrTagValue([]string{"value1", "value2"}), strArrTagValue([]string{"value5", "value6"})}},
						{Name: "strTag", Values: []*modelv1.TagValue{strTagValue("value1"), strTagValue("value4")}},
						{Name: "intTag", Values: []*modelv1.TagValue{int64TagValue(10), int64TagValue(40)}},
					},
					Spans:   [][]byte{[]byte("span1"), []byte("span4")},
					SpanIDs: []string{"span1", "span4"},
				},
				{
					Error: nil,
					TID:   "trace2",
					Key:   1, // Key from batch 1
					Tags: []model.Tag{
						{Name: "strArrTag", Values: []*modelv1.TagValue{strArrTagValue([]string{"value3", "value4"}), strArrTagValue([]string{"value7", "value8"})}},
						{Name: "strTag", Values: []*modelv1.TagValue{strTagValue("value2"), strTagValue("value5")}},
						{Name: "intTag", Values: []*modelv1.TagValue{int64TagValue(20), int64TagValue(50)}},
					},
					Spans:   [][]byte{[]byte("span2"), []byte("span5")},
					SpanIDs: []string{"span2", "span5"},
				},
				{
					Error: nil,
					TID:   "trace3",
					Key:   2, // Key from batch 2
					Tags: []model.Tag{
						{Name: "strArrTag", Values: []*modelv1.TagValue{strArrTagValue([]string{"value5", "value6"}), strArrTagValue([]string{"value9", "value10"})}},
						{Name: "strTag", Values: []*modelv1.TagValue{strTagValue("value3"), strTagValue("value6")}},
						{Name: "intTag", Values: []*modelv1.TagValue{int64TagValue(30), int64TagValue(60)}},
					},
					Spans:   [][]byte{[]byte("span3"), []byte("span6")},
					SpanIDs: []string{"span3", "span6"},
				},
			},
		},
		{
			name:         "Test with empty batches and batch exhaustion",
			tracesList:   []*traces{tsTS1, tsTS2},
			traceIDs:     [][]string{{"trace1"}, {}, {"trace2"}, {}, {"trace3"}}, // Empty batches in between
			minTimestamp: 1,
			maxTimestamp: 2,
			want: []model.TraceResult{
				{
					Error: nil,
					TID:   "trace1",
					Key:   0,
					Tags: []model.Tag{
						{Name: "strArrTag", Values: []*modelv1.TagValue{strArrTagValue([]string{"value1", "value2"}), strArrTagValue([]string{"value5", "value6"})}},
						{Name: "strTag", Values: []*modelv1.TagValue{strTagValue("value1"), strTagValue("value4")}},
						{Name: "intTag", Values: []*modelv1.TagValue{int64TagValue(10), int64TagValue(40)}},
					},
					Spans:   [][]byte{[]byte("span1"), []byte("span4")},
					SpanIDs: []string{"span1", "span4"},
				},
				{
					Error: nil,
					TID:   "trace2",
					Key:   2, // From batch index 2 (batch index 1 was empty)
					Tags: []model.Tag{
						{Name: "strArrTag", Values: []*modelv1.TagValue{strArrTagValue([]string{"value3", "value4"}), strArrTagValue([]string{"value7", "value8"})}},
						{Name: "strTag", Values: []*modelv1.TagValue{strTagValue("value2"), strTagValue("value5")}},
						{Name: "intTag", Values: []*modelv1.TagValue{int64TagValue(20), int64TagValue(50)}},
					},
					Spans:   [][]byte{[]byte("span2"), []byte("span5")},
					SpanIDs: []string{"span2", "span5"},
				},
				{
					Error: nil,
					TID:   "trace3",
					Key:   4, // From batch index 4 (batch index 3 was empty)
					Tags: []model.Tag{
						{Name: "strArrTag", Values: []*modelv1.TagValue{strArrTagValue([]string{"value5", "value6"}), strArrTagValue([]string{"value9", "value10"})}},
						{Name: "strTag", Values: []*modelv1.TagValue{strTagValue("value3"), strTagValue("value6")}},
						{Name: "intTag", Values: []*modelv1.TagValue{int64TagValue(30), int64TagValue(60)}},
					},
					Spans:   [][]byte{[]byte("span3"), []byte("span6")},
					SpanIDs: []string{"span3", "span6"},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			verify := func(t *testing.T, tst *tsTable) {
				defer tst.Close()
				queryOpts := queryOptions{
					schemaTagTypes: testSchemaTagTypes,
				}
				s := tst.currentSnapshot()
				require.NotNil(t, s)
				defer s.decRef()

				// Collect all trace IDs from all batches to filter parts
				var allTraceIDs []string
				for _, batchTraceIDs := range tt.traceIDs {
					allTraceIDs = append(allTraceIDs, batchTraceIDs...)
				}

				pp, _ := s.getParts(nil, tt.minTimestamp, tt.maxTimestamp, allTraceIDs)

				// Create multiple batches, each simulating a batch from sidx
				cursorBatch := make(chan *scanBatch, len(tt.traceIDs))

				for batchIdx, batchTraceIDs := range tt.traceIDs {
					bma := generateBlockMetadataArray()
					ti := &tstIter{}
					groupedTids := make([][]string, len(pp))
					for i := range groupedTids {
						groupedTids[i] = batchTraceIDs
					}
					ti.init(bma, pp, groupedTids)

					var cursors []*blockCursor
					for ti.nextBlock() {
						bc := generateBlockCursor()
						p := ti.piPool[ti.idx]
						opts := queryOpts
						opts.TagProjection = allTagProjections
						bc.init(p.p, p.curBlock, opts)
						cursors = append(cursors, bc)
					}
					releaseBlockMetadataArray(bma)

					// Create cursor channel for this batch
					cursorCh := make(chan scanCursorResult, len(cursors))
					for _, cursor := range cursors {
						cursorCh <- scanCursorResult{cursor: cursor}
					}
					close(cursorCh)

					// Create keys for this batch
					keys := make(map[string]int64, len(batchTraceIDs))
					for _, traceID := range batchTraceIDs {
						keys[traceID] = int64(batchIdx)
					}

					// Create trace ID map for this batch
					traceIDMap := make(map[uint64][]string)
					traceIDMap[uint64(batchIdx)] = batchTraceIDs

					// Add batch to channel
					cursorBatch <- &scanBatch{
						traceBatch: traceBatch{
							traceIDs:      traceIDMap,
							traceIDsOrder: batchTraceIDs,
							keys:          keys,
							seq:           batchIdx,
						},
						cursorCh: cursorCh,
					}
				}
				close(cursorBatch)

				// Set up query result
				var result queryResult
				result.ctx = context.TODO()
				result.tagProjection = allTagProjections
				result.cursorBatchCh = cursorBatch

				defer result.Release()

				var got []model.TraceResult
				for {
					r := result.Pull()
					if r == nil {
						break
					}
					got = append(got, *r)
				}

				if diff := cmp.Diff(got, tt.want,
					protocmp.IgnoreUnknown(), protocmp.Transform()); diff != "" {
					t.Errorf("Unexpected []pbv1.Result (-got +want):\n%s", diff)
				}
			}

			// Test with memory snapshot to validate multi-batch handling
			// Note: File snapshot test is skipped as it has non-deterministic ordering
			// which is unrelated to the multi-batch functionality being tested here.
			t.Run("memory snapshot", func(t *testing.T) {
				tmpPath, defFn := test.Space(require.New(t))
				defer defFn()
				tst := &tsTable{
					loopCloser:    run.NewCloser(2),
					introductions: make(chan *introduction),
					fileSystem:    fs.NewLocalFileSystem(),
					root:          tmpPath,
				}
				tst.gc.init(tst)
				flushCh := make(chan *flusherIntroduction)
				mergeCh := make(chan *mergerIntroduction)
				introducerWatcher := make(watcher.Channel, 1)
				go tst.introducerLoop(flushCh, mergeCh, introducerWatcher, 1)
				for _, traces := range tt.tracesList {
					tst.mustAddTraces(traces, nil)
					time.Sleep(100 * time.Millisecond)
				}
				verify(t, tst)
			})
		})
	}
}

// allPartsFlushed returns a predicate that is true once tst's current
// snapshot exists and every part is file-backed (no mp != nil).
// It is used by file_snapshot tests to wait until every introduced mem
// part has been flushed before closing/reopening the table.
func allPartsFlushed(tst *tsTable) func() bool {
	return func() bool {
		snp := tst.currentSnapshot()
		if snp == nil {
			return false
		}
		defer snp.decRef()
		for _, pw := range snp.parts {
			if pw.mp != nil {
				return false
			}
		}
		return true
	}
}

func TestTimestampTagFilterMatcherHonorsRangeBeforeDelegate(t *testing.T) {
	instant := time.Unix(0, 100)
	matcher := newTimestampTagFilterMatcher(timestamp.NewTimeRange(instant, instant, true, true), "timestamp", nil)
	matched, matchErr := matcher.Match([]*modelv1.Tag{{
		Key: "timestamp",
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{
			Timestamp: timestamppb.New(instant),
		}},
	}})
	require.NoError(t, matchErr)
	require.True(t, matched)

	exclusiveMatcher := newTimestampTagFilterMatcher(timestamp.NewTimeRange(instant, instant, true, false), "timestamp", nil)
	matched, matchErr = exclusiveMatcher.Match([]*modelv1.Tag{{
		Key: "timestamp",
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{
			Timestamp: timestamppb.New(instant),
		}},
	}})
	require.NoError(t, matchErr)
	require.False(t, matched)
}

func TestTimestampTagFilterMatcherDelegatesOnlyForEligibleRows(t *testing.T) {
	start := time.Unix(0, 100)
	delegateCalls := 0
	delegate := &traceTestTagMatcher{match: func(_ []*modelv1.Tag) (bool, error) {
		delegateCalls++
		return true, nil
	}}
	matcher := newTimestampTagFilterMatcher(timestamp.NewInclusiveTimeRange(start, start.Add(time.Nanosecond)), "timestamp", delegate)
	for _, testCase := range []struct {
		name    string
		nanos   int64
		matched bool
	}{
		{name: "before", nanos: 99, matched: false},
		{name: "start", nanos: 100, matched: true},
		{name: "end", nanos: 101, matched: true},
		{name: "after", nanos: 102, matched: false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			matched, matchErr := matcher.Match([]*modelv1.Tag{{
				Key: "timestamp",
				Value: &modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{
					Timestamp: timestamppb.New(time.Unix(0, testCase.nanos)),
				}},
			}})
			require.NoError(t, matchErr)
			require.Equal(t, testCase.matched, matched)
		})
	}
	require.Equal(t, 2, delegateCalls)
}

func TestFilterTimestampEntitySeries(t *testing.T) {
	indexRule := &databasev1.IndexRule{Tags: []string{"service", "timestamp", "duration"}}
	series := map[common.SeriesID][]*modelv1.TagValue{
		1: {strTagValue("a"), timestampTagValue(0, 100)},
		2: {strTagValue("a"), timestampTagValue(0, 200)},
	}
	seriesIDs, filterErr := filterTimestampEntitySeries(series, indexRule, "timestamp", timestamp.NewInclusiveTimeRange(time.Unix(0, 100), time.Unix(0, 100)))
	require.NoError(t, filterErr)
	require.Equal(t, []common.SeriesID{1}, seriesIDs)

	seriesIDs, filterErr = filterTimestampEntitySeries(series, indexRule, "timestamp", timestamp.NewInclusiveTimeRange(time.Unix(0, 300), time.Unix(0, 300)))
	require.NoError(t, filterErr)
	require.Empty(t, seriesIDs)

	emptyRange := timestamp.NewTimeRange(time.Unix(0, 100), time.Unix(0, 100), true, false)
	seriesIDs, filterErr = filterTimestampEntitySeries(series, indexRule, "timestamp", emptyRange)
	require.NoError(t, filterErr)
	require.Empty(t, seriesIDs)

	inconsistentSeries := map[common.SeriesID][]*modelv1.TagValue{1: {strTagValue("a")}}
	inconsistentRange := timestamp.NewInclusiveTimeRange(time.Unix(0, 0), time.Unix(0, 1))
	_, filterErr = filterTimestampEntitySeries(inconsistentSeries, indexRule, "timestamp", inconsistentRange)
	require.Error(t, filterErr)
}

type traceTestTagMatcher struct {
	match func([]*modelv1.Tag) (bool, error)
}

func (tttm *traceTestTagMatcher) Match(tags []*modelv1.Tag) (bool, error) {
	return tttm.match(tags)
}

func (tttm *traceTestTagMatcher) GetDecoder() model.TagValueDecoder {
	return mustDecodeTagValueAndArray
}
