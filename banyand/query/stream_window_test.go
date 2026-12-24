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

package query

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/stream"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	logical_stream "github.com/apache/skywalking-banyandb/pkg/query/logical/stream"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	streamframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream/frame"
)

func buildWindowTestBatch(rows []struct {
	ts int64
	id uint64
},
) *vectorized.RecordBatch {
	schema := chunkTestSchema()
	b := vectorized.NewRecordBatch(schema, len(rows))
	tsCol := b.Columns[0].(*vectorized.TypedColumn[int64])
	idCol := b.Columns[1].(*vectorized.TypedColumn[int64])
	sidCol := b.Columns[2].(*vectorized.TypedColumn[int64])
	svcCol := b.Columns[3].(*vectorized.TypedColumn[*modelv1.TagValue])
	for _, r := range rows {
		tsCol.Append(r.ts)
		idCol.Append(vstream.ElementIDToColumn(r.id))
		sidCol.Append(vstream.SeriesIDToColumn(0))
		svcCol.Append(&modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "svc"}}})
	}
	b.Len = len(rows)
	return b
}

func TestPumpWindowDedupBatch_OffsetLimitAndWindow(t *testing.T) {
	beforePins := vectorized.OutstandingOwnerPins()
	rows := []struct {
		ts int64
		id uint64
	}{
		{ts: 10, id: 1}, // retained, skipped by offset=1
		{ts: 15, id: 1}, // dropped by W=10 (established by skipped row!)
		{ts: 18, id: 2}, // retained, emitted #1
		{ts: 21, id: 1}, // expired (21-10=11>10), retained, emitted #2
		{ts: 30, id: 3}, // past limit=2
	}
	batch := buildWindowTestBatch(rows)
	iter := &mergeStreamIter{batches: []*vectorized.RecordBatch{batch}}
	var sent []any
	sink := sinkFunc(func(_ context.Context, m bus.Message) error {
		sent = append(sent, m.Data())
		return nil
	})
	chunker := &streamChunker{sink: sink, maxRows: 10, maxBytes: 1 << 20, encode: encodeStreamElements}
	wd := logical_stream.NewStreamWindowDedup(10, false)
	defer wd.Close(context.Background())

	count, err := pumpStreamBatchesWithWindow(context.Background(), iter, func(b *vectorized.RecordBatch) (*vectorized.RecordBatch, error) {
		return b, nil
	}, &rowWindow{skip: 1, remaining: 2}, wd, chunker)
	require.NoError(t, err)
	require.NoError(t, chunker.finish(context.Background(), nil))
	require.Equal(t, 2, count)

	var gotTS []int64
	for _, msg := range sent {
		resp := msg.(*streamv1.QueryResponse)
		for _, el := range resp.GetElements() {
			gotTS = append(gotTS, el.GetTimestamp().AsTime().UnixNano())
		}
	}
	require.Equal(t, []int64{18, 21}, gotTS)
	require.Equal(t, beforePins, vectorized.OutstandingOwnerPins())
}

func TestStreamMergeChunksWithWindow_StandaloneVsDistributedBypass(t *testing.T) {
	scanA := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{
		mergeNamed("a1", 1, 0, 10),
		mergeNamed("a2", 1, 0, 55),
	})
	scanB := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{
		mergeNamed("b1", 1, 0, 8),
	})
	merge := &logical_stream.VecMerge{
		Groups: []logical_stream.VecMergeGroup{
			{Scan: scanA},
			{Scan: scanB},
		},
		SortByTime: true,
		Offset:     0,
		Limit:      1,
	}
	win := &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 45}

	t.Run("distributed bypasses local dedup and limit", func(t *testing.T) {
		data.SetStreamWireModeRaw(true)
		defer data.SetStreamWireModeRaw(false)

		p := &streamQueryProcessor{distributed: true, queryService: &queryService{log: logger.GetLogger(moduleName)}}
		var sent []any
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sent = append(sent, m.Data())
			return nil
		})
		chunker := &streamChunker{sink: sink, maxRows: 100, maxBytes: 1 << 20}
		count, err := p.streamMergeChunksWithWindow(context.Background(), merge, &streamv1.QueryRequest{Name: "s"}, win, chunker)
		require.NoError(t, err)
		require.True(t, scanA.openedNoDedup)
		require.True(t, scanB.openedNoDedup)
		require.Equal(t, 3, count, "all 3 candidate rows must stream to liaison regardless of local limit=1 or dedup")
		require.Len(t, sent, 1)
		batch, decErr := streamframe.Decode(sent[0].([]byte))
		require.NoError(t, decErr)
		defer batch.ReleaseOwners()
		require.Equal(t, 3, batch.Len)
	})

	scanNoWin := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{mergeNamed("a1", 1, 0, 10)})
	t.Run("nil window keeps deduplicated OpenVectorized path", func(t *testing.T) {
		p := &streamQueryProcessor{distributed: true, queryService: &queryService{log: logger.GetLogger(moduleName)}}
		sink := sinkFunc(func(_ context.Context, _ bus.Message) error { return nil })
		chunker := &streamChunker{sink: sink, maxRows: 100, maxBytes: 1 << 20}
		_, err := p.streamMergeChunksWithWindow(context.Background(), &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: scanNoWin}},
			SortByTime: true,
			Limit:      5,
		}, &streamv1.QueryRequest{Name: "s"}, nil, chunker)
		require.NoError(t, err)
		require.True(t, scanNoWin.opened)
		require.False(t, scanNoWin.openedNoDedup)
	})

	scanA = newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{
		mergeNamed("a1", 1, 0, 10),
		mergeNamed("a2", 1, 0, 55),
	})
	scanB = newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{
		mergeNamed("b1", 1, 0, 8),
	})
	merge.Groups = []logical_stream.VecMergeGroup{{Scan: scanA}, {Scan: scanB}}
	merge.Limit = 5

	t.Run("standalone applies window dedup and limit", func(t *testing.T) {
		p := &streamQueryProcessor{distributed: false, queryService: &queryService{log: logger.GetLogger(moduleName)}}
		var sent []any
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sent = append(sent, m.Data())
			return nil
		})
		chunker := &streamChunker{sink: sink, maxRows: 100, maxBytes: 1 << 20}
		count, err := p.streamMergeChunksWithWindow(context.Background(), merge, &streamv1.QueryRequest{Name: "s"}, win, chunker)
		require.NoError(t, err)
		require.Equal(t, 2, count)
		var gotTS []int64
		for _, msg := range sent {
			for _, el := range msg.(*streamv1.QueryResponse).GetElements() {
				gotTS = append(gotTS, el.GetTimestamp().AsTime().UnixNano())
			}
		}
		require.Equal(t, []int64{8, 55}, gotTS)
	})
}

func TestStreamRevStream_PublicStreamPlanAndValidation(t *testing.T) {
	t.Run("rejects index order with window before StreamPlan", func(t *testing.T) {
		p := newMissingSchemaProcessor(missingSchemaStreamService{}, false)
		var sent []any
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sent = append(sent, m.Data())
			return nil
		})
		err := p.RevStream(context.Background(), bus.NewMessage(1, &streamv1.StreamQueryRequest{
			Query: &streamv1.QueryRequest{
				Name:    "s",
				Groups:  []string{"g"},
				OrderBy: &modelv1.QueryOrder{IndexRuleName: "idx"},
			},
			Options: &modelv1.StreamOptions{
				StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 10},
			},
		}), sink)
		require.ErrorIs(t, err, executor.ErrInvalidQuery)
		require.Empty(t, sent)
	})

	t.Run("standalone missing schema wraps ErrInvalidQuery before StreamPlan", func(t *testing.T) {
		p := newMissingSchemaProcessor(missingSchemaStreamService{
			errForGroup: map[string]error{"g": stream.ErrStreamNotExist},
		}, false)
		var sent []any
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sent = append(sent, m.Data())
			return nil
		})
		err := p.RevStream(context.Background(), bus.NewMessage(1, &streamv1.StreamQueryRequest{
			Query: &streamv1.QueryRequest{Name: "s", Groups: []string{"g"}},
		}), sink)
		require.ErrorIs(t, err, executor.ErrInvalidQuery)
		require.Empty(t, sent)
	})

	t.Run("distributed missing schema skips StreamPlan and sends empty response", func(t *testing.T) {
		p := newMissingSchemaProcessor(missingSchemaStreamService{
			errForGroup: map[string]error{"g": stream.ErrStreamNotExist},
		}, true)
		var sent []any
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sent = append(sent, m.Data())
			return nil
		})
		err := p.RevStream(context.Background(), bus.NewMessage(1, &streamv1.StreamQueryRequest{
			Query: &streamv1.QueryRequest{Name: "s", Groups: []string{"g"}},
			Options: &modelv1.StreamOptions{
				StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 10},
			},
		}), sink)
		require.NoError(t, err)
		require.Len(t, sent, 1)
		_, isPlan := sent[0].(*executor.StreamPlan)
		require.False(t, isPlan)
		require.IsType(t, &streamv1.QueryResponse{}, sent[0])
	})
}
