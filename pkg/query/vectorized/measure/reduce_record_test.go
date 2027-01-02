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
	"context"
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure/frame"
)

// partialRow rebuilds the partial of a record as a batch of one row, with the columns in the order of schema.
type partialRow struct {
	schema *vectorized.BatchSchema
	batch  *vectorized.RecordBatch
	cell   []byte
	col    int
	null   bool
}

func (p *partialRow) Identity(_ context.Context, id frame.PointIdentity) error {
	p.batch, p.col = vectorized.NewRecordBatch(p.schema, 1), -1
	p.batch.Len = 1
	p.batch.Columns[0].(*vectorized.TypedColumn[int64]).Append(id.Values[3])
	p.batch.Columns[1].(*vectorized.TypedColumn[int64]).Append(id.Values[0])
	return nil
}

func (p *partialRow) Cell(_ context.Context, def vectorized.ColumnDef, size int) error {
	p.flush()
	for i, want := range p.schema.Columns {
		if want.Role == def.Role && want.TagFamily == def.TagFamily && want.Name == def.Name {
			p.col = i
		}
	}
	p.cell, p.null = nil, size < 0
	return nil
}

func (p *partialRow) CellData(_ context.Context, b []byte) error {
	p.cell = append(p.cell, b...)
	return nil
}

func (p *partialRow) EndPoint(context.Context) error {
	p.flush()
	return nil
}

func (p *partialRow) flush() {
	if p.col < 0 {
		return
	}
	if p.null {
		p.batch.Columns[p.col].AppendNull()
		return
	}
	switch c := p.batch.Columns[p.col].(type) {
	case *vectorized.TypedColumn[int64]:
		c.Append(int64(binary.LittleEndian.Uint64(p.cell)))
	case *vectorized.TypedColumn[float64]:
		c.Append(math.Float64frombits(binary.LittleEndian.Uint64(p.cell)))
	case *vectorized.TypedColumn[string]:
		c.Append(string(p.cell))
	}
}

// nodePartial is what a data node emits for the MEAN and SUM by bucket and g over three shards.
func nodePartial(t *testing.T) *vectorized.RecordBatch {
	t.Helper()
	input := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "other", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "v", Type: vectorized.ColumnTypeFloat64},
	})
	op := NewBatchAggregation(input, []int{0, 1, 3}, []AggSpec{
		{Output: "mean", Func: AggMean, InputCol: 4}, {Output: "sum", Func: AggSum, InputCol: 4},
	}, AggModeMap, 64, vectorized.NewMemoryTracker(1<<20), aggEntrySize)
	require.NoError(t, op.Init(t.Context()))
	defer op.Close()
	for shard := range int64(3) {
		rows := vectorized.NewRecordBatch(input, 8)
		for i := range int64(8) {
			rows.Columns[0].(*vectorized.TypedColumn[int64]).Append(shard)
			rows.Columns[1].(*vectorized.TypedColumn[int64]).Append(i / 4)
			rows.Columns[2].(*vectorized.TypedColumn[string]).Append("o")
			if i%4 == 0 {
				rows.Columns[3].AppendNull()
			} else {
				rows.Columns[3].(*vectorized.TypedColumn[string]).Append("svc")
			}
			rows.Columns[4].(*vectorized.TypedColumn[float64]).Append(float64(10*shard+i) / 3)
		}
		rows.Len = 8
		require.NoError(t, op.Consume(t.Context(), rows))
	}
	require.NoError(t, op.Finalize(t.Context()))
	partial, err := op.NextBatch(t.Context())
	require.NoError(t, err)
	require.Equal(t, 12, partial.Len)
	return partial
}

// TestPartialRecordsReduceLikeFrames sends the partials of a node and of its replica as records and as frames.
func TestPartialRecordsReduceLikeFrames(t *testing.T) {
	node := nodePartial(t)
	body, err := frame.Encode(node)
	require.NoError(t, err)
	reducer := func() *PartialReducer {
		return NewPartialReducer(nil, "default", []string{"g"}, true, []AggReduceSpec{
			{OutputName: "mean", Func: AggMean}, {OutputName: "sum", Func: AggSum}, // A replica counted twice changes only the sum.
		}, 64, vectorized.NewMemoryTracker(1<<20))
	}
	frames, records := reducer(), reducer()
	defer frames.Close()
	defer records.Close()
	writer, err := data.NewFragmentWriter(data.FragmentWriterConfig{MaxMessageBytes: 4 << 10})
	require.NoError(t, err)
	row := &partialRow{schema: node.Schema}
	reader := frame.NewPartialReader(row, vectorized.NewMemoryTracker(1<<20))
	defer reader.Close()
	for range 2 {
		decoded, decodeErr := frame.Decode(body)
		require.NoError(t, decodeErr)
		require.NoError(t, frames.Consume(decoded))
		decoded.ReleaseOwners()
		for i := range node.Len {
			size := uint64(0)
			a, beginErr := writer.BeginRecord(t.Context(), data.RecordKindNativeMeasurePartialAggregate, func(ctx context.Context, f data.RecordFragment) error {
				size += uint64(len(f.Data))
				return reader.WriteSegment(ctx, 1, data.RecordKindNativeMeasurePartialAggregate, 0, f.Data)
			})
			require.NoError(t, beginErr)
			require.NoError(t, frame.AppendPartial(t.Context(), a, node, i, []int{3}))
			require.NoError(t, a.Finish(t.Context()))
			require.NoError(t, reader.EndRecord(t.Context(), 1, data.RecordKindNativeMeasurePartialAggregate, size))
			require.NoError(t, records.Consume(row.batch))
		}
	}
	want, _, err := frames.Finish()
	require.NoError(t, err)
	got, _, err := records.Finish()
	require.NoError(t, err)
	require.Len(t, want, 1)
	require.Equal(t, 4, want[0].Len)
	require.Equal(t, want, got)
}
