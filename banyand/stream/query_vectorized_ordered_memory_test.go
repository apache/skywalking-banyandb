// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package stream

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

func newTimestampMemoryScan(t *testing.T, lease query.BudgetLease, payloads ...string) *orderedTSVecScan {
	t.Helper()
	bc := generateBlockCursor()
	bc.schemaTagTypes = map[string]pbv1.ValueType{"prompt": pbv1.ValueTypeStr}
	values := make([][]byte, len(payloads))
	for i, payload := range payloads {
		bc.timestamps = append(bc.timestamps, int64(i))
		bc.elementIDs = append(bc.elementIDs, uint64(i))
		values[i] = []byte(payload)
	}
	bc.tagFamilies = []tagFamily{{name: "data", tags: []tag{{name: "prompt", valueType: pbv1.ValueTypeStr, values: values}}}}
	// Deliberately use a low block average: admission must inspect the actual row.
	bc.bm.uncompressedSizeBytes = 4096
	require.NoError(t, lease.Charge(4096))
	sm := &stream{}
	sm.indexSchema.Store(indexSchema{})
	scan := &orderedTSVecScan{
		sm:     sm,
		schema: vstream.BuildStreamBatchSchema([]model.TagProjection{{Family: "data", Names: []string{"prompt"}}}, "", ""),
		lease:  lease, batchSize: len(payloads), asc: true,
		active: orderedTSCursorHeap{asc: true, cursors: []orderedHeldCursor{{held: heldCursor{bc: bc, leaseBytes: 4096}}}},
	}
	t.Cleanup(scan.Release)
	return scan
}

func TestOrderedTSOutputRetainedAcrossSourceRelease(t *testing.T) {
	ctx, lease, base, release := admitCappedBudgetLease(t, 128<<10)
	defer release()
	var batches []*vectorized.RecordBatch
	defer func() {
		for _, batch := range batches {
			batch.ReleaseOwners()
		}
	}()
	previous := base
	for range 3 {
		scan := newTimestampMemoryScan(t, lease, strings.Repeat("p", 8<<10))
		batch, err := scan.NextBatch(ctx)
		require.NoError(t, err)
		require.NotNil(t, batch)
		batches = append(batches, batch)
		scan.Release()
		require.GreaterOrEqual(t, lease.Used()-base, previous-base+uint64(8<<10), "every retained group output must stay charged after its source is released")
		previous = lease.Used()
	}
	for _, batch := range batches {
		tag := batch.Columns[3].(*vectorized.TypedColumn[*modelv1.TagValue]).Data()[0]
		require.Len(t, tag.GetStr().GetValue(), 8<<10)
		batch.ReleaseOwners()
	}
	require.Equal(t, base, lease.Used())
}

func TestOrderedTSOutputAdmissionFailureReleasesPartialBatch(t *testing.T) {
	_, lease, base, release := admitCappedBudgetLease(t, 16<<10)
	defer release()
	scan := newTimestampMemoryScan(t, lease, "small", strings.Repeat("p", 64<<10))
	// Keep the batching target independent of the deliberately tight lease.
	batch, err := scan.NextBatch(context.Background())
	if batch != nil {
		batch.ReleaseOwners()
	}
	require.Error(t, err, "the oversized second row must be rejected before copying")
	require.Nil(t, batch)
	scan.Release()
	require.Equal(t, base, lease.Used(), "partial output reservation must be refunded on error")
}

func TestOrderedTSOutputCanceledBeforeAllocation(t *testing.T) {
	_, lease, base, release := admitCappedBudgetLease(t, 16<<10)
	defer release()
	scan := newTimestampMemoryScan(t, lease, "small")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	batch, err := scan.NextBatch(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, batch)
	scan.Release()
	require.Equal(t, base, lease.Used())
}

// cancelTimestampOutputLease cancels when the copied first payload is admitted,
// after the source block and output columns have already been charged.
type cancelTimestampOutputLease struct {
	query.BudgetLease
	cancel  context.CancelFunc
	charges int
}

func (l *cancelTimestampOutputLease) Charge(size uint64) error {
	if err := l.BudgetLease.Charge(size); err != nil {
		return err
	}
	l.charges++
	if l.charges == 3 {
		l.cancel()
	}
	return nil
}

func TestOrderedTSOutputCancellationReleasesPartialBatch(t *testing.T) {
	_, lease, base, release := admitCappedBudgetLease(t, 128<<10)
	defer release()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelLease := &cancelTimestampOutputLease{BudgetLease: lease, cancel: cancel}
	scan := newTimestampMemoryScan(t, cancelLease, strings.Repeat("p", 8<<10), "second")
	batch, err := scan.NextBatch(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, batch)
	scan.Release()
	require.Equal(t, base, lease.Used(), "cancellation must release the partially copied output")
}

func TestOrderedTSOutputColumnsRejectedBeforeAllocation(t *testing.T) {
	ctx, lease, base, release := admitCappedBudgetLease(t, 4096)
	defer release()
	scan := newTimestampMemoryScan(t, lease, "small")
	batch, err := scan.NextBatch(ctx)
	require.Error(t, err)
	require.Nil(t, batch)
	scan.Release()
	require.Equal(t, base, lease.Used())
}

func TestOrderedTSOutputArrayAndBinaryAccounting(t *testing.T) {
	// Empty strings occupy little encoded space but still need a header per element.
	stringsValue := make([]string, 2048)
	stringsValue = append(stringsValue, "|", `\`, `\|`, "last")
	var stringsEncoded []byte
	var stringPayloadBytes uint64
	for _, value := range stringsValue {
		stringsEncoded = marshalVarArray(stringsEncoded, []byte(value))
		stringPayloadBytes += uint64(len(value))
	}
	intsValue := make([]int64, 1024)
	var intsEncoded []byte
	for i := range intsValue {
		intsValue[i] = int64(i) - 512
		intsEncoded = append(intsEncoded, convert.Int64ToBytes(intsValue[i])...)
	}
	binaryValue := []byte(strings.Repeat("binary", 2048))
	for _, tc := range []struct {
		want            *modelv1.TagValue
		name            string
		encoded         []byte
		valueType       pbv1.ValueType
		minPayloadBytes uint64
	}{
		{
			name: "strings-empty-and-escaped", valueType: pbv1.ValueTypeStrArr, encoded: stringsEncoded,
			want: strArrTagValue(stringsValue), minPayloadBytes: uint64(len(stringsValue))*16 + stringPayloadBytes,
		},
		{
			name: "int-array", valueType: pbv1.ValueTypeInt64Arr, encoded: intsEncoded,
			want: int64ArrTagValue(intsValue), minPayloadBytes: uint64(len(intsValue)) * 8,
		},
		{
			name: "binary", valueType: pbv1.ValueTypeBinaryData, encoded: binaryValue,
			want: binaryDataTagValue(binaryValue), minPayloadBytes: uint64(len(binaryValue)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, lease, base, release := admitCappedBudgetLease(t, 128<<10)
			defer release()
			scan := newTimestampMemoryScan(t, lease, "placeholder")
			cursor := scan.active.cursors[0].held.bc
			cursor.schemaTagTypes["prompt"] = tc.valueType
			cursor.tagFamilies[0].tags[0].valueType = tc.valueType
			encoded := append([]byte(nil), tc.encoded...)
			cursor.tagFamilies[0].tags[0].values[0] = encoded
			batch, err := scan.NextBatch(ctx)
			require.NoError(t, err)
			require.NotNil(t, batch)
			defer batch.ReleaseOwners()
			scan.Release()
			require.GreaterOrEqual(t, lease.Used()-base, tc.minPayloadBytes,
				"decoded backing storage must remain reserved after source release")
			// Recycling the source data must not change the independently owned output.
			clear(encoded)
			got := batch.Columns[3].(*vectorized.TypedColumn[*modelv1.TagValue]).Data()[0]
			require.True(t, proto.Equal(tc.want, got), "decoded output differs from original value")
			batch.ReleaseOwners()
			require.Equal(t, base, lease.Used())
		})
	}
}
