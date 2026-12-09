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
	cryptorand "crypto/rand"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// blockChargeLease is a query lease with a fixed limit that records every charge it is asked for.
type blockChargeLease struct {
	requests []uint64
	limit    uint64
	used     uint64
	mu       sync.Mutex
}

func (l *blockChargeLease) Charge(bytes uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.requests = append(l.requests, bytes)
	if l.used+bytes > l.limit {
		return errors.New("block charge lease exhausted")
	}
	l.used += bytes
	return nil
}

func (l *blockChargeLease) Refund(bytes uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if bytes > l.used {
		bytes = l.used
	}
	l.used -= bytes
}

func (l *blockChargeLease) Limit() uint64 { return l.limit }

func (l *blockChargeLease) Used() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *blockChargeLease) Owner() any { return l }

func (l *blockChargeLease) largestRequest() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var largest uint64
	for _, request := range l.requests {
		largest = max(largest, request)
	}
	return largest
}

// TestTraceGroupLoaderChargesExcludedTraceBlockByBlock verifies that a span-excluded trace spread over several blocks is
// charged to the query lease block by block as it is decoded, so the lease bounds what the trace holds while it is being
// assembled; the whole trace must never be decoded first and charged at once.
func TestTraceGroupLoaderChargesExcludedTraceBlockByBlock(t *testing.T) {
	const (
		blockTagSize = 400 * 1024
		tagName      = "blockChargeTag"
		traceID      = "block-charge-trace"
	)
	oneBlock := func(spanID string) *traces {
		payload := make([]byte, blockTagSize)
		_, err := cryptorand.Read(payload)
		require.NoError(t, err)
		return &traces{
			traceIDs:   []string{traceID},
			timestamps: []int64{1},
			tags:       [][]*tagValue{{{tag: tagName, valueType: pbv1.ValueTypeBinaryData, value: payload}}},
			spans:      [][]byte{[]byte("s")},
			spanIDs:    []string{spanID},
		}
	}
	// Parts are never merged, so the trace stays in two blocks.
	tmpPath, defFn := test.Space(require.New(t))
	defer defFn()
	tst, tsErr := newTSTable(
		fs.NewLocalFileSystem(), tmpPath, common.Position{},
		logger.GetLogger("test"), timestamp.TimeRange{},
		option{flushTimeout: 0, mergePolicy: newMergePolicy(3, 1, run.Bytes(1)), protector: protector.Nop{}},
		nil,
	)
	require.NoError(t, tsErr)
	defer tst.Close()
	tst.mustAddTraces(oneBlock("block-span-1"), nil)
	time.Sleep(100 * time.Millisecond)
	tst.mustAddTraces(oneBlock("block-span-2"), nil)
	time.Sleep(100 * time.Millisecond)

	tr := newParityTrace()
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{
			TagProjection: &model.TagProjection{Names: []string{tagName}},
			ExcludeSpan:   true,
		},
		schemaTagTypes: map[string]pbv1.ValueType{tagName: pbv1.ValueTypeBinaryData},
		traceIDs:       []string{traceID},
	}
	buildCtx := context.Background()
	phase1Batch, phase1Err := tr.buildVectorizedPhase1TraceBatch(buildCtx, qo, nil, sidx.QueryRequest{}, false, 0)
	require.NoError(t, phase1Err)
	batch, batchErr := tr.buildVectorizedScanBatch(buildCtx, []*tsTable{tst}, qo, phase1Batch)
	require.NoError(t, batchErr)
	require.Len(t, batch.cursors, 2, "the trace must span two blocks")

	// The lease has room for one block of the trace, not both.
	lease := &blockChargeLease{limit: 600 * 1024}
	ctx := query.WithBudgetLease(context.Background(), lease)
	result, err := newVectorizedTraceQueryResult(ctx, batch, qo, nil, nil, nil, nil)
	if result != nil {
		defer result.Release()
	}
	require.LessOrEqual(t, lease.largestRequest(), uint64(blockTagSize+1024),
		"the trace must be charged one block at a time as it is decoded, not all at once after decoding")
	require.Error(t, err, "the trace does not fit the lease, so the query must fail")
}
