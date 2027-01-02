// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package trace

import (
	"context"
	"runtime"
	"testing"

	klauspost "github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

type primaryScratchCreditLease struct {
	countingLease
	watch     bool
	before    uint64
	allocated uint64
}

func (l *primaryScratchCreditLease) Charge(n uint64) error {
	if l.watch {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		l.allocated = stats.TotalAlloc - l.before
		l.watch = false
	}
	return l.countingLease.Charge(n)
}

func TestQualificationChargesPrimaryScratchBeforeAllocation(t *testing.T) {
	bm := &blockMetadata{traceID: "big", count: 1, spans: &dataBlock{size: 1}}
	plain := bm.marshal(nil)
	// A non-single-segment Zstandard frame with no content size, an 8 MiB
	// window and a single final raw block containing real primary metadata.
	block := uint32(len(plain))<<3 | 1
	frame := append([]byte{0x28, 0xb5, 0x2f, 0xfd, 0, 0x68, byte(block), byte(block >> 8), byte(block >> 16)}, plain...)
	var header klauspost.Header
	require.NoError(t, header.Decode(frame))
	require.False(t, header.HasFCS)
	require.Equal(t, uint64(8<<20), header.WindowSize)

	lease := &primaryScratchCreditLease{countingLease: countingLease{limit: 8 << 20}}
	budget := &primaryBlockBudget{ctx: query.WithBudgetLease(context.Background(), lease)}
	defer budget.release()
	pi := &partIter{compressedPrimaryBuf: frame}
	require.NoError(t, budget.begin(pi, uint64(len(frame))))
	require.Less(t, lease.Used(), uint64(1024))

	// Observe the first charge after the compressed input is already covered.
	// The old path allocates nearly 4 MiB before that charge, even though
	// the final decoded metadata occupies only a few bytes.
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	lease.before = stats.TotalAlloc
	lease.watch = true
	decoded, err := budget.decompress(pi)
	if lease.watch {
		runtime.ReadMemStats(&stats)
		lease.allocated = stats.TotalAlloc - lease.before
		lease.watch = false
	}
	require.NoError(t, err)
	require.Equal(t, plain, decoded)
	require.Less(t, lease.allocated, uint64(2<<20), "primary decompression allocated a large destination before acquiring query credit")
}
