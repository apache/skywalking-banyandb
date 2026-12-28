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

package data

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

// TestEncodeTraceSpanBatchAllocatesNoMoreThanItsReservation encodes a batch with a 1 MiB binary tag and checks that the encoder
// allocates about what TraceSpanBatchSize told the caller to reserve, with no second copy of the tag payload.
func TestEncodeTraceSpanBatchAllocatesNoMoreThanItsReservation(t *testing.T) {
	batch := &TraceSpanBatch{
		SpanIDs: []string{"s1"},
		Columns: [][]*modelv1.TagValue{{{Value: &modelv1.TagValue_BinaryData{BinaryData: make([]byte, 1<<20)}}}},
	}
	reserved := uint64(TraceSpanBatchSize(batch))
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	frame, err := EncodeTraceSpanBatch(batch)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.NotEmpty(t, frame)
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, reserved+64<<10, "the encoding must not allocate beyond the reserved frame")
}
