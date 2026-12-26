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
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

// TestAnalyzeSpanQueryDoesNotPreallocateByTheRawProjectionCount projects one known tag a million times. Only one name is kept,
// so planning the request must not allocate memory in proportion to the number of repeats, which no query budget accounts for.
func TestAnalyzeSpanQueryDoesNotPreallocateByTheRawProjectionCount(t *testing.T) {
	const repeats = 1 << 20
	types := map[string]databasev1.TagType{
		"trace_id": databasev1.TagType_TAG_TYPE_STRING, "span_id": databasev1.TagType_TAG_TYPE_STRING,
		"svc": databasev1.TagType_TAG_TYPE_STRING,
	}
	names := make([]string, repeats)
	for i := range names {
		names[i] = "svc"
	}
	req := spanQueryTestRequest(idCriteria("t1"), names...)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	spec, err := AnalyzeSpanQuery(req, "trace_id", "span_id", types)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Equal(t, []string{"svc"}, spec.Tags)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(4<<20), "planning allocated in proportion to the raw projection count")
}
