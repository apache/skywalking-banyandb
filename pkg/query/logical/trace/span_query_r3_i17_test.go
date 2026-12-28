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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

// TestAnalyzeSpanQueryDeduplicatesProjectionNamesInLinearTime projects 20000 distinct tags and then repeats the last one 20000
// times. Planning must handle the request in time linear in its size, not scan the accepted names once per name.
func TestAnalyzeSpanQueryDeduplicatesProjectionNamesInLinearTime(t *testing.T) {
	const unique, repeats = 20000, 20000
	types := map[string]databasev1.TagType{"trace_id": databasev1.TagType_TAG_TYPE_STRING, "span_id": databasev1.TagType_TAG_TYPE_STRING}
	names := make([]string, 0, unique+repeats)
	for i := 0; i < unique; i++ {
		name := fmt.Sprintf("tag-%05d", i)
		types[name] = databasev1.TagType_TAG_TYPE_STRING
		names = append(names, name)
	}
	last := names[unique-1]
	for i := 0; i < repeats; i++ {
		names = append(names, last)
	}
	req := spanQueryTestRequest(idCriteria("t1"), names...)
	start := time.Now()
	_, _ = AnalyzeSpanQuery(req, "trace_id", "span_id", types)
	elapsed := time.Since(start)
	require.Less(t, elapsed, 200*time.Millisecond, "deduplicating the projection must not take quadratic time")
}
