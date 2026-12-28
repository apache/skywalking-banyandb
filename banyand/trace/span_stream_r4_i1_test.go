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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestSpanStreamBoundsDictionaryExpansionOfAllColumnsTogether stores one span with four repetitive 400 KiB projected string
// tags, which the storage keeps dictionary encoded and compressed in a few hundred bytes each, and reads it under a 1 MiB
// lease. Each column alone fits in the lease, together they do not (1.6 MiB), so the read fails, and it must fail before the
// columns expand past the lease together.
func TestSpanStreamBoundsDictionaryExpansionOfAllColumnsTogether(t *testing.T) {
	schema := &databasev1.Trace{
		Metadata:         &commonv1.Metadata{Name: "segment", Group: "span-group"},
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
			{Name: "c1", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "c2", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "c3", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "c4", Type: databasev1.TagType_TAG_TYPE_STRING},
		},
	}
	fixture, err := OpenSpanStreamFixture(t.TempDir(), schema)
	require.NoError(t, err)
	t.Cleanup(fixture.Close)
	noon := spanTestNoon()
	value := strings.Repeat("A", 400<<10)
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{{
		TraceID: "trace-dict4", SpanID: "d1", Span: []byte("b"), Timestamp: noon.Add(time.Second),
		Tags: map[string]any{"c1": value, "c2": value, "c3": value, "c4": value},
	}}))
	lease := &spanTestLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "trace-dict4", dayRange(noon), func(o *model.TraceSpanQueryOptions) {
		o.Tags = []string{"c1", "c2", "c3", "c4"}
	})
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = stream.Next(ctx)
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "the four columns expanded past the whole lease before it rejected the block")
}
