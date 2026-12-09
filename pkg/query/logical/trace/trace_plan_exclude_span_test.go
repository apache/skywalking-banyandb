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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// recordingTraceExecutionContext records the storage query options a local plan passes to the trace engine.
type recordingTraceExecutionContext struct {
	opts []model.TraceQueryOptions
}

func (r *recordingTraceExecutionContext) Query(_ context.Context, opts model.TraceQueryOptions) (model.TraceQueryResult, error) {
	r.opts = append(r.opts, opts)
	return nil, nil
}

func (r *recordingTraceExecutionContext) GetTagValueDecoder() model.TagValueDecoder {
	return nil
}

// recordingDistributedContext records the request a distributed plan sends to the data nodes.
type recordingDistributedContext struct {
	fakeDistributedContext
	requests []*tracev1.QueryRequest
}

func (r *recordingDistributedContext) Scatter(_ context.Context, _ bus.Topic, message bus.Message, _ bus.ScatterOptions) ([]bus.NodeStream, error) {
	request, ok := message.Data().(*tracev1.QueryRequest)
	if ok {
		r.requests = append(r.requests, request)
	}
	return nil, nil
}

func excludeSpanTestSchema(t *testing.T) (*commonv1.Metadata, logical.Schema) {
	t.Helper()
	metadata := &commonv1.Metadata{Name: "trace", Group: "default"}
	traceSchema, schemaErr := BuildSchema(&databasev1.Trace{
		Metadata:         metadata,
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
			{Name: "payload", Type: databasev1.TagType_TAG_TYPE_DATA_BINARY},
		},
	}, []*databasev1.IndexRule{{Metadata: &commonv1.Metadata{Name: "timestamp"}, Tags: []string{"timestamp"}}})
	require.NoError(t, schemaErr)
	return metadata, traceSchema
}

func excludeSpanTestRequest(metadata *commonv1.Metadata, excludeSpan bool) *tracev1.QueryRequest {
	return &tracev1.QueryRequest{
		Name:   metadata.Name,
		Groups: []string{metadata.Group},
		TimeRange: &modelv1.TimeRange{
			Begin: timestamppb.New(time.Unix(0, 0)),
			End:   timestamppb.New(time.Unix(3600, 0)),
		},
		TagProjection: []string{"payload"},
		Limit:         10,
		ExcludeSpan:   excludeSpan,
	}
}

// TestLocalPlanPassesExcludeSpanToStorage verifies that the local plan hands the request's exclude_span to the trace
// engine through model.TraceQueryOptions, so storage can skip the span bodies.
func TestLocalPlanPassesExcludeSpanToStorage(t *testing.T) {
	metadata, traceSchema := excludeSpanTestSchema(t)
	for _, excludeSpan := range []bool{false, true} {
		ec := &recordingTraceExecutionContext{}
		plan, analyzeErr := Analyze(excludeSpanTestRequest(metadata, excludeSpan), []*commonv1.Metadata{metadata},
			[]logical.Schema{traceSchema}, []executor.TraceExecutionContext{ec},
			[]string{"trace_id"}, []string{"span_id"}, []string{"timestamp"})
		require.NoError(t, analyzeErr)
		resultIterator, executeErr := plan.(executor.TraceExecutable).Execute(context.Background())
		require.NoError(t, executeErr)
		collect(t, resultIterator)
		require.Len(t, ec.opts, 1, "the plan must query storage once")
		require.Equal(t, excludeSpan, ec.opts[0].ExcludeSpan, "storage must see exclude_span=%v", excludeSpan)
	}
}

// TestDistributedPlanForwardsExcludeSpanToDataNodes verifies that the request the distributed plan sends to the data
// nodes carries the client's exclude_span, so the data nodes skip the span bodies too.
func TestDistributedPlanForwardsExcludeSpanToDataNodes(t *testing.T) {
	metadata, traceSchema := excludeSpanTestSchema(t)
	for _, excludeSpan := range []bool{false, true} {
		plan, analyzeErr := DistributedAnalyze(excludeSpanTestRequest(metadata, excludeSpan), []logical.Schema{traceSchema})
		require.NoError(t, analyzeErr)
		dctx := &recordingDistributedContext{}
		ctx := executor.WithDistributedExecutionContext(context.Background(), dctx)
		resultIterator, executeErr := plan.(executor.TraceExecutable).Execute(ctx)
		require.NoError(t, executeErr)
		collect(t, resultIterator)
		require.Len(t, dctx.requests, 1, "the plan must scatter one request")
		require.Equal(t, excludeSpan, dctx.requests[0].GetExcludeSpan(), "data nodes must see exclude_span=%v", excludeSpan)
	}
}
