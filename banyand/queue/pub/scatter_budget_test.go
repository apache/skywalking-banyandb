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

package pub

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	logical_trace "github.com/apache/skywalking-banyandb/pkg/query/logical/trace"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// remoteScans runs a distributed plan on the nodes of a real queue client and remembers the streams it opened.
type remoteScans struct {
	*pub
	streams []*nodeStream
}

func (r *remoteScans) Scatter(ctx context.Context, topic bus.Topic, message bus.Message, opts queue.ScatterOptions) ([]queue.NodeStream, error) {
	streams, err := r.pub.Scatter(ctx, topic, message, opts)
	for _, s := range streams {
		r.streams = append(r.streams, s.(*nodeStream))
	}
	return streams, err
}

func (r *remoteScans) TimeRange() *modelv1.TimeRange {
	return &modelv1.TimeRange{Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(3600, 0))}
}

func (r *remoteScans) NodeSelectors() map[string][]string { return nil }

// Chunks that a data node sent ahead are in the memory of the liaison while a slow client holds the merge back, so
// the query must be charged for them as it is for the traces in the merge.
func TestScatterChargesPrefetchedChunksOfAStreamedTraceQuery(t *testing.T) {
	const spanBytes = 64 << 10
	tids := []string{"a", "b", "c", "d"}
	bodies := make([][]byte, 0, len(tids))
	for _, tid := range tids {
		body, err := proto.Marshal(&tracev1.InternalQueryResponse{InternalTraces: []*tracev1.InternalTrace{{
			TraceId: tid, Spans: []*tracev1.Span{{SpanId: "s-" + tid, Span: make([]byte, spanBytes)}},
		}}})
		require.NoError(t, err)
		bodies = append(bodies, body)
	}
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		for i, body := range bodies {
			if err := stream.Send(&clusterv1.ScanResponse{Seq: uint32(i + 1), Body: body}); err != nil {
				return err
			}
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	})
	scans := &remoteScans{pub: newScatterPub(t, map[string]string{"n1": addr})}

	schema, err := logical_trace.BuildSchema(&databasev1.Trace{
		Metadata:         &commonv1.Metadata{Name: "t", Group: "g"},
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
		},
	}, nil)
	require.NoError(t, err)
	plan, err := logical_trace.DistributedAnalyze(&tracev1.QueryRequest{Name: "t", Groups: []string{"g"}, Limit: 10}, []logical.Schema{schema})
	require.NoError(t, err)
	streaming, ok := plan.(executor.TraceStreamExecutable)
	require.True(t, ok, "%T must stream its merged traces", plan)

	budget := protector.NewQueryBudget(&protector.Nop{})
	ctx, release, err := budget.AdmitStreamContext(t.Context())
	require.NoError(t, err)
	defer release()
	lease, admitted := query.BudgetLeaseFromContext(ctx)
	require.True(t, admitted)
	usedBefore, reservedBefore := lease.Used(), budget.Reserved()

	var used, reserved uint64
	errStopped := errors.New("the client is gone")
	err = streaming.ExecuteStream(executor.WithDistributedExecutionContext(ctx, scans), func(result model.TraceResult) error {
		require.Equal(t, "a", result.TID)
		require.Len(t, scans.streams, 1)
		// The client does not take the first trace yet. The merge holds it and the second one, and the two chunks
		// after them arrive in the meantime.
		require.Eventually(t, func() bool { return len(scans.streams[0].ch) == 2 }, 10*time.Second, 5*time.Millisecond)
		used, reserved = lease.Used()-usedBefore, budget.Reserved()-reservedBefore
		return errStopped
	})
	require.ErrorIs(t, err, errStopped)

	retained := uint64(len(tids) * spanBytes)
	require.GreaterOrEqual(t, used, retained, "the query must be charged for the chunks that wait in the receive queue")
	require.GreaterOrEqual(t, reserved, retained, "the shared pool must account for the chunks that wait in the receive queue")
	require.Equal(t, usedBefore, lease.Used(), "a canceled scan must return the charge of the chunks nobody took")
	require.Equal(t, reservedBefore, budget.Reserved())
}
