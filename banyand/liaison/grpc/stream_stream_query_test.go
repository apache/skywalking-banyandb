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

package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type eofScatterClient struct {
	queue.Client
}

func (eofScatterClient) Scatter(context.Context, bus.Topic, bus.Message, bus.ScatterOptions) ([]bus.NodeStream, error) {
	return nil, io.EOF
}

const streamTimestampWindow = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW

type scriptedStreamScan struct {
	*bus.UnImplementedHealthyListener
	script  func(ctx context.Context, send func(any) error) error
	request atomic.Pointer[streamv1.StreamQueryRequest]
	calls   atomic.Int32
	ended   atomic.Int32
}

func (s *scriptedStreamScan) RevStream(ctx context.Context, msg bus.Message, sink bus.Sink) error {
	s.calls.Add(1)
	if request, ok := msg.Data().(*streamv1.StreamQueryRequest); ok {
		s.request.Store(request)
	}
	defer s.ended.Add(1)
	return s.script(ctx, func(payload any) error { return sink.Send(ctx, bus.NewMessage(1, payload)) })
}

type streamElementQueryHarness struct {
	client streamv1.StreamServiceClient
	scan   *scriptedStreamScan
	svc    *streamService
	budget *protector.QueryBudget
}

func newStreamElementQueryHarness(t *testing.T, script func(ctx context.Context, send func(any) error) error, opts ...grpclib.ServerOption) *streamElementQueryHarness {
	t.Helper()
	h := &streamElementQueryHarness{scan: &scriptedStreamScan{script: script}, budget: protector.NewQueryBudget(&protector.Nop{})}
	pipeline := queue.Local()
	if script != nil {
		require.NoError(t, pipeline.SubscribeStream(data.TopicStreamQuery, h.scan))
	}
	h.svc = &streamService{
		discoveryService: &discoveryService{
			groupRepo:  &groupRepo{inflight: make(map[string]*groupInflight)},
			entityRepo: newEmptyEntityRepo(),
		},
		metrics:     newBypassMetrics(),
		broadcaster: pipeline,
		queryBudget: h.budget,
		l:           logger.GetLogger("stream-stream-query-test"),
	}
	h.svc.entityRepo.streamMap = make(map[identity]*databasev1.Stream)
	server := grpclib.NewServer(append(opts, grpclib.StatsHandler(queryAdmissionStatsHandler{}))...)
	streamv1.RegisterStreamServiceServer(server, h.svc)
	h.client = streamv1.NewStreamServiceClient(serveBufconn(t, server, h.released))
	return h
}

func (h *streamElementQueryHarness) released() bool {
	return h.scan.calls.Load() == h.scan.ended.Load() && h.budget.Reserved() == 0 && !senderRunning()
}

func (h *streamElementQueryHarness) requireReleased(t *testing.T) {
	t.Helper()
	require.Eventually(t, h.released, 10*time.Second, 5*time.Millisecond, "scan, sender and memory must be released")
}

func (h *streamElementQueryHarness) open(ctx context.Context, t *testing.T, req *streamv1.StreamQueryRequest) streamv1.StreamService_StreamQueryClient {
	t.Helper()
	stream, err := h.client.StreamQuery(ctx, req)
	require.NoError(t, err)
	return stream
}

type receivedElementStream struct {
	streamEnds
	chunks   []*streamv1.StreamQueryResponse
	progress []*modelv1.StreamProgress
}

func (r *receivedElementStream) elementIDs() []string {
	ids := []string{}
	for _, c := range r.chunks {
		for _, el := range c.GetChunk().GetElements() {
			ids = append(ids, el.GetElementId())
		}
	}
	return ids
}

func receiveElementEvents(t *testing.T, stream streamv1.StreamService_StreamQueryClient) *receivedElementStream {
	t.Helper()
	out := &receivedElementStream{}
	walkStream(t, &out.streamEnds, stream.Recv,
		func(e *streamv1.StreamQueryResponse) int { return len(e.GetChunk().GetElements()) },
		func(e *streamv1.StreamQueryResponse) {
			switch ev := e.GetEvent().(type) {
			case *streamv1.StreamQueryResponse_Chunk:
				out.chunks = append(out.chunks, e)
			case *streamv1.StreamQueryResponse_Progress:
				out.progress = append(out.progress, ev.Progress)
			}
		})
	return out
}

func streamedElement(id string, bodyBytes int) *streamv1.QueryResponse {
	return &streamv1.QueryResponse{Elements: []*streamv1.Element{{
		ElementId: id,
		TagFamilies: []*modelv1.TagFamily{{
			Name: "f",
			Tags: []*modelv1.Tag{{
				Key:   "k",
				Value: &modelv1.TagValue{Value: &modelv1.TagValue_BinaryData{BinaryData: make([]byte, bodyBytes)}},
			}},
		}},
	}}}
}

func streamElementRequest(limit uint32) *streamv1.StreamQueryRequest {
	return &streamv1.StreamQueryRequest{Query: &streamv1.QueryRequest{Groups: []string{"g"}, Name: "s", Limit: limit}}
}

func numberedElements(n, bodyBytes int) func(context.Context, func(any) error) error {
	return func(_ context.Context, send func(any) error) error {
		if err := send(&executor.StreamPlan{Semantics: queryEquivalent}); err != nil {
			return err
		}
		for i := range n {
			if err := send(streamedElement(fmt.Sprintf("e%03d", i), bodyBytes)); err != nil {
				return err
			}
		}
		return nil
	}
}

func numberedElementIDs(n int) []string {
	ids := make([]string, 0, n)
	for i := range n {
		ids = append(ids, fmt.Sprintf("e%03d", i))
	}
	return ids
}

func TestStreamStreamQueryStateMachineAndChunks(t *testing.T) {
	const (
		exhausted    = modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED
		limitReached = modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED
	)
	t.Run("chunks and stats", func(t *testing.T) {
		const rows, bodyBytes = 20, 300
		h := newStreamElementQueryHarness(t, numberedElements(rows, bodyBytes))
		req := streamElementRequest(100)
		req.Options = &modelv1.StreamOptions{MaxChunkRows: 7}
		got := receiveElementEvents(t, h.open(t.Context(), t, req))
		require.NoError(t, got.err)
		require.Equal(t, numberedElementIDs(rows), got.elementIDs())
		require.Equal(t, uint32(7), got.header.GetEffectiveOptions().GetMaxChunkRows())
		require.Equal(t, uint64(2<<20), got.header.GetEffectiveOptions().GetMaxChunkBytes())
		sizes := make([]int, 0, len(got.chunks))
		var totalBytes uint64
		for _, c := range got.chunks {
			totalBytes += uint64(proto.Size(c))
			sizes = append(sizes, len(c.GetChunk().GetElements()))
		}
		require.Equal(t, []int{7, 7, 6}, sizes)
		stats := got.trailer.GetStats()
		require.Equal(t, uint64(rows), stats.GetRows())
		require.Equal(t, uint64(3), stats.GetChunks())
		require.Equal(t, totalBytes, stats.GetBytes())
		require.Equal(t, exhausted, got.trailer.GetCompletion())
	})

	t.Run("completion and default limit 20", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			available int
			want      int
			effective uint64
			limit     uint32
			complete  modelv1.StreamCompletion
		}{
			{name: "empty", limit: 5, effective: 5, complete: exhausted},
			{name: "below limit", available: 4, limit: 5, want: 4, effective: 5, complete: exhausted},
			{name: "exact limit", available: 5, limit: 5, want: 5, effective: 5, complete: limitReached},
			{name: "default limit", available: 25, want: 20, effective: 20, complete: limitReached},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newStreamElementQueryHarness(t, numberedElements(tc.available, 10))
				got := receiveElementEvents(t, h.open(t.Context(), t, streamElementRequest(tc.limit)))
				require.NoError(t, got.err)
				require.Equal(t, numberedElementIDs(tc.want), got.elementIDs())
				require.Equal(t, tc.complete, got.trailer.GetCompletion())
				require.Equal(t, tc.effective, got.header.GetEffectiveLimit())
			})
		}
	})

	t.Run("progress events while scan waits", func(t *testing.T) {
		received := make(chan struct{})
		nodes := &executor.NodeProgress{}
		h := newStreamElementQueryHarness(t, func(ctx context.Context, send func(any) error) error {
			nodes.Opened(2)
			if err := send(&executor.StreamPlan{Semantics: streamTimestampWindow, Nodes: nodes}); err != nil {
				return err
			}
			if err := send(streamedElement("first", 10)); err != nil {
				return err
			}
			nodes.Finished()
			select {
			case <-received:
			case <-ctx.Done():
				return ctx.Err()
			}
			return send(streamedElement("second", 10))
		})
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		req := streamElementRequest(10)
		req.Options = &modelv1.StreamOptions{
			ProgressIntervalMs:        1,
			StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 123},
		}
		stream := h.open(ctx, t, req)
		event, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, streamTimestampWindow, event.GetHeader().GetResultSemantics())
		require.Equal(t, uint64(123), event.GetHeader().GetEffectiveOptions().GetStreamDeduplicationWindow().GetMaxTimestampDistanceNs())

		event, err = stream.Recv()
		require.NoError(t, err)
		require.Equal(t, "first", event.GetChunk().GetElements()[0].GetElementId())
		sent := uint64(proto.Size(event))

		event, err = stream.Recv()
		require.NoError(t, err)
		require.True(t, proto.Equal(&modelv1.StreamProgress{NodesTotal: 2, NodesDone: 1, RowsSent: 1, BytesSent: sent}, event.GetProgress()))
		close(received)

		event, err = stream.Recv()
		require.NoError(t, err)
		require.Equal(t, "second", event.GetChunk().GetElements()[0].GetElementId())
		event, err = stream.Recv()
		require.NoError(t, err)
		require.Equal(t, uint32(2), event.GetTrailer().GetStats().GetNodesQueried())
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestStreamStreamQueryShortCircuitAndNoNodes(t *testing.T) {
	revision := func(h *streamElementQueryHarness, createdAt time.Time) {
		h.svc.entityRepo.streamMap[identity{name: "s", group: "g"}] = &databasev1.Stream{
			Metadata: &commonv1.Metadata{Name: "s", Group: "g", ModRevision: 7}, CreatedAt: timestamppb.New(createdAt),
		}
		h.svc.entityRepo.entitiesMap[identity{name: "s", group: "g"}] = partition.Locator{ModRevision: 7}
	}
	begin := time.Now().Add(-2 * time.Hour).Truncate(time.Millisecond)
	for _, tc := range []struct {
		name      string
		known     int64
		status    modelv1.Status
		withWin   bool
		wantSeman modelv1.StreamResultSemantics
	}{
		{name: "gate default", known: 3, status: modelv1.Status_STATUS_EXPIRED_SCHEMA, wantSeman: queryEquivalent},
		{name: "clamp preserves window semantics", known: 7, status: modelv1.Status_STATUS_SUCCEED, withWin: true, wantSeman: streamTimestampWindow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newStreamElementQueryHarness(t, numberedElements(1, 10))
			revision(h, time.Now())
			req := streamElementRequest(0)
			req.Query.Trace = true
			req.Query.GroupModRevisions = map[string]int64{"g": tc.known}
			req.Query.TimeRange = &modelv1.TimeRange{Begin: timestamppb.New(begin), End: timestamppb.New(begin.Add(time.Minute))}
			if tc.withWin {
				req.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 500}}
			}
			got := receiveElementEvents(t, h.open(t.Context(), t, req))
			require.NoError(t, got.err)
			require.Zero(t, h.scan.calls.Load())
			require.True(t, got.header.GetShortCircuit())
			require.Equal(t, map[string]modelv1.Status{"g": tc.status}, got.header.GetGroupStatuses())
			require.Equal(t, tc.wantSeman, got.header.GetResultSemantics())
			require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, got.trailer.GetCompletion())
			require.NotNil(t, got.trailer.GetTraceQueryResult())
		})
	}

	t.Run("no nodes returns io.EOF cleanly", func(t *testing.T) {
		h := newStreamElementQueryHarness(t, nil)
		h.svc.broadcaster = eofScatterClient{Client: h.svc.broadcaster}
		req := streamElementRequest(5)
		req.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 77}}
		got := receiveElementEvents(t, h.open(t.Context(), t, req))
		require.NoError(t, got.err)
		require.False(t, got.header.GetShortCircuit())
		require.Equal(t, streamTimestampWindow, got.header.GetResultSemantics())
		require.Empty(t, got.chunks)
		require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED, got.trailer.GetCompletion())
		require.Zero(t, got.trailer.GetStats().GetNodesQueried())
	})
}

func TestStreamStreamQueryWindowAndErrors(t *testing.T) {
	t.Run("rejects index order with stream_deduplication_window before header", func(t *testing.T) {
		h := newStreamElementQueryHarness(t, numberedElements(1, 10))
		req := streamElementRequest(5)
		req.Query.OrderBy = &modelv1.QueryOrder{IndexRuleName: "idx_score"}
		req.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 100}}
		got := receiveElementEvents(t, h.open(t.Context(), t, req))
		require.Equal(t, codes.InvalidArgument, status.Code(got.err))
		require.Nil(t, got.header)
		require.Zero(t, h.scan.calls.Load())
	})

	t.Run("pre-header and post-header errors have no trailer", func(t *testing.T) {
		for _, tc := range []struct {
			err  error
			name string
			code codes.Code
		}{
			{name: "invalid query", err: executor.InvalidQuery(errors.New("bad order")), code: codes.InvalidArgument},
			{name: "memory", err: common.NewErrorWithStatus(modelv1.Status_STATUS_RESOURCE_EXHAUSTED, "oom"), code: codes.ResourceExhausted},
			{name: "unavailable", err: fmt.Errorf("node n1: %w", queue.ErrScanIdleTimeout), code: codes.Unavailable},
		} {
			t.Run(tc.name+" pre-header", func(t *testing.T) {
				h := newStreamElementQueryHarness(t, func(context.Context, func(any) error) error { return tc.err })
				got := receiveElementEvents(t, h.open(t.Context(), t, streamElementRequest(5)))
				require.Equal(t, tc.code, status.Code(got.err))
				require.Nil(t, got.header)
				require.Nil(t, got.trailer)
			})
			t.Run(tc.name+" post-header", func(t *testing.T) {
				delivered := make(chan struct{})
				h := newStreamElementQueryHarness(t, func(ctx context.Context, send func(any) error) error {
					if err := numberedElements(2, 10)(ctx, send); err != nil {
						return err
					}
					<-delivered
					return tc.err
				})
				req := streamElementRequest(10)
				req.Options = &modelv1.StreamOptions{MaxChunkRows: 2}
				stream := h.open(t.Context(), t, req)
				_, err := stream.Recv() // header
				require.NoError(t, err)
				_, err = stream.Recv() // chunk
				require.NoError(t, err)
				close(delivered)
				_, err = stream.Recv()
				require.Equal(t, tc.code, status.Code(err))
			})
		}
	})

	t.Run("execution trace captured even when limit reached", func(t *testing.T) {
		h := newStreamElementQueryHarness(t, func(ctx context.Context, send func(any) error) error {
			if err := numberedElements(4, 10)(ctx, send); err != nil {
				return err
			}
			return send(&streamv1.QueryResponse{Trace: &commonv1.Trace{Spans: []*commonv1.Span{{Message: "node-span"}}}})
		})
		req := streamElementRequest(2)
		req.Query.Trace = true
		got := receiveElementEvents(t, h.open(t.Context(), t, req))
		require.NoError(t, got.err)
		require.Len(t, got.elementIDs(), 2)
		require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED, got.trailer.GetCompletion())
		require.Contains(t, got.trailer.GetTraceQueryResult().String(), "node-span")
		require.Contains(t, got.trailer.GetTraceQueryResult().String(), "stream-grpc")
	})

	t.Run("blocked send timeout", func(t *testing.T) {
		h := newStreamElementQueryHarness(t, func(ctx context.Context, send func(any) error) error {
			return numberedElements(1<<20, 100<<10)(ctx, send)
		})
		h.svc.sendTimeout = 200 * time.Millisecond
		stream := h.open(t.Context(), t, streamElementRequest(100000))
		_, err := stream.Recv() // header
		require.NoError(t, err)
		h.requireReleased(t)
		for {
			_, err = stream.Recv()
			if err != nil {
				break
			}
		}
		require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	})
}

func TestStreamStreamQueryAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name     string
		policy   string
		user     string
		groups   []string
		recorded []Decision
		code     codes.Code
	}{
		{name: "RBAC off", policy: streamQueryUsers, user: "writer", groups: []string{"g", "h"}, code: codes.OK},
		{name: "read-only user", policy: streamQueryRBAC, user: "reader", groups: []string{"g", "h"}, recorded: []Decision{DecisionAllow}, code: codes.OK},
		{
			name: "no read permission", policy: streamQueryRBAC, user: "writer", groups: []string{"g"},
			recorded: []Decision{DecisionDeny}, code: codes.PermissionDenied,
		},
		{
			name: "one of two groups", policy: streamQueryRBAC, user: "partial", groups: []string{"g", "h"},
			recorded: []Decision{DecisionDeny}, code: codes.PermissionDenied,
		},
		{name: "unknown user", policy: streamQueryRBAC, user: "nobody", groups: []string{"g"}, recorded: []Decision{DecisionDeny}, code: codes.Unauthenticated},
		{name: "no query", policy: streamQueryRBAC, user: "reader", recorded: []Decision{DecisionInvalidRequest}, code: codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reloader, _ := newStreamQueryReloader(t, tc.policy)
			observer := &countingObserver{}
			h := newStreamElementQueryHarness(t, numberedElements(1, 10),
				grpclib.ChainStreamInterceptor(NewAuthorizationStreamInterceptor(reloader, GlobalMethodPolicies(), observer)))
			req := &streamv1.StreamQueryRequest{}
			if tc.groups != nil {
				req.Query = &streamv1.QueryRequest{Groups: tc.groups, Name: "s"}
			}
			ctx := metadata.AppendToOutgoingContext(t.Context(), "username", tc.user, "password", "secret")
			got := receiveElementEvents(t, h.open(ctx, t, req))
			require.Equal(t, tc.code, status.Code(got.err), "%v", got.err)
			require.Equal(t, tc.recorded, observer.recorded())
			if tc.code != codes.OK {
				require.Nil(t, got.header)
				require.Zero(t, h.scan.calls.Load())
			}
		})
	}
}

func TestStreamStreamQueryDoesNotMutateDefaultTimeRange(t *testing.T) {
	h := newStreamElementQueryHarness(t, numberedElements(1, 10))
	createdAt := time.Now().UTC().Truncate(time.Millisecond)
	origBegin := timestamp.DefaultTimeRange.GetBegin().AsTime()
	h.svc.entityRepo.streamMap[identity{name: "s", group: "g"}] = &databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: "s", Group: "g", ModRevision: 7}, CreatedAt: timestamppb.New(createdAt),
	}
	h.svc.entityRepo.entitiesMap[identity{name: "s", group: "g"}] = partition.Locator{ModRevision: 7}
	req := &streamv1.QueryRequest{
		Groups:            []string{"g"},
		Name:              "s",
		GroupModRevisions: map[string]int64{"g": 7},
	}
	got := receiveElementEvents(t, h.open(t.Context(), t, &streamv1.StreamQueryRequest{Query: req}))
	require.NoError(t, got.err)
	require.True(t, timestamp.DefaultTimeRange.GetBegin().AsTime().Equal(origBegin), "global DefaultTimeRange must remain immutable")
	sentReq := h.scan.request.Load()
	require.NotNil(t, sentReq)
	require.True(t, sentReq.GetQuery().GetTimeRange().GetBegin().AsTime().Equal(createdAt))
}
