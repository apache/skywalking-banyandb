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

package dquery

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	logical_trace "github.com/apache/skywalking-banyandb/pkg/query/logical/trace"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
)

func TestTraceStreamSemantics(t *testing.T) {
	const (
		equivalent = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
		runs       = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS
	)
	for _, tc := range []struct {
		selectors map[string][]string
		name      string
		index     string
		groups    []string
		want      modelv1.StreamResultSemantics
	}{
		{name: "trace ID order", groups: []string{"g"}, want: equivalent},
		{name: "trace ID order over stages and groups", groups: []string{"g", "h"}, selectors: map[string][]string{"g": {"type=hot", "type=warm"}}, want: equivalent},
		{name: "key order in one group", index: "duration", groups: []string{"g"}, want: equivalent},
		{name: "key order in one stage", index: "duration", groups: []string{"g"}, selectors: map[string][]string{"g": {"type=hot"}}, want: equivalent},
		{name: "key order over two stages", index: "duration", groups: []string{"g"}, selectors: map[string][]string{"g": {"type=hot", "type=warm"}}, want: runs},
		{name: "key order over two groups", index: "duration", groups: []string{"g", "h"}, want: runs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &tracev1.QueryRequest{Groups: tc.groups, OrderBy: &modelv1.QueryOrder{IndexRuleName: tc.index}}
			require.Equal(t, tc.want, traceStreamSemantics(req, tc.selectors))
		})
	}
}

type streamTraceService struct {
	trace.Service
	err error
}

func (s *streamTraceService) Trace(metadata *commonv1.Metadata) (trace.Trace, error) {
	return &streamTrace{metadata: metadata}, s.err
}

func (s *streamTraceService) LoadGroup(name string) (resourceSchema.Group, bool) {
	return streamGroup{name: name}, true
}

type streamGroup struct {
	resourceSchema.Group
	name string
}

func (g streamGroup) GetSchema() *commonv1.Group {
	return &commonv1.Group{Metadata: &commonv1.Metadata{Name: g.name}, ResourceOpts: &commonv1.ResourceOpts{}}
}

type streamTrace struct {
	trace.Trace
	metadata *commonv1.Metadata
}

func (s *streamTrace) GetSchema() *databasev1.Trace {
	return &databasev1.Trace{
		Metadata:         s.metadata,
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
		},
	}
}

func (s *streamTrace) GetIndexRules() []*databasev1.IndexRule { return nil }

type scriptedNode struct {
	err    error
	name   string
	tids   []string
	closed bool
}

func (n *scriptedNode) Node() string { return n.name }

func (*scriptedNode) Stage() int { return 0 }

func (n *scriptedNode) Next(context.Context) (bus.Message, error) {
	if len(n.tids) == 0 {
		return bus.Message{}, n.err
	}
	tid := n.tids[0]
	n.tids = n.tids[1:]
	frame := logical_trace.EncodeTraceResultFrame([]model.TraceResult{{TID: tid, SpanIDs: []string{"s-" + tid}, Spans: [][]byte{[]byte(tid)}}})
	return bus.NewMessageWithNode(1, n.name, frame), nil
}

func (n *scriptedNode) Close() { n.closed = true }

type scriptedScatterer struct {
	err   error
	nodes []*scriptedNode
	opts  bus.ScatterOptions
}

func (s *scriptedScatterer) Scatter(_ context.Context, _ bus.Topic, _ bus.Message, opts bus.ScatterOptions) ([]bus.NodeStream, error) {
	s.opts = opts
	if s.err != nil {
		return nil, s.err
	}
	streams := make([]bus.NodeStream, 0, len(s.nodes))
	for _, n := range s.nodes {
		streams = append(streams, n)
	}
	return streams, nil
}

type messageSink func(data any) error

func (s messageSink) Send(_ context.Context, m bus.Message) error { return s(m.Data()) }

func streamProcessor(scatterer bus.Scatterer, serviceErr error) *traceQueryProcessor {
	return &traceQueryProcessor{
		traceService: &streamTraceService{err: serviceErr},
		scatterer:    scatterer,
		queryService: &queryService{
			log: logger.GetLogger("dquery"), nodeID: "liaison",
			maxChunkBytes: defaultMaxChunkBytes, maxChunkRowsTrace: defaultMaxChunkRowsTrace,
		},
	}
}

func streamRequest() *tracev1.QueryRequest {
	return &tracev1.QueryRequest{Name: "t", Groups: []string{"g"}, Limit: 10, TimeRange: &modelv1.TimeRange{
		Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(3600, 0)),
	}}
}

func TestTraceRevStreamSendsThePlanThenEachTrace(t *testing.T) {
	scatterer := &scriptedScatterer{nodes: []*scriptedNode{
		{name: "n1", tids: []string{"a", "c"}, err: io.EOF},
		{name: "n2", tids: []string{"b", "c"}, err: io.EOF},
	}}
	req := streamRequest()
	req.Trace = true
	var plan *executor.StreamPlan
	var tids []string
	var debugTraces int
	ctx := bus.WithChunkLimits(context.Background(), bus.ChunkLimits{MaxRows: 7, MaxBytes: 1 << 10})
	err := streamProcessor(scatterer, nil).RevStream(ctx, bus.NewMessage(1, req), messageSink(func(data any) error {
		if plan == nil {
			plan = data.(*executor.StreamPlan)
			require.Zero(t, plan.Nodes.Total(), "the plan comes before any scan is opened")
			return nil
		}
		resp := data.(*tracev1.InternalQueryResponse)
		require.Zero(t, debugTraces, "the execution trace comes last")
		if resp.TraceQueryResult != nil {
			debugTraces++
			require.Empty(t, resp.InternalTraces)
			return nil
		}
		require.Len(t, resp.InternalTraces, 1)
		tids = append(tids, resp.InternalTraces[0].TraceId)
		return nil
	}))
	require.NoError(t, err)
	require.Equal(t, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT, plan.Semantics)
	require.Equal(t, []string{"a", "b", "c"}, tids)
	require.Equal(t, 1, debugTraces)
	require.Equal(t, uint32(2), plan.Nodes.Total())
	require.Equal(t, uint32(2), plan.Nodes.Done())
	require.True(t, scatterer.opts.CancelOnClose)
	require.Equal(t, uint32(7), scatterer.opts.MaxChunkRows)
	require.Equal(t, uint64(1<<10), scatterer.opts.MaxChunkBytes)
}

func TestTraceRevStreamFailures(t *testing.T) {
	ignore := messageSink(func(any) error { return nil })
	run := func(p *traceQueryProcessor, sink bus.Sink) error {
		return p.RevStream(context.Background(), bus.NewMessage(1, streamRequest()), sink)
	}

	t.Run("planning", func(t *testing.T) {
		err := run(streamProcessor(&scriptedScatterer{}, trace.ErrTraceNotFound), messageSink(func(any) error {
			t.Fatal("nothing may be sent before the query is planned")
			return nil
		}))
		require.ErrorIs(t, err, executor.ErrInvalidQuery)
	})
	t.Run("opening the scans", func(t *testing.T) {
		openErr := errors.New("no active nodes")
		err := run(streamProcessor(&scriptedScatterer{err: openErr}, nil), ignore)
		require.ErrorIs(t, err, queue.ErrScatterFailed)
		require.ErrorIs(t, err, openErr)
	})
	t.Run("a node after its first trace", func(t *testing.T) {
		nodeErr := errors.New("disk read failed")
		scatterer := &scriptedScatterer{nodes: []*scriptedNode{
			{name: "good", tids: []string{"a", "b"}, err: io.EOF}, {name: "bad", tids: []string{"a"}, err: nodeErr},
		}}
		var plan *executor.StreamPlan
		err := run(streamProcessor(scatterer, nil), messageSink(func(data any) error {
			if p, ok := data.(*executor.StreamPlan); ok {
				plan = p
			}
			return nil
		}))
		require.ErrorIs(t, err, nodeErr)
		require.Less(t, plan.Nodes.Done(), plan.Nodes.Total())
		for _, n := range scatterer.nodes {
			require.True(t, n.closed, n.name)
		}
	})
	t.Run("the requester", func(t *testing.T) {
		sendErr := errors.New("client is gone")
		require.ErrorIs(t, run(streamProcessor(&scriptedScatterer{}, nil), messageSink(func(any) error { return sendErr })), sendErr)
	})
}
