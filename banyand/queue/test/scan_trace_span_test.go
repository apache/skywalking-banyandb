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

package test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

func scatterSpanTopic(ctx context.Context, t *testing.T, client queue.Client) queue.NodeStream {
	t.Helper()
	streams, err := client.Scatter(ctx, data.TopicTraceSpanQuery, bus.NewMessage(1, &tracev1.QueryRequest{Groups: []string{"g"}}), queue.ScatterOptions{Prefetch: 2})
	require.NoError(t, err)
	require.Len(t, streams, 1)
	t.Cleanup(streams[0].Close)
	return streams[0]
}

func spanBatchFrame(t *testing.T) []byte {
	t.Helper()
	frame, err := data.EncodeTraceSpanBatch(&data.TraceSpanBatch{
		SpanIDs: []string{"s1"},
		Spans:   [][]byte{[]byte("body")},
		Columns: [][]*modelv1.TagValue{{{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 5}}}}},
	})
	require.NoError(t, err)
	return frame
}

// TestScanTraceSpanTopicDeliversNativeFrames sends READY, a batch and END_TRACE over a real data-node server and decodes them
// on the publisher side, while the old trace topic of the same server keeps its own listener and codec.
func TestScanTraceSpanTopicDeliversNativeFrames(t *testing.T) {
	ready := data.EncodeTraceSpanReady(&data.TraceSpanReady{
		Version: data.TraceSpanProtocolVersion, TraceID: "t1",
		Columns: []data.TraceSpanColumn{{Name: "code", Type: databasev1.TagType_TAG_TYPE_INT}},
	})
	client, _, stop := startQueueNode(t, "scan-trace-span", func(server queue.Server) error {
		if err := server.SubscribeStream(data.TopicTraceQuery, &scanListener{fn: func(ctx context.Context, _ bus.Message, sink bus.Sink) error {
			return sink.Send(ctx, traceChunk("old"))
		}}); err != nil {
			return err
		}
		return server.SubscribeStream(data.TopicTraceSpanQuery, &scanListener{fn: func(ctx context.Context, m bus.Message, sink bus.Sink) error {
			if _, ok := m.Data().(*tracev1.QueryRequest); !ok {
				return io.ErrUnexpectedEOF
			}
			for _, frame := range [][]byte{ready, spanBatchFrame(t), data.EncodeTraceSpanEnd(&data.TraceSpanEnd{Spans: 1, Batches: 1})} {
				if err := sink.Send(ctx, bus.NewMessage(1, frame)); err != nil {
					return err
				}
			}
			return nil
		}})
	})
	defer stop()
	ctx := context.Background()

	stream := scatterSpanTopic(ctx, t, client)
	checker := &data.TraceSpanStreamChecker{}
	kinds := make([]data.TraceSpanRecordKind, 0, 3)
	for {
		msg, err := stream.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		frame, ok := msg.Data().([]byte)
		require.True(t, ok, "the span topic delivers raw frames, got %T", msg.Data())
		record, decodeErr := data.DecodeTraceSpanFrame(frame)
		require.NoError(t, decodeErr)
		require.NoError(t, checker.Accept(record))
		kinds = append(kinds, record.Kind)
	}
	require.NoError(t, checker.Complete())
	require.Equal(t, []data.TraceSpanRecordKind{data.TraceSpanRecordReady, data.TraceSpanRecordBatch, data.TraceSpanRecordEndTrace}, kinds)

	// The old topic and its frame are untouched.
	oldStreams, err := client.Scatter(ctx, data.TopicTraceQuery, bus.NewMessage(1, &tracev1.QueryRequest{Groups: []string{"g"}}), queue.ScatterOptions{Prefetch: 2})
	require.NoError(t, err)
	t.Cleanup(oldStreams[0].Close)
	msg, err := oldStreams[0].Next(ctx)
	require.NoError(t, err)
	require.Equal(t, "old", chunkID(t, msg))
}

// TestScanTraceSpanTopicIsRejectedByANodeWithoutIt is the old-node case: a node that never subscribed the span topic refuses the scan,
// and the caller sees an error rather than an empty trace.
func TestScanTraceSpanTopicIsRejectedByANodeWithoutIt(t *testing.T) {
	client, _, stop := startQueueNode(t, "scan-old-node", func(server queue.Server) error {
		return server.SubscribeStream(data.TopicTraceQuery, &scanListener{fn: func(ctx context.Context, _ bus.Message, sink bus.Sink) error {
			return sink.Send(ctx, traceChunk("old"))
		}})
	})
	defer stop()
	ctx := context.Background()
	stream := scatterSpanTopic(ctx, t, client)
	_, err := stream.Next(ctx)
	require.Error(t, err)
	require.NotErrorIs(t, err, io.EOF)
	require.ErrorContains(t, err, "no listener")
}
