// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for additional
// information regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package http

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/liaison/pkg/auth"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

const shortWriteTimeout = 500 * time.Millisecond

type scriptedTraceServer struct {
	tracev1.UnimplementedTraceServiceServer
	stream func(tracev1.TraceService_StreamQueryServer) error
	ended  chan struct{}
}

func (s *scriptedTraceServer) StreamQuery(_ *tracev1.StreamQueryRequest, stream tracev1.TraceService_StreamQueryServer) error {
	defer close(s.ended)
	return s.stream(stream)
}

func (s *scriptedTraceServer) Query(ctx context.Context, _ *tracev1.QueryRequest) (*tracev1.QueryResponse, error) {
	select {
	case <-time.After(3 * shortWriteTimeout):
	case <-ctx.Done():
	}
	return &tracev1.QueryResponse{}, nil
}

// scriptedBydbQLServer follows the script of the trace server with the events of BydbQL.
type scriptedBydbQLServer struct {
	bydbqlv1.UnimplementedBydbQLServiceServer
	trace *scriptedTraceServer
}

func (s *scriptedBydbQLServer) StreamQuery(_ *bydbqlv1.StreamQueryRequest, stream bydbqlv1.BydbQLService_StreamQueryServer) error {
	return s.trace.StreamQuery(nil, &bydbQLEventStream{ServerStream: stream, stream: stream})
}

type bydbQLEventStream struct {
	grpc.ServerStream
	stream bydbqlv1.BydbQLService_StreamQueryServer
}

func (s *bydbQLEventStream) Send(event *tracev1.StreamQueryResponse) error {
	out := &bydbqlv1.StreamQueryResponse{}
	switch e := event.GetEvent().(type) {
	case *tracev1.StreamQueryResponse_Header:
		out.Event = &bydbqlv1.StreamQueryResponse_Header{Header: &bydbqlv1.StreamQueryHeader{
			Header: e.Header, ResultType: bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_TRACE,
		}}
	case *tracev1.StreamQueryResponse_Chunk:
		out.Event = &bydbqlv1.StreamQueryResponse_TraceChunk{TraceChunk: e.Chunk}
	case *tracev1.StreamQueryResponse_Trailer:
		out.Event = &bydbqlv1.StreamQueryResponse_Trailer{Trailer: e.Trailer}
	}
	return s.stream.Send(out)
}

// scriptedMeasureServer replays the trace script as measure events, one data point per trace.
type scriptedMeasureServer struct {
	measurev1.UnimplementedMeasureServiceServer
	trace *scriptedTraceServer
}

func (s *scriptedMeasureServer) StreamQuery(_ *measurev1.StreamQueryRequest, stream measurev1.MeasureService_StreamQueryServer) error {
	return s.trace.StreamQuery(nil, &measureEventStream{ServerStream: stream, stream: stream})
}

type measureEventStream struct {
	grpc.ServerStream
	stream measurev1.MeasureService_StreamQueryServer
}

func (s *measureEventStream) Send(event *tracev1.StreamQueryResponse) error {
	out := &measurev1.StreamQueryResponse{}
	switch e := event.GetEvent().(type) {
	case *tracev1.StreamQueryResponse_Header:
		out.Event = &measurev1.StreamQueryResponse_Header{Header: e.Header}
	case *tracev1.StreamQueryResponse_Chunk:
		points := make([]*measurev1.DataPoint, 0, len(e.Chunk.GetTraces()))
		for _, trace := range e.Chunk.GetTraces() {
			points = append(points, &measurev1.DataPoint{
				TagFamilies: []*modelv1.TagFamily{{Name: "default", Tags: []*modelv1.Tag{{
					Key: "trace_id", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: trace.GetTraceId()}}},
				}}}},
				Fields: []*measurev1.DataPoint_Field{{
					Name: "span", Value: &modelv1.FieldValue{Value: &modelv1.FieldValue_BinaryData{BinaryData: trace.GetSpans()[0].GetSpan()}},
				}},
			})
		}
		out.Event = &measurev1.StreamQueryResponse_Chunk{Chunk: &measurev1.DataPointChunk{DataPoints: points}}
	case *tracev1.StreamQueryResponse_Trailer:
		out.Event = &measurev1.StreamQueryResponse_Trailer{Trailer: e.Trailer}
	}
	return s.stream.Send(out)
}

// scriptedStreamServer replays the trace script as stream events, one element per trace.
type scriptedStreamServer struct {
	streamv1.UnimplementedStreamServiceServer
	trace *scriptedTraceServer
}

func (s *scriptedStreamServer) StreamQuery(_ *streamv1.StreamQueryRequest, stream streamv1.StreamService_StreamQueryServer) error {
	return s.trace.StreamQuery(nil, &streamEventStream{ServerStream: stream, stream: stream})
}

type streamEventStream struct {
	grpc.ServerStream
	stream streamv1.StreamService_StreamQueryServer
}

func (s *streamEventStream) Send(event *tracev1.StreamQueryResponse) error {
	out := &streamv1.StreamQueryResponse{}
	switch e := event.GetEvent().(type) {
	case *tracev1.StreamQueryResponse_Header:
		out.Event = &streamv1.StreamQueryResponse_Header{Header: e.Header}
	case *tracev1.StreamQueryResponse_Chunk:
		elements := make([]*streamv1.Element, 0, len(e.Chunk.GetTraces()))
		for _, tr := range e.Chunk.GetTraces() {
			var payload []byte
			if spans := tr.GetSpans(); len(spans) > 0 {
				payload = spans[0].GetSpan()
			}
			elements = append(elements, &streamv1.Element{
				ElementId: tr.GetTraceId(),
				TagFamilies: []*modelv1.TagFamily{{
					Name: "f",
					Tags: []*modelv1.Tag{{
						Key:   "b",
						Value: &modelv1.TagValue{Value: &modelv1.TagValue_BinaryData{BinaryData: payload}},
					}},
				}},
			})
		}
		out.Event = &streamv1.StreamQueryResponse_Chunk{Chunk: &streamv1.ElementChunk{Elements: elements}}
	case *tracev1.StreamQueryResponse_Trailer:
		out.Event = &streamv1.StreamQueryResponse_Trailer{Trailer: e.Trailer}
	}
	return s.stream.Send(out)
}

// streamRoute is a streaming route of the gateway. payloads returns the payload size of every span in a chunk.
type streamRoute struct {
	payloads func(t *testing.T, chunk json.RawMessage) []int
	name     string
	path     string
	body     string
	chunk    string
}

var streamQueryRoutes = []streamRoute{
	{name: "stream", path: "/api/v1/stream/data/stream", body: `{"query":{"groups":["g"],"name":"s"}}`, chunk: "chunk", payloads: streamPayloads},
	{name: "trace", path: "/api/v1/trace/data/stream", body: `{"query":{"groups":["g"],"name":"t"}}`, chunk: "chunk", payloads: tracePayloads},
	{
		name: "bydbql", path: "/api/v1/bydbql/query/stream", body: `{"query":{"query":"SELECT () FROM TRACE t IN g"}}`,
		chunk: "traceChunk", payloads: tracePayloads,
	},
	{name: "measure", path: "/api/v1/measure/data/stream", body: `{"query":{"groups":["g"],"name":"m"}}`, chunk: "chunk", payloads: measurePayloads},
}

func streamPayloads(t *testing.T, raw json.RawMessage) []int {
	var chunk struct {
		Elements []struct {
			TagFamilies []struct {
				Tags []struct {
					Value struct {
						BinaryData []byte `json:"binaryData"`
					} `json:"value"`
				} `json:"tags"`
			} `json:"tagFamilies"`
		} `json:"elements"`
	}
	require.NoError(t, json.Unmarshal(raw, &chunk))
	var sizes []int
	for _, elem := range chunk.Elements {
		for _, family := range elem.TagFamilies {
			for _, tag := range family.Tags {
				sizes = append(sizes, len(tag.Value.BinaryData))
			}
		}
	}
	return sizes
}

func tracePayloads(t *testing.T, raw json.RawMessage) []int {
	var chunk struct {
		Traces []struct {
			Spans []struct {
				Span []byte `json:"span"`
			} `json:"spans"`
		} `json:"traces"`
	}
	require.NoError(t, json.Unmarshal(raw, &chunk))
	var sizes []int
	for _, trace := range chunk.Traces {
		for _, span := range trace.Spans {
			sizes = append(sizes, len(span.Span))
		}
	}
	return sizes
}

func measurePayloads(t *testing.T, raw json.RawMessage) []int {
	var chunk struct {
		DataPoints []struct {
			Fields []struct {
				Value struct {
					BinaryData []byte `json:"binaryData"`
				} `json:"value"`
			} `json:"fields"`
		} `json:"dataPoints"`
	}
	require.NoError(t, json.Unmarshal(raw, &chunk))
	var sizes []int
	for _, point := range chunk.DataPoints {
		for _, field := range point.Fields {
			sizes = append(sizes, len(field.Value.BinaryData))
		}
	}
	return sizes
}

// onStreamRoutes runs the test on every streaming route: they differ in the messages only.
func onStreamRoutes(t *testing.T, test func(t *testing.T, route streamRoute)) {
	for _, route := range streamQueryRoutes {
		t.Run(route.name, func(t *testing.T) { test(t, route) })
	}
}

func headerEvent() *tracev1.StreamQueryResponse {
	return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Header{Header: &modelv1.StreamHeader{EffectiveLimit: 20}}}
}

func chunkEvent(id string, spanBytes int) *tracev1.StreamQueryResponse {
	return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Chunk{Chunk: &tracev1.TraceChunk{Traces: []*tracev1.Trace{
		{TraceId: id, Spans: []*tracev1.Span{{SpanId: id, Span: make([]byte, spanBytes)}}},
	}}}}
}

// startGateway runs the HTTP server with a short write timeout in front of a gRPC server that follows the script.
func startGateway(t *testing.T, script func(tracev1.TraceService_StreamQueryServer) error) (string, *scriptedTraceServer) {
	t.Helper()
	backend := &scriptedTraceServer{stream: script, ended: make(chan struct{})}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	streamv1.RegisterStreamServiceServer(grpcServer, &scriptedStreamServer{trace: backend})
	tracev1.RegisterTraceServiceServer(grpcServer, backend)
	bydbqlv1.RegisterBydbQLServiceServer(grpcServer, &scriptedBydbQLServer{trace: backend})
	measurev1.RegisterMeasureServiceServer(grpcServer, &scriptedMeasureServer{trace: backend})
	go func() { _ = grpcServer.Serve(listener) }()
	ports, err := test.AllocateFreePorts(1)
	require.NoError(t, err)
	gateway := NewServer(auth.InitAuthReloader()).(*server)
	gateway.host, gateway.port, gateway.grpcAddr = "127.0.0.1", uint32(ports[0]), listener.Addr().String()
	require.NoError(t, gateway.Validate())
	require.NoError(t, gateway.PreRun(t.Context()))
	gateway.srv.WriteTimeout = shortWriteTimeout
	stopped := gateway.Serve()
	t.Cleanup(func() {
		gateway.GracefulStop()
		<-stopped
		grpcServer.Stop()
	})
	address := net.JoinHostPort(gateway.host, strconv.Itoa(ports[0]))
	require.Eventually(t, func() bool {
		conn, dialErr := net.Dial("tcp", address)
		if dialErr != nil {
			return false
		}
		_ = conn.Close()
		return true
	}, 10*time.Second, 10*time.Millisecond)
	return address, backend
}

func postStream(ctx context.Context, t *testing.T, address string, route streamRoute) *http.Response {
	t.Helper()
	target := url.URL{Scheme: "http", Host: address, Path: route.path}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), strings.NewReader(route.body))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	return resp
}

type gatewayLine struct {
	Result map[string]json.RawMessage `json:"result"`
	Error  *struct {
		Message string `json:"message"`
		Code    int    `json:"code"`
	} `json:"error"`
}

func readLine(t *testing.T, r *bufio.Reader) gatewayLine {
	t.Helper()
	raw, err := r.ReadBytes('\n')
	require.NoError(t, err)
	var line gatewayLine
	require.NoError(t, json.Unmarshal(raw, &line), string(raw))
	return line
}

func requireEnded(t *testing.T, backend *scriptedTraceServer) {
	t.Helper()
	select {
	case <-backend.ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the query behind the gateway is still running")
	}
}

func TestStreamRouteOutlivesTheWriteTimeout(t *testing.T) {
	onStreamRoutes(t, checkStreamRouteOutlivesTheWriteTimeout)
}

func checkStreamRouteOutlivesTheWriteTimeout(t *testing.T, route streamRoute) {
	const chunks = 5
	next := make(chan struct{})
	address, backend := startGateway(t, func(stream tracev1.TraceService_StreamQueryServer) error {
		if err := stream.Send(headerEvent()); err != nil {
			return err
		}
		for i := range chunks {
			<-next
			time.Sleep(shortWriteTimeout / 2)
			if err := stream.Send(chunkEvent(fmt.Sprintf("t%d", i), 10)); err != nil {
				return err
			}
		}
		return stream.Send(&tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Trailer{Trailer: &modelv1.StreamTrailer{
			Completion: modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED,
		}}})
	})
	resp := postStream(t.Context(), t, address, route)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body := bufio.NewReader(resp.Body)
	require.Contains(t, readLine(t, body).Result, "header")
	for i := range chunks {
		// The next chunk is only made after this line arrived, so every event is flushed on its own.
		next <- struct{}{}
		line := readLine(t, body)
		require.Contains(t, string(line.Result[route.chunk]), fmt.Sprintf("t%d", i))
	}
	require.Contains(t, string(readLine(t, body).Result["trailer"]), "STREAM_COMPLETION_EXHAUSTED")
	_, err := body.ReadByte()
	require.ErrorIs(t, err, io.EOF)
	requireEnded(t, backend)
}

func TestUnaryRouteKeepsTheWriteTimeout(t *testing.T) {
	address, _ := startGateway(t, nil)
	target := url.URL{Scheme: "http", Host: address, Path: "/api/v1/trace/data"}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, target.String(), strings.NewReader(`{"groups":["g"],"name":"t"}`))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err, "a unary response after the write timeout must not be delivered")
}

func TestStreamRouteReportsFailures(t *testing.T) { onStreamRoutes(t, checkStreamRouteReportsFailures) }

func checkStreamRouteReportsFailures(t *testing.T, route streamRoute) {
	t.Run("after a chunk", func(t *testing.T) {
		address, backend := startGateway(t, func(stream tracev1.TraceService_StreamQueryServer) error {
			if err := stream.Send(headerEvent()); err != nil {
				return err
			}
			if err := stream.Send(chunkEvent("t0", 10)); err != nil {
				return err
			}
			return status.Error(codes.Unavailable, "node n1 is lost")
		})
		resp := postStream(t.Context(), t, address, route)
		defer resp.Body.Close()
		body := bufio.NewReader(resp.Body)
		require.Contains(t, readLine(t, body).Result, "header")
		require.Contains(t, readLine(t, body).Result, route.chunk)
		failure := readLine(t, body)
		require.Nil(t, failure.Result)
		require.Equal(t, int(codes.Unavailable), failure.Error.Code)
		require.Equal(t, "node n1 is lost", failure.Error.Message)
		requireEnded(t, backend)
	})
	t.Run("before the header", func(t *testing.T) {
		address, backend := startGateway(t, func(tracev1.TraceService_StreamQueryServer) error {
			return status.Error(codes.PermissionDenied, "permission denied")
		})
		resp := postStream(t.Context(), t, address, route)
		defer resp.Body.Close()
		require.Equal(t, http.StatusForbidden, resp.StatusCode)
		requireEnded(t, backend)
	})
}

func TestStreamRouteCancelsTheQuery(t *testing.T) { onStreamRoutes(t, checkStreamRouteCancelsTheQuery) }

func checkStreamRouteCancelsTheQuery(t *testing.T, route streamRoute) {
	// The query has no end of its own: only its context stops it.
	endless := func(spanBytes int) func(tracev1.TraceService_StreamQueryServer) error {
		return func(stream tracev1.TraceService_StreamQueryServer) error {
			if err := stream.Send(headerEvent()); err != nil {
				return err
			}
			for {
				if spanBytes == 0 {
					<-stream.Context().Done()
					return stream.Context().Err()
				}
				if err := stream.Send(chunkEvent("t", spanBytes)); err != nil {
					return err
				}
			}
		}
	}
	t.Run("disconnected client", func(t *testing.T) {
		address, backend := startGateway(t, endless(0))
		ctx, cancel := context.WithCancel(t.Context())
		resp := postStream(ctx, t, address, route)
		readLine(t, bufio.NewReader(resp.Body))
		cancel()
		_ = resp.Body.Close()
		requireEnded(t, backend)
	})
	t.Run("client that stopped reading", func(t *testing.T) {
		address, backend := startGateway(t, endless(1<<20))
		resp := postStream(t.Context(), t, address, route)
		defer resp.Body.Close()
		requireEnded(t, backend)
	})
}
