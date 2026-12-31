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

package querybench

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

// writeHandlerServer answers every write stream with handle.
type writeHandlerServer struct {
	tracev1.UnimplementedTraceServiceServer
	handle func(tracev1.TraceService_WriteServer) error
}

func (s writeHandlerServer) Write(stream tracev1.TraceService_WriteServer) error {
	return s.handle(stream)
}

// startWriteServer serves handle in memory with the smallest flow control windows, so unread responses block the server
// soon. The returned channel receives the result of every handled stream.
func startWriteServer(t *testing.T, handle func(tracev1.TraceService_WriteServer) error) (tracev1.TraceServiceClient, <-chan error) {
	t.Helper()
	const window = 1<<16 - 1
	listener := bufconn.Listen(window)
	server := grpc.NewServer(grpc.InitialWindowSize(window), grpc.InitialConnWindowSize(window))
	handled := make(chan error, 1)
	tracev1.RegisterTraceServiceServer(server, writeHandlerServer{handle: func(stream tracev1.TraceService_WriteServer) error {
		err := handle(stream)
		handled <- err
		return err
	}})
	served := make(chan error, 1)
	task := run.Go(context.Background(), "querybench.write-test-server", logger.GetLogger("querybench"), func(context.Context) {
		served <- server.Serve(listener)
	})
	conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithInitialWindowSize(window), grpc.WithInitialConnWindowSize(window),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		task.Wait()
		<-served
	})
	return tracev1.NewTraceServiceClient(conn), handled
}

func writeRequest(version int) *tracev1.WriteRequest {
	return &tracev1.WriteRequest{Version: uint64(version), Span: make([]byte, 8<<10)}
}

// sendRequests produces count requests and stops at the first one that cannot be sent.
func sendRequests(count int) func(func(*tracev1.WriteRequest) error) error {
	return func(send func(*tracev1.WriteRequest) error) error {
		for version := 1; version <= count; version++ {
			if err := send(writeRequest(version)); err != nil {
				return err
			}
		}
		return nil
	}
}

func writeContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(t.Context(), 30*time.Second)
}

// A server rejects a row and keeps answering the following ones, as the liaison does. All answers have to be read, or the
// server blocks while the client still sends, and the first rejection is the error.
func checkWriteRejectionDrained(t *testing.T) {
	const requests = 200
	received := 0
	client, handled := startWriteServer(t, func(stream tracev1.TraceService_WriteServer) error {
		for {
			req, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			received++
			resp := &tracev1.WriteResponse{Version: req.GetVersion(), Status: modelv1.Status_STATUS_SUCCEED.String()}
			if req.GetVersion() > 1 {
				resp.Status = modelv1.Status_STATUS_INVALID_TIMESTAMP.String() + strings.Repeat(".", 8<<10)
			}
			if err = stream.Send(resp); err != nil {
				return err
			}
		}
	})
	ctx, cancel := writeContext(t)
	defer cancel()
	err := sendTraceWrites(ctx, client, sendRequests(requests))
	if err == nil || !strings.Contains(err.Error(), "trace write failed version=2 ") {
		t.Fatalf("got %.200v, want the rejection of version 2", err)
	}
	if handlerErr := <-handled; handlerErr != nil || received != requests {
		t.Fatalf("the server read %d of %d requests: %v", received, requests, handlerErr)
	}
}

// A server that ends the stream makes the next Send fail with EOF. The answer of the server is the error.
func checkWriteSendFailure(t *testing.T) {
	for _, rejectFirst := range []bool{false, true} {
		client, _ := startWriteServer(t, func(stream tracev1.TraceService_WriteServer) error {
			if _, err := stream.Recv(); err != nil {
				return err
			}
			if rejectFirst {
				if err := stream.Send(&tracev1.WriteResponse{Version: 1, Status: modelv1.Status_STATUS_INTERNAL_ERROR.String()}); err != nil {
					return err
				}
			}
			return status.Error(codes.ResourceExhausted, "full")
		})
		ctx, cancel := writeContext(t)
		var sendErr error
		err := sendTraceWrites(ctx, client, func(send func(*tracev1.WriteRequest) error) error {
			sendErr = sendRequests(100000)(send)
			return sendErr
		})
		cancel()
		if !errors.Is(sendErr, io.EOF) {
			t.Fatalf("the send failed with %v, want EOF", sendErr)
		}
		if rejectFirst {
			if err == nil || !strings.Contains(err.Error(), "trace write failed version=1 status=STATUS_INTERNAL_ERROR") {
				t.Fatalf("got %v, want the rejection that came before the end of the stream", err)
			}
		} else if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("got %v, want the status of the server", err)
		}
	}
}

func checkWriteCancellation(t *testing.T) {
	arrived := make(chan struct{})
	client, handled := startWriteServer(t, func(stream tracev1.TraceService_WriteServer) error {
		if _, err := stream.Recv(); err != nil {
			return err
		}
		close(arrived)
		// The server never answers.
		<-stream.Context().Done()
		return stream.Context().Err()
	})
	ctx, cancel := writeContext(t)
	defer cancel()
	err := sendTraceWrites(ctx, client, func(send func(*tracev1.WriteRequest) error) error {
		if sendErr := send(writeRequest(1)); sendErr != nil {
			return sendErr
		}
		<-arrived
		cancel()
		return nil
	})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("got %v, want a canceled write", err)
	}
	if handlerErr := <-handled; !errors.Is(handlerErr, context.Canceled) {
		t.Fatalf("the server ended with %v", handlerErr)
	}
}

// A failure to generate a request still closes the stream and waits for the answers.
func checkWriteProducerFailure(t *testing.T) {
	client, handled := startWriteServer(t, func(stream tracev1.TraceService_WriteServer) error {
		for {
			if _, err := stream.Recv(); errors.Is(err, io.EOF) {
				return nil
			} else if err != nil {
				return err
			}
		}
	})
	ctx, cancel := writeContext(t)
	defer cancel()
	failure := errors.New("cannot generate")
	err := sendTraceWrites(ctx, client, func(send func(*tracev1.WriteRequest) error) error {
		if sendErr := send(writeRequest(1)); sendErr != nil {
			return sendErr
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("got %v, want %v", err, failure)
	}
	if handlerErr := <-handled; handlerErr != nil {
		t.Fatalf("the stream was not closed: %v", handlerErr)
	}
}

// fakeWriteStream fails where a real stream cannot be made to fail. It answers with responses and ends once it is closed.
type fakeWriteStream struct {
	tracev1.TraceService_WriteClient
	sendErr   error
	closeErr  error
	closed    chan struct{}
	responses []*tracev1.WriteResponse
	panics    bool
}

func (s *fakeWriteStream) Send(*tracev1.WriteRequest) error { return s.sendErr }

func (s *fakeWriteStream) CloseSend() error {
	close(s.closed)
	return s.closeErr
}

func (s *fakeWriteStream) Recv() (*tracev1.WriteResponse, error) {
	if s.panics {
		panic("receiver")
	}
	if len(s.responses) > 0 {
		resp := s.responses[0]
		s.responses = s.responses[1:]
		return resp, nil
	}
	<-s.closed
	return nil, io.EOF
}

type fakeWriteClient struct {
	tracev1.TraceServiceClient
	stream  *fakeWriteStream
	openErr error
}

func (c fakeWriteClient) Write(context.Context, ...grpc.CallOption) (tracev1.TraceService_WriteClient, error) {
	return c.stream, c.openErr
}

func checkWriteErrorPrecedence(t *testing.T) {
	openErr, sendErr, closeErr := errors.New("open"), errors.New("send"), errors.New("close")
	rejected := []*tracev1.WriteResponse{{Version: 7, Status: modelv1.Status_STATUS_INTERNAL_ERROR.String()}}
	for _, tc := range []struct {
		client fakeWriteClient
		want   error
		name   string
		text   string
	}{
		{name: "open", client: fakeWriteClient{openErr: openErr}, want: openErr, text: "open trace write stream"},
		{name: "send before close", client: fakeWriteClient{stream: &fakeWriteStream{sendErr: sendErr, closeErr: closeErr}}, want: sendErr},
		{name: "close", client: fakeWriteClient{stream: &fakeWriteStream{closeErr: closeErr}}, want: closeErr},
		{
			name: "response before send and close", text: "trace write failed version=7",
			client: fakeWriteClient{stream: &fakeWriteStream{sendErr: sendErr, closeErr: closeErr, responses: rejected}},
		},
		{name: "receiver panic", client: fakeWriteClient{stream: &fakeWriteStream{panics: true}}, text: "trace write receiver panicked: receiver"},
	} {
		if tc.client.stream != nil {
			tc.client.stream.closed = make(chan struct{})
		}
		err := sendTraceWrites(t.Context(), tc.client, sendRequests(1))
		if err == nil || !strings.Contains(err.Error(), tc.text) || (tc.want != nil && !errors.Is(err, tc.want)) {
			t.Errorf("%s: got %v", tc.name, err)
		}
		if tc.client.stream != nil {
			select {
			case <-tc.client.stream.closed:
			default:
				t.Errorf("%s: the stream was not closed", tc.name)
			}
		}
	}
}

func TestSendTraceWrites(t *testing.T) {
	t.Run("rejected responses are drained", checkWriteRejectionDrained)
	t.Run("send failure", checkWriteSendFailure)
	t.Run("cancellation", checkWriteCancellation)
	t.Run("producer failure", checkWriteProducerFailure)
	t.Run("error precedence", checkWriteErrorPrecedence)
}
