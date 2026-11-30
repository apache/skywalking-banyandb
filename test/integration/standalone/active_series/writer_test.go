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

package active_series_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
)

func TestSeriesWriterStopDrainsInFlight(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	backend := &drainStreamServer{started: make(chan struct{}), release: make(chan struct{}), aborted: make(chan struct{})}
	streamv1.RegisterStreamServiceServer(server, backend)
	//panicdiag:allow-rawgo test server stopped by cleanup
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	t.Cleanup(func() { _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///active-series-writer", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	w := startWriter(conn, "stop", 0, 1, 0)
	t.Cleanup(w.Stop)
	select {
	case <-backend.started:
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not start")
	}
	stopped := make(chan struct{})
	//panicdiag:allow-rawgo test verifies Stop waits for the blocked server
	go func() {
		w.Stop()
		close(stopped)
	}()
	select {
	case <-backend.aborted:
		t.Error("Stop canceled an in-flight write before the server acknowledged it")
	case <-stopped:
		t.Error("Stop returned before the server acknowledged the in-flight write")
	case <-time.After(50 * time.Millisecond):
	}
	close(backend.release)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return after the write completed")
	}
	require.Equal(t, uint64(1), w.Accepted())
	require.Zero(t, w.Rejected())
}

type drainStreamServer struct {
	streamv1.UnimplementedStreamServiceServer
	started chan struct{}
	release chan struct{}
	aborted chan struct{}
}

func (s *drainStreamServer) Write(stream streamv1.StreamService_WriteServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	close(s.started)
	select {
	case <-stream.Context().Done():
		close(s.aborted)
		return stream.Context().Err()
	case <-s.release:
	}
	for {
		if err = stream.Send(&streamv1.WriteResponse{
			Metadata: req.GetMetadata(), MessageId: req.GetMessageId(), Status: modelv1.Status_STATUS_SUCCEED.String(),
		}); err != nil {
			return err
		}
		req, err = stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
