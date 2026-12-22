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

package grpc

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

// serveBufconn serves a test server in memory and returns a client connection to it. At cleanup it stops the server and
// requires released to turn true, proving that the finished queries left nothing behind.
func serveBufconn(t *testing.T, server *grpclib.Server, released func() bool) *grpclib.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener)
	}()
	conn, err := grpclib.NewClient("passthrough:///bufnet", grpclib.WithTransportCredentials(insecure.NewCredentials()),
		grpclib.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		<-served
		require.Eventually(t, released, 10*time.Second, 5*time.Millisecond, "scan, sender and memory must be released")
	})
	return conn
}

// streamResponse is the response of a streamed query of any model.
type streamResponse interface {
	GetHeader() *modelv1.StreamHeader
	GetProgress() *modelv1.StreamProgress
	GetTrailer() *modelv1.StreamTrailer
}

// streamEnds is what every received stream has: its header, its trailer and the error that ended it.
type streamEnds struct {
	header  *modelv1.StreamHeader
	trailer *modelv1.StreamTrailer
	err     error
}

// walkStream receives the rest of a stream and checks each event against the event grammar: the header comes first and
// once, a chunk has rows, no event follows the trailer and a failed stream has none. rows counts the rows of a chunk
// event; onEvent gets every event that passed.
func walkStream[R streamResponse](t *testing.T, ends *streamEnds, recv func() (R, error), rows func(R) int, onEvent func(R)) {
	t.Helper()
	for {
		event, err := recv()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				ends.err = err
				require.Nil(t, ends.trailer, "a failed stream must have no trailer")
			}
			return
		}
		require.Nil(t, ends.trailer, "no event may follow the trailer")
		switch {
		case event.GetHeader() != nil:
			require.Nil(t, ends.header, "the header must come once")
			ends.header = event.GetHeader()
		case ends.header == nil:
			require.Fail(t, "the header must come first")
		case event.GetTrailer() != nil:
			ends.trailer = event.GetTrailer()
		case event.GetProgress() == nil:
			require.NotZero(t, rows(event), "a chunk must have rows")
		}
		onEvent(event)
	}
}
