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
	"context"
	"math"
	"net/http"
	"time"

	"google.golang.org/grpc"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
)

const (
	// writeTimeout bounds a whole response. On a streaming route it bounds one write instead.
	writeTimeout = 30 * time.Second

	streamStreamQueryPath  = "/v1/stream/data/stream"
	traceStreamQueryPath   = "/v1/trace/data/stream"
	measureStreamQueryPath = "/v1/measure/data/stream"
	bydbqlStreamQueryPath  = "/v1/bydbql/query/stream"
)

func isStreamQueryMethod(fullMethod string) bool {
	return fullMethod == streamv1.StreamService_StreamQuery_FullMethodName ||
		fullMethod == tracev1.TraceService_StreamQuery_FullMethodName ||
		fullMethod == measurev1.MeasureService_StreamQuery_FullMethodName ||
		fullMethod == bydbqlv1.BydbQLService_StreamQuery_FullMethodName
}

func isStreamQueryPath(path string) bool {
	return path == streamStreamQueryPath || path == traceStreamQueryPath || path == measureStreamQueryPath || path == bydbqlStreamQueryPath
}

// receiveWholeChunks lets the gateway's client receive every chunk the liaison may send. An HTTP caller cannot raise
// the default limit of 4 MiB, a chunk may be larger, and a trace over the chunk target has a chunk of its own. The
// liaison bounds a chunk with the memory of the query, so there is no second limit here. Other calls keep the default.
func receiveWholeChunks(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	if isStreamQueryMethod(method) {
		opts = append(opts, grpc.MaxCallRecvMsgSize(math.MaxInt32))
	}
	return streamer(ctx, desc, cc, method, opts...)
}

// streamRoutes lets the responses of the streaming routes outlive the server's write timeout. Every write and flush of
// such a response gets the timeout for itself, so a client that stopped reading still ends the request.
func streamRoutes(next http.Handler, timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !isStreamQueryPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		sw := &streamWriter{ResponseWriter: w, control: http.NewResponseController(w), timeout: timeout}
		sw.setDeadline(false)
		// The server still writes the end of the response after the handler returned.
		defer sw.setDeadline(true)
		next.ServeHTTP(sw, r)
	})
}

type streamWriter struct {
	http.ResponseWriter
	control *http.ResponseController
	timeout time.Duration
}

// setDeadline bounds the next write, or lifts the bound while the stream waits for its next event.
// A writer without deadlines has no server timeout to extend either, so its error is of no use.
func (w *streamWriter) setDeadline(bounded bool) {
	var deadline time.Time
	if bounded {
		deadline = time.Now().Add(w.timeout)
	}
	_ = w.control.SetWriteDeadline(deadline)
}

func (w *streamWriter) Write(p []byte) (int, error) {
	w.setDeadline(true)
	defer w.setDeadline(false)
	return w.ResponseWriter.Write(p)
}

// FlushError implements the flush of http.ResponseController.
func (w *streamWriter) FlushError() error {
	w.setDeadline(true)
	defer w.setDeadline(false)
	return w.control.Flush()
}

// Flush implements http.Flusher.
func (w *streamWriter) Flush() { _ = w.FlushError() }

// Unwrap gives http.ResponseController the underlying writer.
func (w *streamWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
