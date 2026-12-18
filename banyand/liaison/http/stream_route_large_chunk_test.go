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
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
)

// The liaison accepts chunk targets of up to 16 MiB and sends a trace over the target alone. A client behind the gateway
// cannot raise the receive limit of the gateway's own gRPC client, so the gateway must take every such chunk.
func TestStreamRouteDeliversLargeChunks(t *testing.T) {
	onStreamRoutes(t, checkStreamRouteDeliversLargeChunks)
}

func checkStreamRouteDeliversLargeChunks(t *testing.T, route streamRoute) {
	for _, tc := range []struct {
		name      string
		spanBytes int
	}{
		{name: "one trace over the default target", spanBytes: 5 << 20},
		{name: "a chunk for a target of 8 MiB", spanBytes: 8<<20 - 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address, backend := startGateway(t, func(stream tracev1.TraceService_StreamQueryServer) error {
				if err := stream.Send(headerEvent()); err != nil {
					return err
				}
				if err := stream.Send(chunkEvent("large", tc.spanBytes)); err != nil {
					return err
				}
				return stream.Send(&tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Trailer{Trailer: &modelv1.StreamTrailer{
					Completion: modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED,
				}}})
			})
			resp := postStream(t.Context(), t, address, route)
			defer resp.Body.Close()
			require.Equal(t, http.StatusOK, resp.StatusCode)
			body := bufio.NewReaderSize(resp.Body, 1<<20)
			require.Contains(t, readLine(t, body).Result, "header")

			line := readLine(t, body)
			if line.Error != nil {
				require.Failf(t, "the gateway refused a chunk the liaison may send", "code %d: %s", line.Error.Code, line.Error.Message)
			}
			var chunk struct {
				Traces []struct {
					Spans []struct {
						Span []byte `json:"span"`
					} `json:"spans"`
				} `json:"traces"`
			}
			require.NoError(t, json.Unmarshal(line.Result[route.chunk], &chunk))
			require.Len(t, chunk.Traces, 1)
			require.Len(t, chunk.Traces[0].Spans, 1)
			require.Equal(t, tc.spanBytes, len(chunk.Traces[0].Spans[0].Span))

			require.Contains(t, string(readLine(t, body).Result["trailer"]), "STREAM_COMPLETION_EXHAUSTED")
			requireEnded(t, backend)
		})
	}
}
