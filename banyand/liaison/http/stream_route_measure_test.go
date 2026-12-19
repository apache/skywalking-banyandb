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
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

type scriptedMeasureServer struct {
	measurev1.UnimplementedMeasureServiceServer
	stream func(measurev1.MeasureService_StreamQueryServer) error
}

func (s *scriptedMeasureServer) StreamQuery(_ *measurev1.StreamQueryRequest, stream measurev1.MeasureService_StreamQueryServer) error {
	return s.stream(stream)
}

func TestMeasureStreamRouteOutlivesTheWriteTimeout(t *testing.T) {
	const chunks = 4
	address := startGatewayWith(t, func(grpcServer *grpc.Server) {
		measurev1.RegisterMeasureServiceServer(grpcServer, &scriptedMeasureServer{stream: func(stream measurev1.MeasureService_StreamQueryServer) error {
			if err := stream.Send(&measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Header{Header: &modelv1.StreamHeader{EffectiveLimit: 100}}}); err != nil {
				return err
			}
			for i := range chunks {
				// The whole response takes longer than the write timeout of the server.
				time.Sleep(shortWriteTimeout / 2)
				point := &measurev1.DataPoint{Version: int64(i)}
				if err := stream.Send(&measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Chunk{
					Chunk: &measurev1.DataPointChunk{DataPoints: []*measurev1.DataPoint{point}},
				}}); err != nil {
					return err
				}
			}
			return stream.Send(&measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Trailer{Trailer: &modelv1.StreamTrailer{
				Completion: modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED,
			}}})
		}})
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	target := url.URL{Scheme: "http", Host: address, Path: "/api/v1/measure/data/stream"}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), strings.NewReader(`{"query":{"groups":["g"],"name":"m"}}`))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body := bufio.NewReader(resp.Body)
	require.Contains(t, readLine(t, body).Result, "header")
	for i := range chunks {
		require.Contains(t, string(readLine(t, body).Result["chunk"]), fmt.Sprintf(`"version":"%d"`, i))
	}
	require.Contains(t, string(readLine(t, body).Result["trailer"]), "STREAM_COMPLETION_EXHAUSTED")
	_, err = body.ReadByte()
	require.ErrorIs(t, err, io.EOF)
}
