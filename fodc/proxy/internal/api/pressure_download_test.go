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

package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	fodcv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/fodc/v1"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/pressure"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/registry"
)

type fetchFunc func(onChunk func([]byte) error) error

func (f fetchFunc) FetchPressureProfile(_ context.Context, _ string, _ *fodcv1.FetchPressureProfile, onChunk func([]byte) error) error {
	return f(onChunk)
}

// A cut profile must not look like a whole one.
func TestPressureProfileDownload_AFailedAgentBreaksTheConnection(t *testing.T) {
	for name, tc := range map[string]struct {
		err     error
		readErr error
		sent    string
		status  int
	}{
		"whole":                  {sent: "profile", status: http.StatusOK},
		"fails after a chunk":    {sent: "prof", err: errors.New("disconnected"), status: http.StatusOK, readErr: io.ErrUnexpectedEOF},
		"fails before any chunk": {err: errors.New("evicted"), status: http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			server, reg, _ := newTestServer(t)
			identity := registry.AgentIdentity{PodName: "data-0", Role: "datanode", ContainerNames: []string{"banyandb"}}
			agentID, err := reg.RegisterAgent(context.Background(), identity)
			require.NoError(t, err)
			server.pressureAggregator = pressure.NewAggregator(reg, nil, server.logger)
			server.pressureAggregator.ReplaceAgentProfiles(agentID, &registry.AgentInfo{AgentIdentity: identity}, []*fodcv1.PressureProfileRecord{
				{ProfileId: "p1", Profiles: []*fodcv1.PressureProfileInfo{{Type: "heap"}}},
			})
			server.profileFetcher = fetchFunc(func(onChunk func([]byte) error) error {
				if tc.sent != "" {
					if chunkErr := onChunk([]byte(tc.sent)); chunkErr != nil {
						return chunkErr
					}
				}
				return tc.err
			})
			mux := http.NewServeMux()
			mux.HandleFunc("/pressure-profiles/{pod_name}/{profile_id}/{type}", server.handlePressureProfileDownload)
			srv := httptest.NewServer(mux)
			defer srv.Close()

			resp, err := http.Get(srv.URL + "/pressure-profiles/data-0/p1/heap")
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()
			require.Equal(t, tc.status, resp.StatusCode)
			body, err := io.ReadAll(resp.Body)
			require.ErrorIs(t, err, tc.readErr)
			if tc.status == http.StatusOK {
				require.Equal(t, tc.sent, string(body))
			}
		})
	}
}
