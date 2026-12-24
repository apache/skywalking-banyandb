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

package metrics

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/registry"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

// silentSender never gets an answer from one agent.
type silentSender struct {
	*replyingSender
	silentID string
}

func (s *silentSender) RequestMetrics(agentID string, startTime, endTime *time.Time) error {
	if agentID == s.silentID {
		return nil
	}
	return s.replyingSender.RequestMetrics(agentID, startTime, endTime)
}

func TestGetMetricsWindow_SilentAgentDoesNotHoldUpOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The proxy's default --http-write-timeout: a later reply never reaches the client.
		const writeTimeout = 10 * time.Second
		initTestLogger(t)
		log := logger.GetLogger("test", "metrics")
		testRegistry := registry.NewAgentRegistry(log, time.Hour, 2*time.Hour, 10)
		defer testRegistry.Stop()
		aggregator := NewAggregator(testRegistry, nil, log)
		silentID := createTestAgent(t, testRegistry, "silent", "datanode-hot", nil)
		createTestAgent(t, testRegistry, "healthy", "datanode-hot", nil)
		aggregator.SetGRPCService(&silentSender{
			replyingSender: &replyingSender{aggregator: aggregator, reg: testRegistry},
			silentID:       silentID,
		})
		end := time.Now()
		begin := end.Add(-time.Hour)

		asked := time.Now()
		got, err := aggregator.GetMetricsWindow(context.Background(), begin, end, &Filter{})
		require.NoError(t, err)
		require.Len(t, got, 1, "the healthy agent's samples are kept")
		require.Less(t, time.Since(asked), writeTimeout)

		// A client that gives up leaves its round running; a request that doesn't ask the silent agent waits for that one round only.
		gone, cancel := context.WithCancel(context.Background())
		cancel()
		//panicdiag:allow-rawgo test-only request driver; a panic here must fail the test loudly rather than be recovered and hidden
		go func() { _, _ = aggregator.GetMetricsWindow(gone, begin, end, &Filter{PodName: "silent"}) }()
		synctest.Wait()
		asked = time.Now()
		got, err = aggregator.GetLatestMetrics(context.Background(), &Filter{PodName: "healthy"})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Less(t, time.Since(asked), writeTimeout)
	})
}
