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

package pub

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// Receiving ahead alone must never fail a query. A chunk that is larger than the ones before it fits the allowance once
// the consumer has taken those, so a slow consumer must still get all of them.
func TestScatterQueuedChunksDoNotFailALargerOne(t *testing.T) {
	const allowance = 100
	grownID := strings.Repeat("c", 41)
	grown := chunk(t, 3, grownID, false)
	// Its body and decoded form take 90 bytes: they fit the allowance alone, but not beside the two queued chunks.
	require.Len(t, grown.Body, 45)
	queued := make(chan struct{})
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		for i, id := range []string{"a", "b"} {
			if err := stream.Send(chunk(t, uint32(i+1), id, false)); err != nil {
				return err
			}
		}
		select {
		case <-queued:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
		if err := stream.Send(grown); err != nil {
			return err
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	})
	lease := &scanLease{limit: allowance}
	ns := scatterOne(query.WithBudgetLease(context.Background(), lease), t, newScatterPub(t, map[string]string{"n1": addr}),
		queue.ScatterOptions{ChargeChunks: true, Prefetch: 2}).(*nodeStream)
	require.Eventually(t, func() bool { return len(ns.ch) == 2 }, 10*time.Second, time.Millisecond)

	// The larger chunk arrives while the consumer is still busy.
	close(queued)
	select {
	case <-ns.done:
	case <-time.After(time.Second):
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, want := range []string{"a", "b", grownID} {
		m, err := ns.Next(ctx)
		require.NoError(t, err, "chunk %s fits the allowance once the chunks before it are taken", want)
		require.Equal(t, want, traceIDOf(t, m))
		m.Charge().Release()
	}
	ns.Close()
	require.Zero(t, lease.Used())
}
