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

package test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

type batchHealthListener struct {
	health     atomic.Pointer[common.Error]
	revCalls   atomic.Int64
	rowsStored atomic.Int64
}

func (l *batchHealthListener) CheckHealth() *common.Error {
	return l.health.Load()
}

func (l *batchHealthListener) Rev(_ context.Context, msg bus.Message) bus.Message {
	l.revCalls.Add(1)
	if batch, ok := msg.Data().([]any); ok {
		l.rowsStored.Add(int64(len(batch)))
	}
	return bus.NewMessage(msg.ID(), nil)
}

func startBatchNode(t *testing.T, name string, listener bus.MessageListener) (queue.Client, string) {
	t.Helper()
	client, nodeName, _ := startQueueNode(t, name, func(server queue.Server) error {
		return server.Subscribe(data.TopicStreamWrite, listener)
	})
	return client, nodeName
}

func publishStreamBatch(t *testing.T, client queue.Client, nodeName string, rows int, beforeClose func()) (map[string]*common.Error, error) {
	t.Helper()
	bp := client.NewBatchPublisher(10 * time.Second)
	ctx := context.Background()
	for i := range rows {
		_, err := bp.Publish(ctx, data.TopicStreamWrite, bus.NewBatchMessageWithNode(bus.MessageID(i), nodeName, &streamv1.InternalWriteRequest{}))
		require.NoError(t, err)
	}
	if beforeClose != nil {
		beforeClose()
	}
	return bp.Close()
}

func TestBatchPublisherCloseReportsCheckHealthErrorOnEOF(t *testing.T) {
	listener := &batchHealthListener{}
	client, nodeName := startBatchNode(t, "batch-health", listener)

	// Control: healthy throughout Publish and Close.
	failedNodes, closeErr := publishStreamBatch(t, client, nodeName, 5, nil)
	require.NoError(t, closeErr)
	require.Empty(t, failedNodes)
	require.Equal(t, int64(1), listener.revCalls.Load())
	require.Equal(t, int64(5), listener.rowsStored.Load())

	// Unhealthy at EOF: Publish passes initial health check, then CheckHealth fails before Close.
	cases := []struct {
		name   string
		msg    string
		status modelv1.Status
	}{
		{
			name:   "server busy",
			status: modelv1.Status_STATUS_SERVER_BUSY,
			msg:    "memory pressure is high, the batch is not written",
		},
		{
			name:   "disk full",
			status: modelv1.Status_STATUS_DISK_FULL,
			msg:    "disk is full, the batch is not written",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			listener.health.Store(nil)
			listener.revCalls.Store(0)
			listener.rowsStored.Store(0)

			expectedErr := common.NewErrorWithStatus(tc.status, tc.msg)
			failed, err := publishStreamBatch(t, client, nodeName, 5, func() {
				listener.health.Store(expectedErr)
			})
			require.NoError(t, err)
			require.Contains(t, failed, nodeName)
			require.Equal(t, tc.status, failed[nodeName].Status())
			require.Contains(t, failed[nodeName].Error(), tc.msg)
			require.Zero(t, listener.revCalls.Load())
			require.Zero(t, listener.rowsStored.Load())
		})
	}
}
