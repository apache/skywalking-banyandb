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

package query

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/banyand/queue/pub"
	"github.com/apache/skywalking-banyandb/banyand/queue/sub"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

// startSpanScanNode serves the span topic with the processor over the real gRPC Scan server and returns a publisher
// connected to it.
func startSpanScanNode(t *testing.T, proc *traceSpanQueryProcessor) queue.Client {
	t.Helper()
	const name = "span-scan-node"
	ports, err := test.AllocateFreePorts(2)
	require.NoError(t, err)
	server := sub.NewServerWithPorts(observability.BypassRegistry, name, uint32(ports[0]), uint32(ports[1]))
	require.NoError(t, server.SubscribeStream(data.TopicTraceSpanQuery, proc))
	group := run.NewGroup(name)
	closer, stop := run.NewTester(name + "-closer")
	group.Register(closer, server)
	cmd := &cobra.Command{
		Use:                name,
		FParseErrWhitelist: cobra.FParseErrWhitelist{UnknownFlags: true},
		Run: func(_ *cobra.Command, _ []string) {
			if runErr := group.Run(context.Background()); runErr != nil {
				t.Logf("server group failed: %v", runErr)
			}
		},
	}
	cmd.Flags().AddFlagSet(group.RegisterFlags().FlagSet)
	cmd.SetArgs([]string{})
	run.GoOrDie(context.Background(), name, nil, func(context.Context) { _ = cmd.Execute() })
	var stopped atomic.Bool
	stopOnce := func() {
		if stopped.CompareAndSwap(false, true) {
			stop()
		}
	}
	t.Cleanup(stopOnce)
	addr := fmt.Sprintf("localhost:%d", ports[0])
	require.Eventually(t, func() bool {
		return helpers.HealthCheck(addr, 10*time.Second, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))() == nil
	}, flags.EventuallyTimeout, 100*time.Millisecond)
	client := pub.NewWithoutMetadata(nil)
	t.Cleanup(client.GracefulStop)
	client.OnAddOrUpdate(schema.Metadata{
		TypeMeta: schema.TypeMeta{Name: name + "-node", Kind: schema.KindNode},
		Spec: &databasev1.Node{
			Metadata:    &commonv1.Metadata{Name: name + "-node"},
			Roles:       []databasev1.Role{databasev1.Role_ROLE_DATA},
			GrpcAddress: addr,
		},
	})
	return client
}

// TestTraceSpanQueryEmitsFirstBatchOverTheScanServerBeforeLaterBlocksRead stores one trace in three real blocks, holds the
// storage read of the third block, and receives READY and the first batch through the real gRPC Scan server and publisher.
func TestTraceSpanQueryEmitsFirstBatchOverTheScanServerBeforeLaterBlocksRead(t *testing.T) {
	fixture := openSpanFixture(t, "g1")
	writeSpanBlocks(t, fixture, threeSpanBlocks)

	reached := make(chan struct{})
	barrier := make(chan struct{})
	var once sync.Once
	restore := trace.SetSpanBlockReadHookForTest(func(decodedBlocks int) {
		if decodedBlocks != 2 {
			return
		}
		once.Do(func() { close(reached) })
		<-barrier
	})
	defer restore()
	releaseBarrier := sync.OnceFunc(func() { close(barrier) })
	defer releaseBarrier()

	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}), map[string]trace.Trace{"g1": fixture.Trace()})
	client := startSpanScanNode(t, proc)
	ctx, cancel := context.WithTimeout(context.Background(), spanTestTimeout)
	defer cancel()
	streams, err := client.Scatter(ctx, data.TopicTraceSpanQuery, bus.NewMessage(1, spanQueryRequest([]string{"g1"}, "trace-A", "code", "svc")),
		queue.ScatterOptions{Prefetch: 4})
	require.NoError(t, err)
	require.Len(t, streams, 1)
	t.Cleanup(streams[0].Close)
	stream := streams[0]

	select {
	case <-reached:
	case <-ctx.Done():
		t.Fatal("the third block was never read")
	}
	records := &spanRecords{}
	msg, err := stream.Next(ctx)
	require.NoError(t, err)
	ready := records.accept(t, msg)
	require.Equal(t, data.TraceSpanRecordReady, ready.Kind)
	require.Equal(t, "trace-A", ready.Ready.TraceID)

	msg, err = stream.Next(ctx)
	require.NoError(t, err)
	first := records.accept(t, msg)
	require.Equal(t, data.TraceSpanRecordBatch, first.Kind)
	require.Equal(t, []string{"a-1"}, first.Batch.SpanIDs)
	require.Equal(t, [][]byte{[]byte("payload-a1")}, first.Batch.Spans)
	require.Equal(t, int64(101), first.Batch.Columns[0][0].GetInt().GetValue())
	require.Equal(t, "svc-1", first.Batch.Columns[1][0].GetStr().GetValue())
	select {
	case <-barrier:
		t.Fatal("the barrier was released before the first batch arrived")
	default:
	}

	releaseBarrier()
	for {
		msg, err = stream.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		records.accept(t, msg)
	}
	require.NoError(t, records.checker.Complete())
	require.Equal(t, []string{"a-1", "a-2", "a-3"}, records.spans)
	require.Equal(t, []string{"payload-a1", "payload-a2", "payload-a3"}, records.bodies)
	require.Equal(t, []int64{101, 202, 303}, records.codes)
}
