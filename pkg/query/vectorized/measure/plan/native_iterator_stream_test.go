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

package plan

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
)

// The liaison streams a measure query's rows through NativeIteratorFrom, so its first row has to come out while the
// nodes are still sending, not after the whole result was read.
func TestNativeIteratorGivesTheFirstBucketBeforeTheScansEnd(t *testing.T) {
	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	t.Cleanup(func() { data.SetMeasureWireModeRaw(previous) })
	node := func(name string, shard int64) *chunkStream {
		var chunks [][]byte
		for bucket := int64(1); bucket <= 4; bucket++ {
			chunks = append(chunks, bucketPartialChunk(t, bucketPartial{svc: "x", shard: shard, bucket: bucket * 1000, sum: bucket}))
		}
		return nodeStreamOf(name, chunks...)
	}
	cluster := &scriptedCluster{streams: []*chunkStream{node("n0", 0), node("n1", 1)}}
	ctx := executor.WithDistributedExecutionContext(t.Context(), cluster)
	result, err := bucketedPlan(t, false).ExecuteBatches(ctx)
	require.NoError(t, err)
	iter, err := result.NativeIteratorFrom(ctx, result)
	require.NoError(t, err)

	require.True(t, iter.Next())
	require.Equal(t, int64(2), iter.Current()[0].GetDataPoint().GetFields()[0].GetValue().GetInt().GetValue(),
		"bucket 1000 sums 1 from each node")
	for _, stream := range cluster.streams {
		require.Less(t, stream.servedChunks(), 4, "the first row came out with %s still sending", stream.node)
	}
	rows := 1
	for iter.Next() {
		rows++
	}
	require.Equal(t, 4, rows)
	require.NoError(t, iter.Close())
	require.NoError(t, result.Close())
	for _, stream := range cluster.streams {
		require.True(t, stream.closed)
	}
}
