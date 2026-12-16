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
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
)

// A multi-group bucketed query whose groups have different layouts (groupB lacks the region tag) must not need
// more memory when it streams buckets than the reduction after the scan needed for the same input.
func TestMultiGroupBucketStreamReshapeFitsTheBudgetOfTheAfterScanReduce(t *testing.T) {
	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	t.Cleanup(func() { data.SetMeasureWireModeRaw(previous) })

	const buckets = 60
	cfg := vmeasure.VectorizedConfig{BatchSize: 1024, QueryMemoryMiB: 16}

	run := func(indexModeA bool) error {
		withRegion := testMeasureSchemaForGroup("groupA")
		withRegion.IndexMode = indexModeA
		withoutRegion := testMeasureSchemaForGroup("groupB")
		withoutRegion.TagFamilies[0].Tags = withoutRegion.TagFamilies[0].Tags[:1]
		req := multiGroupBucketedRequest([]*databasev1.Measure{withRegion, withoutRegion}, tagSvc, "region")
		rowsA := make([]map[string]any, 0, buckets)
		rowsB := make([]map[string]any, 0, buckets)
		for b := range buckets {
			bucket := int64(b+1) * 1000
			rowsA = append(rowsA, map[string]any{"shard": int64(0), "bucket": bucket, tagSvc: "a-svc", "region": "west", fieldValue: int64(1)})
			rowsB = append(rowsB, map[string]any{"shard": int64(0), "bucket": bucket, tagSvc: "b-svc", fieldValue: int64(1)})
		}
		planSchemaA := proto.Clone(withRegion).(*databasev1.Measure)
		planSchemaA.IndexMode = false
		cluster := groupedCluster(map[string][]*chunkStream{
			"groupA": {nodeStreamOf("a0", plannedPartialChunk(t, req, planSchemaA, rowsA...))},
			"groupB": {nodeStreamOf("b0", plannedPartialChunk(t, req, withoutRegion, rowsB...))},
		})
		plan, err := AnalyzeDistributed(req, []*databasev1.Measure{withRegion, withoutRegion}, nil, cfg)
		require.NoError(t, err)
		ctx := executor.WithDistributedExecutionContext(t.Context(), cluster)
		result, err := plan.ExecuteBatches(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = result.Close() }()
		rows := 0
		for {
			batch, pullErr := result.NextBatch(ctx)
			if pullErr != nil {
				return pullErr
			}
			if batch == nil {
				break
			}
			rows += batch.ActiveLen()
			batch.ReleaseOwners()
		}
		require.Equal(t, 2*buckets, rows)
		return nil
	}

	// Control: an index-mode group keeps the query on the single reducer after the scan, as every multi-group query was before.
	require.NoError(t, run(true), "the reduction after the scan fits the budget")
	// The streamed reduction must fit the same budget: it is supposed to hold less, not one reshape chunk per open bucket.
	if err := run(false); err != nil {
		t.Fatalf("streamed multi-group bucket reduction failed where the reduction after the scan succeeded: %v", err)
	}
}
