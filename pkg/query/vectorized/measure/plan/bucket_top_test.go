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
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
)

const (
	noTop       = int32(-1)
	aggCount    = fieldValue + "__agg_count"
	plentyBytes = int64(1) << 40
)

type partialRow = map[string]any

// topQuery is a bucketed aggregation by svc over groups with a Top of n rows. afterScan makes the last group index-mode,
// which reduces everything after the scans and then applies the Top.
type topQuery struct {
	groups    []string
	tags      []string
	n         int32
	limit     uint32 // with offset, reads the result as a response does
	offset    uint32
	batchSize int
	fn        modelv1.AggregationFunction
	asc       bool
	float     bool
	afterScan bool
}

func (q topQuery) schemas() []*databasev1.Measure {
	schemas := make([]*databasev1.Measure, 0, len(q.groups))
	for _, group := range q.groups {
		schema := testMeasureSchemaForGroup(group)
		if q.float {
			schema.Fields[0].FieldType = databasev1.FieldType_FIELD_TYPE_FLOAT
		}
		schemas = append(schemas, schema)
	}
	return schemas
}

func (q topQuery) request() *measurev1.QueryRequest {
	req := multiGroupBucketedRequest(q.schemas(), q.tags...)
	req.Agg.Function = q.fn
	req.Limit = 1 << 30
	if q.limit > 0 {
		req.Limit, req.Offset = q.limit, q.offset
	}
	if q.n != noTop {
		sort := modelv1.Sort_SORT_DESC
		if q.asc {
			sort = modelv1.Sort_SORT_ASC
		}
		req.Top = &measurev1.QueryRequest_Top{Number: q.n, FieldName: fieldValue, FieldValueSort: sort}
	}
	return req
}

func (q topQuery) plan(t *testing.T) *DistributedPlan {
	t.Helper()
	schemas := q.schemas()
	schemas[len(schemas)-1].IndexMode = q.afterScan
	plan, err := AnalyzeDistributed(q.request(), schemas, nil, vmeasure.VectorizedConfig{BatchSize: q.batchSize, QueryMemoryMiB: 64})
	require.NoError(t, err)
	require.Equal(t, !q.afterScan, plan.streamsBuckets(q.request()))
	return plan
}

// lazyStream makes its chunks as they are read, so a long scan takes no memory of its own.
type lazyStream struct {
	err    error
	chunk  func(i int) []byte
	name   string
	chunks int
	next   int
	closed bool
}

func (s *lazyStream) Node() string { return s.name }

func (*lazyStream) Stage() int { return 0 }
func (s *lazyStream) Close()   { s.closed = true }

func (s *lazyStream) Next(ctx context.Context) (bus.Message, error) {
	if err := ctx.Err(); err != nil {
		return bus.Message{}, err
	}
	if s.next < s.chunks {
		s.next++
		return bus.NewMessage(1, s.chunk(s.next-1)), nil
	}
	if s.err != nil {
		return bus.Message{}, s.err
	}
	return bus.Message{}, io.EOF
}

type lazyCluster struct {
	nodes map[string][]*lazyStream
	scriptedCluster
}

func (c *lazyCluster) Scatter(_ context.Context, _ bus.Topic, message bus.Message, _ bus.ScatterOptions) ([]bus.NodeStream, error) {
	var streams []bus.NodeStream
	for _, stream := range c.nodes[message.Data().(*measurev1.InternalQueryRequest).GetRequest().GetGroups()[0]] {
		streams = append(streams, stream)
	}
	return streams, nil
}

// cluster serves chunks[group][node], each chunk a list of partials.
func (q topQuery) cluster(t *testing.T, chunks [][][][]partialRow) *lazyCluster {
	t.Helper()
	cluster := &lazyCluster{nodes: map[string][]*lazyStream{}}
	req := q.request()
	for g, schema := range q.schemas() {
		for n, node := range chunks[g] {
			cluster.nodes[q.groups[g]] = append(cluster.nodes[q.groups[g]], &lazyStream{
				name: fmt.Sprintf("%s-%d", q.groups[g], n), chunks: len(node),
				chunk: func(i int) []byte { return plannedPartialChunk(t, req, schema, node[i]...) },
			})
		}
	}
	return cluster
}

// run returns the rows of the query as text and its memory tracker, and checks that everything is closed and returned.
func (q topQuery) run(ctx context.Context, t *testing.T, cluster *lazyCluster, limit int64) ([]string, *vectorized.MemoryTracker, error) {
	t.Helper()
	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	defer data.SetMeasureWireModeRaw(previous)
	ctx = vectorized.WithQueryMemoryTracker(executor.WithDistributedExecutionContext(ctx, cluster), limit)
	tracker := vectorized.QueryMemoryTracker(ctx, 0)
	pins := vectorized.OutstandingOwnerPins()
	collect := collectTop
	if q.limit > 0 {
		collect = collectPage
	}
	rows, err := collect(ctx, q.plan(t))
	require.Zero(t, tracker.Used(), "the query must return its memory")
	require.Equal(t, pins, vectorized.OutstandingOwnerPins())
	for _, nodes := range cluster.nodes {
		for _, stream := range nodes {
			require.True(t, stream.closed, "node stream %s must be closed", stream.name)
		}
	}
	return rows, tracker, err
}

func collectTop(ctx context.Context, plan *DistributedPlan) (rows []string, err error) {
	result, err := plan.ExecuteBatches(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, result.Close()) }()
	for {
		batch, pullErr := result.NextBatch(ctx)
		if pullErr != nil || batch == nil {
			return rows, pullErr
		}
		for row := range batch.ActiveLen() {
			cells := make([]string, 0, len(batch.Columns))
			for _, col := range batch.Columns {
				cells = append(cells, cellText(col, row))
			}
			rows = append(rows, strings.Join(cells, " "))
		}
		batch.ReleaseOwners()
	}
}

func collectPage(ctx context.Context, plan *DistributedPlan) (rows []string, err error) {
	iterator, err := plan.Execute(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, iterator.Close()) }()
	for iterator.Next() {
		for _, point := range iterator.Current() {
			rows = append(rows, point.String())
		}
	}
	return rows, nil
}

func cellText(col vectorized.Column, row int) string {
	if col.IsNull(row) {
		return "null"
	}
	switch c := col.(type) {
	case *vectorized.TypedColumn[int64]:
		return fmt.Sprint(c.Data()[row])
	case *vectorized.TypedColumn[float64]:
		return fmt.Sprint(c.Data()[row])
	case *vectorized.TypedColumn[string]:
		return fmt.Sprintf("%.16s", c.Data()[row])
	case *vectorized.TypedColumn[*modelv1.TagValue]:
		return c.Data()[row].GetStr().GetValue()
	}
	return fmt.Sprintf("%T", col)
}

// randomPartials is up to 3 nodes per group with 6 buckets of up to 5 services on 2 shards, cut into chunks anywhere.
func randomPartials(rng *rand.Rand, groups int, row func(group, bucket, svc, shard int) partialRow) [][][][]partialRow {
	out := make([][][][]partialRow, groups)
	for g := range out {
		for range 1 + rng.Intn(3) {
			chunks := [][]partialRow{nil}
			for bucket := 1; bucket <= 6; bucket++ {
				for _, svc := range rng.Perm(5)[:rng.Intn(6)] {
					for shard := range 2 {
						if rng.Intn(3) == 0 {
							continue
						}
						partial := row(g, bucket, svc, shard)
						partial["bucket"], partial["shard"] = int64(bucket)*1000, int64(shard)
						partial[tagSvc] = fmt.Sprintf("s%d", svc)
						if svc == 4 {
							partial[tagSvc] = nil
						}
						last := &chunks[len(chunks)-1]
						*last = append(*last, partial)
						if rng.Intn(4) == 0 {
							chunks = append(chunks, nil)
						}
					}
				}
			}
			out[g] = append(out[g], slices.DeleteFunc(chunks, func(chunk []partialRow) bool { return len(chunk) == 0 }))
		}
	}
	return out
}

func TestBucketTopReturnsTheRowsOfTheTopAfterTheScan(t *testing.T) {
	functions := []modelv1.AggregationFunction{
		modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, modelv1.AggregationFunction_AGGREGATION_FUNCTION_MIN,
		modelv1.AggregationFunction_AGGREGATION_FUNCTION_MAX, modelv1.AggregationFunction_AGGREGATION_FUNCTION_MEAN,
		modelv1.AggregationFunction_AGGREGATION_FUNCTION_COUNT,
	}
	for seed := range int64(600) {
		rng := rand.New(rand.NewSource(seed)) // #nosec G404 -- repeatable test data
		q := topQuery{
			groups: []string{"groupA", "groupB"}[:1+seed%2], tags: []string{tagSvc}, n: int32(1 + rng.Intn(12)), asc: rng.Intn(2) == 0,
			batchSize: []int{1, 4, 1024}[rng.Intn(3)], fn: functions[rng.Intn(len(functions))],
		}
		// Replicas agree: the value belongs to the key and the shard. Few different values make many ties.
		values := map[string]any{}
		chunks := randomPartials(rng, len(q.groups), func(group, bucket, svc, shard int) partialRow {
			key := fmt.Sprint(group, bucket, svc, shard)
			if _, ok := values[key]; !ok {
				values[key] = any(int64(rng.Intn(3)))
				if rng.Intn(5) == 0 {
					values[key] = nil
				}
			}
			return partialRow{fieldValue: values[key], aggCount: int64(1)}
		})
		got, _, err := q.run(t.Context(), t, q.cluster(t, chunks), plentyBytes)
		require.NoError(t, err)
		q.afterScan = true
		want, _, err := q.run(t.Context(), t, q.cluster(t, chunks), plentyBytes)
		require.NoError(t, err)
		require.Equal(t, want, got, "seed %d: %+v", seed, q)
	}
}

func TestBucketTopPagesLikeTheTopAfterTheScan(t *testing.T) {
	for seed := range int64(100) {
		rng := rand.New(rand.NewSource(seed)) // #nosec G404 -- repeatable test data
		q := bucketTop(int32(1 + rng.Intn(8)))
		q.batchSize, q.limit, q.offset = []int{1, 4, 1024}[rng.Intn(3)], uint32(1+rng.Intn(5)), uint32(rng.Intn(5))
		chunks := randomPartials(rng, len(q.groups), func(_, bucket, svc, shard int) partialRow {
			return partialRow{fieldValue: int64((bucket + svc + shard) % 4)}
		})
		got, _, err := q.run(t.Context(), t, q.cluster(t, chunks), plentyBytes)
		require.NoError(t, err)
		require.LessOrEqual(t, len(got), int(q.limit))
		q.afterScan = true
		want, _, err := q.run(t.Context(), t, q.cluster(t, chunks), plentyBytes)
		require.NoError(t, err)
		require.Equal(t, want, got, "seed %d: %+v", seed, q)
	}
}

func TestBucketTopTagsTheReduceSpan(t *testing.T) {
	q := bucketTop(3)
	for name, chunks := range map[string][][][][]partialRow{"rows": manyPartials(2, 1, 8, 1), "no rows": {{nil}, {nil}}} {
		tracer, ctx := query.NewTracer(t.Context(), "top")
		root, ctx := tracer.StartSpan(ctx, "distributed")
		_, _, err := q.run(ctx, t, q.cluster(t, chunks), plentyBytes)
		require.NoError(t, err)
		root.Stop()
		span := traceSpanNamed(tracer.ToProto().GetSpans(), "reduce-raw-frames")
		require.Equal(t, "3", traceTagOf(span, "top_n"), name)
		require.Equal(t, "false", traceTagOf(span, "top_asc"), name)
	}
}

// Replicas disagree here, float totals depend on the order of adding, and region is not a key: whichever partial counts,
// the winners must be the best rows of the same query without a Top.
func TestBucketTopRanksTheRowsOfTheQueryWithoutTop(t *testing.T) {
	value := func(row string) (v float64) {
		_, err := fmt.Sscan(row[strings.LastIndex(row, " ")+1:], &v)
		require.NoError(t, err)
		return v
	}
	for seed := range int64(300) {
		rng := rand.New(rand.NewSource(seed)) // #nosec G404 -- repeatable test data
		q := topQuery{
			groups: []string{"groupA", "groupB"}, tags: []string{tagSvc, tagRegion}, n: noTop, asc: seed%2 == 0,
			batchSize: 4, fn: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, float: true,
		}
		chunks := randomPartials(rng, len(q.groups), func(int, int, int, int) partialRow {
			return partialRow{fieldValue: rng.Float64() * []float64{1e-9, 1, 1e9}[rng.Intn(3)], tagRegion: fmt.Sprintf("r%d", rng.Intn(3))}
		})
		all, _, err := q.run(t.Context(), t, q.cluster(t, chunks), plentyBytes)
		require.NoError(t, err)
		slices.SortStableFunc(all, func(a, b string) int {
			if (value(a) < value(b)) == q.asc {
				return -1
			}
			return 1
		})
		q.n = 5
		got, _, err := q.run(t.Context(), t, q.cluster(t, chunks), plentyBytes)
		require.NoError(t, err)
		require.Equal(t, all[:min(5, len(all))], got, "seed %d", seed)
	}
}

func bucketTop(n int32) topQuery {
	return topQuery{
		groups: []string{"groupA", "groupB"}, tags: []string{tagSvc}, n: n, batchSize: 1024,
		fn: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM,
	}
}

func TestBucketTopSizes(t *testing.T) {
	partial := func(bucket int64, svc string, value int64) partialRow {
		return partialRow{"bucket": bucket, "shard": int64(0), tagSvc: svc, fieldValue: value}
	}
	chunks := [][][][]partialRow{
		{{{partial(1000, "x", 1)}, {partial(2000, "y", 5), partial(2000, "x", 3)}}},
		{{{partial(1000, "x", 1)}}},
	}
	for n, want := range map[int32][]string{
		0:   {"1000 x 2", "2000 y 5", "2000 x 3"},
		1:   {"2000 y 5"},
		100: {"2000 y 5", "2000 x 3", "1000 x 2"},
	} {
		got, _, err := bucketTop(n).run(t.Context(), t, bucketTop(n).cluster(t, chunks), plentyBytes)
		require.NoError(t, err)
		require.Equal(t, want, got, "Top %d", n)
	}
	got, _, err := bucketTop(3).run(t.Context(), t, bucketTop(3).cluster(t, [][][][]partialRow{{nil}, {nil}}), plentyBytes)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestBucketTopRejectsAFieldThatIsNotTheAggregate(t *testing.T) {
	q := bucketTop(3)
	cluster := q.cluster(t, manyPartials(2, 1, 8, 1))
	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	defer data.SetMeasureWireModeRaw(previous)
	plan := q.plan(t)
	plan.queryTemplate.Top.FieldName = "other"
	_, err := collectTop(executor.WithDistributedExecutionContext(t.Context(), cluster), plan)
	require.ErrorContains(t, err, `field "other" not present in reduced schema`)
}

// manyPartials is one node per group with one chunk per bucket, keys services of the given key size on each shard.
func manyPartials(buckets, keys, width, shards int) [][][][]partialRow {
	out := make([][][][]partialRow, 2)
	for g := range out {
		node := make([][]partialRow, buckets)
		for b := range node {
			for k := range keys {
				svc := fmt.Sprintf("s%07d", k) + strings.Repeat("x", width-8)
				for shard := range shards {
					node[b] = append(node[b], partialRow{
						"bucket": int64(b+1) * 1000, "shard": int64(shard), tagSvc: svc, fieldValue: int64((b*keys+k)*7919%1000003 + g),
					})
				}
			}
		}
		out[g] = [][][]partialRow{node}
	}
	return out
}

func TestBucketTopMemoryStaysFlatAsBucketsGrow(t *testing.T) {
	for _, tc := range []struct{ width, shards int }{{8, 1}, {1024, 1}, {1024, 8}} {
		t.Run(fmt.Sprintf("%d byte keys on %d shards", tc.width, tc.shards), func(t *testing.T) {
			peak := func(buckets int, afterScan bool) int64 {
				q := bucketTop(10)
				q.afterScan = afterScan
				rows, tracker, err := q.run(t.Context(), t, q.cluster(t, manyPartials(buckets, 8, tc.width, tc.shards)), plentyBytes)
				require.NoError(t, err)
				require.Len(t, rows, 10)
				return tracker.Peak()
			}
			few, many, afterScan := peak(50, false), peak(1600, false), peak(1600, true)
			t.Logf("peak: 50 buckets %d B, 1600 buckets %d B, Top after the scan 1600 buckets %d B", few, many, afterScan)
			require.LessOrEqual(t, many, few+few/20)
			require.Less(t, many, afterScan)
		})
	}
}

func TestBucketTopChargesTheRealSizeOfLongKeys(t *testing.T) {
	const limit = 8 << 20
	chunks := manyPartials(400, 32, 1024, 1)
	_, _, err := bucketTop(10).run(t.Context(), t, bucketTop(10).cluster(t, chunks), limit)
	require.NoError(t, err)
	_, _, err = bucketTop(10000).run(t.Context(), t, bucketTop(10000).cluster(t, chunks), limit)
	require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded, "10,000 rows of 1 KB do not fit in 8 MiB")
}

// Every limit below the peak must refuse the query. run checks that each refusal gives back all its memory.
func TestBucketTopReturnsItsMemoryWhereverTheBudgetEnds(t *testing.T) {
	q := bucketTop(3)
	q.batchSize = 2
	chunks := manyPartials(4, 3, 64, 2)
	want, tracker, err := q.run(t.Context(), t, q.cluster(t, chunks), plentyBytes)
	require.NoError(t, err)
	got, _, err := q.run(t.Context(), t, q.cluster(t, chunks), tracker.Peak())
	require.NoError(t, err)
	require.Equal(t, want, got)
	for limit := int64(1); limit < tracker.Peak(); limit += 64 {
		_, _, err = q.run(t.Context(), t, q.cluster(t, chunks), limit)
		require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded, "limit %d of %d", limit, tracker.Peak())
	}
}

func TestBucketTopReturnsItsMemoryAfterAFailureACancelAndAnEarlyClose(t *testing.T) {
	q := bucketTop(3)
	chunks := manyPartials(20, 3, 64, 1)
	broken := errors.New("node went away")
	failing := q.cluster(t, chunks)
	failing.nodes["groupB"][0].err = broken
	rows, _, err := q.run(t.Context(), t, failing, plentyBytes)
	require.ErrorIs(t, err, broken)
	require.Empty(t, rows, "a failed query must not return a partial Top")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	canceled := q.cluster(t, chunks)
	stream := canceled.nodes["groupA"][0]
	chunk := stream.chunk
	stream.chunk = func(i int) []byte {
		if i == 10 {
			cancel()
		}
		return chunk(i)
	}
	rows, _, err = q.run(ctx, t, canceled, plentyBytes)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, rows)

	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	defer data.SetMeasureWireModeRaw(previous)
	q.batchSize = 1
	for pulls := range 4 {
		closeCtx := vectorized.WithQueryMemoryTracker(executor.WithDistributedExecutionContext(t.Context(), q.cluster(t, chunks)), plentyBytes)
		result, execErr := q.plan(t).ExecuteBatches(closeCtx)
		require.NoError(t, execErr)
		for range pulls {
			batch, pullErr := result.NextBatch(closeCtx)
			require.NoError(t, pullErr)
			require.NotNil(t, batch)
		}
		tracker := vectorized.QueryMemoryTracker(closeCtx, 0)
		held := tracker.Used()
		require.NotZero(t, held)
		if pulls == 3 {
			batch, pullErr := result.NextBatch(closeCtx)
			require.NoError(t, pullErr)
			require.Nil(t, batch)
			require.Less(t, tracker.Used(), held, "the Top is returned at the end, before the close")
		}
		require.NoError(t, result.Close())
		require.Zero(t, tracker.Used(), "closed after %d batches", pulls)
	}
}
