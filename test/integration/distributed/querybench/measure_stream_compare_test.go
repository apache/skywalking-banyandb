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

package querybench

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	testmeasure "github.com/apache/skywalking-banyandb/pkg/test/measure"
)

const (
	// measureCompareBucket is the time bucket of the bucketed cases. The data has a point per second and entity.
	measureCompareBucket = 10 * time.Second
	// The slow data node is stopped for measureSlowStop of every measureSlowStop+measureSlowRun while a call runs.
	measureSlowStop = 30 * time.Millisecond
	measureSlowRun  = 10 * time.Millisecond
)

// TestMeasureStreamCompare compares unary and streamed measure queries on the same data.
func TestMeasureStreamCompare(t *testing.T) {
	runStreamCompareReport(t, engineMeasure, "10000,100000,1000000", runMeasureStreamCompare)
}

// measureChecksum is a checksum of data points that does not depend on their order, and their number.
type measureChecksum struct {
	sum  uint64
	rows int
}

func (c *measureChecksum) add(key string) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	c.sum += h.Sum64()
	c.rows++
}

// rowKey is a data point as text: its time, its tags and its fields in the order of the response.
func rowKey(point *measurev1.DataPoint) string {
	var b strings.Builder
	b.WriteString(strconv.FormatInt(point.GetTimestamp().AsTime().UnixNano(), 10))
	for _, family := range point.GetTagFamilies() {
		for _, tag := range family.GetTags() {
			fmt.Fprintf(&b, "|%s=%s", tag.GetKey(), tag.GetValue().GetStr().GetValue())
		}
	}
	for _, field := range point.GetFields() {
		fmt.Fprintf(&b, "|%s=%d", field.GetName(), field.GetValue().GetInt().GetValue())
	}
	return b.String()
}

// measureCompareCase is one measure query and what the data generator knows of its result.
type measureCompareCase struct {
	query *measurev1.QueryRequest
	// slow is the data node that is slowed down while the case runs, or nil.
	slow *serverProcess
	name string
	want measureChecksum
	// rowsOnly is set when the case knows how many rows it returns but not which ones.
	rowsOnly bool
	cold     bool
}

func (tc *measureCompareCase) run(client measurev1.MeasureServiceClient, mode string) compareRun {
	return compareRun{
		call: func(ctx context.Context) (streamCompareCall, error) {
			if tc.slow != nil {
				defer throttle(tc.slow)()
			}
			got, call, err := callMeasure(ctx, client, tc.query, mode)
			call.match = got.rows == tc.want.rows && (tc.rowsOnly || got.sum == tc.want.sum)
			return call, err
		},
		name: tc.name, workers: 1, rows: tc.want.rows, cold: tc.cold,
	}
}

// callMeasure runs the query in the mode and consumes its whole result. first is the time to the first data row.
func callMeasure(ctx context.Context, client measurev1.MeasureServiceClient, query *measurev1.QueryRequest, mode string,
) (got measureChecksum, call streamCompareCall, err error) {
	start := time.Now()
	if mode == modeUnary {
		resp, queryErr := client.Query(ctx, query)
		if queryErr != nil {
			return got, call, queryErr
		}
		call = streamCompareCall{first: time.Since(start), chunks: 1, bytes: uint64(proto.Size(resp))}
		for _, point := range resp.GetDataPoints() {
			got.add(rowKey(point))
		}
		call.completion = time.Since(start)
		return got, call, nil
	}
	stream, err := client.StreamQuery(ctx, &measurev1.StreamQueryRequest{Query: query})
	if err != nil {
		return got, call, err
	}
	var stats *modelv1.StreamStats
	for {
		event, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			return got, call, recvErr
		}
		if trailer := event.GetTrailer(); trailer != nil {
			stats = trailer.GetStats()
		}
		points := event.GetChunk().GetDataPoints()
		if len(points) == 0 {
			continue
		}
		if call.first == 0 {
			call.first = time.Since(start)
		}
		for _, point := range points {
			got.add(rowKey(point))
		}
	}
	call.completion = time.Since(start)
	call.chunks, call.bytes = stats.GetChunks(), stats.GetBytes()
	if stats.GetRows() != uint64(got.rows) {
		return got, call, fmt.Errorf("the trailer counts %d rows of %d", stats.GetRows(), got.rows)
	}
	return got, call, nil
}

// throttle slows the process down until the returned function is called: it stops the process for measureSlowStop of
// every measureSlowStop+measureSlowRun, like a node that gets a quarter of the CPU it needs.
func throttle(p *serverProcess) func() {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			_ = p.command.Process.Signal(syscall.SIGSTOP)
			select {
			case <-done:
				return
			case <-time.After(measureSlowStop):
			}
			_ = p.command.Process.Signal(syscall.SIGCONT)
			select {
			case <-done:
				return
			case <-time.After(measureSlowRun):
			}
		}
	}()
	return func() {
		close(done)
		wg.Wait()
		_ = p.command.Process.Signal(syscall.SIGCONT)
	}
}

// measureCompareCases are a window of 100 rows, a full scan and a time-bucketed sum, also with a slow data node.
func measureCompareCases(entities, pointsEach int, base time.Time, slow *serverProcess) []measureCompareCase {
	points := entities * pointsEach
	timeRange := &modelv1.TimeRange{
		Begin: timestamppb.New(base.Add(-time.Minute)), End: timestamppb.New(base.Add(time.Duration(pointsEach)*time.Second + time.Minute)),
	}
	raw := func(limit uint32) *measurev1.QueryRequest {
		return &measurev1.QueryRequest{
			Groups: []string{benchGroupName}, Name: benchMeasureName, TimeRange: timeRange, Limit: limit,
			TagProjection:   tagProjection(benchTagID, benchTagEntityID),
			FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{benchFieldTotal, benchFieldValue}},
		}
	}
	var full measureChecksum
	sums := make(map[[2]string]int64)
	for entityIdx := range entities {
		serviceID, entityID := fmt.Sprintf("svc%d", entityIdx%benchServiceMod), fmt.Sprintf("entity_%d", entityIdx)
		for pointIdx := range pointsEach {
			point := benchmarkDataPoint(base, serviceID, entityID, entityIdx, pointIdx)
			ts := point.GetTimestamp().AsTime()
			total, value := point.GetFields()[0].GetInt().GetValue(), point.GetFields()[1].GetInt().GetValue()
			full.add(fmt.Sprintf("%d|%s=%s|%s=%s|%s=%d|%s=%d", ts.UnixNano(), benchTagID, serviceID, benchTagEntityID, entityID,
				benchFieldTotal, total, benchFieldValue, value))
			sums[[2]string{strconv.FormatInt(ts.Truncate(measureCompareBucket).UnixNano(), 10), serviceID}] += value
		}
	}
	var buckets measureChecksum
	for key, sum := range sums {
		buckets.add(fmt.Sprintf("%s|%s=%s|%s=%d", key[0], benchTagID, key[1], benchFieldValue, sum))
	}
	// A limit over the largest window lists all rows.
	fullLimit := uint32(points)
	if points > maxStreamCompareWindow {
		fullLimit = math.MaxInt32
	}
	bucketed := &measurev1.QueryRequest{
		Groups: []string{benchGroupName}, Name: benchMeasureName, TimeRange: timeRange, Limit: uint32(buckets.rows),
		TagProjection:   tagProjection(benchTagID),
		FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{benchFieldValue}},
		GroupBy: &measurev1.QueryRequest_GroupBy{
			TagProjection: tagProjection(benchTagID), TimeBucket: &measurev1.QueryRequest_GroupBy_TimeBucket{Width: measureCompareBucket.String()},
		},
		Agg: &measurev1.QueryRequest_Aggregation{Function: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, FieldName: benchFieldValue},
	}
	return []measureCompareCase{
		{name: "window_100", query: raw(100), want: measureChecksum{rows: min(100, points)}, rowsOnly: true},
		{name: "full", query: raw(fullLimit), want: full},
		{name: "buckets", query: bucketed, want: buckets},
		{name: "buckets_slow_node", query: bucketed, want: buckets, slow: slow},
	}
}

// maxStreamCompareWindow is the largest limit a query may ask for.
const maxStreamCompareWindow = 100000

func runMeasureStreamCompare(t *testing.T, dir string, points, repeat int, report *streamCompareReport) []streamCompareSample {
	logDir := filepath.Join(dir, "logs", fmt.Sprintf("measure-%d-%d", points, repeat))
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := startStreamCompareCluster(t, logDir, compareModel{
		preload: testmeasure.PreloadSchema, kind: schema.KindMeasure, scan: "measureInternalQueryProcessor).Rev",
	})
	defer cluster.stop()
	base := time.Unix(0, report.BaseNanos)
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	cfg := Config{Engine: engineMeasure, Writers: defaultWriters}
	// The schema reaches the liaison a moment after it is healthy.
	gomega.Eventually(func() error {
		_, err := writeMeasureData(ctx, cluster.conn, cfg, points, base)
		return err
	}, 10*time.Minute, time.Second).Should(gomega.Succeed())
	client := measurev1.NewMeasureServiceClient(cluster.conn)
	entities, pointsEach := splitCardinality(points)
	cases := measureCompareCases(entities, pointsEach, base, cluster.servers[1])
	full, buckets := cases[1], cases[2]
	if err := cluster.recordSeededRSS(); err != nil {
		t.Fatal(err)
	}
	// The first query of the servers is a full streamed scan, whose memory nothing else can have left behind.
	memory := full
	memory.name, memory.cold = caseFullMemory, true
	samples := []streamCompareSample{runStreamCompareCase(ctx, t, cluster, memory.run(client, modeStreaming), modeStreaming, points, repeat, report.CaseSeconds)}
	// The sums of the buckets cover every point. A full scan is no check: from 50,000 points a node on it is over the
	// memory budget of a query in both modes, --allowed-bytes / queryPoolFraction / queryMaxFraction in banyand/protector.
	gomega.Eventually(func() error {
		got, _, err := callMeasure(ctx, client, buckets.query, modeUnary)
		if err == nil && got != buckets.want {
			err = fmt.Errorf("the data is not complete yet: got %d buckets, want %d with other sums", got.rows, buckets.want.rows)
		}
		return err
	}, 2*time.Minute, time.Second).Should(gomega.Succeed())
	modes := strings.Split(getString(envStreamModes, modeUnary+","+modeStreaming), ",")
	if repeat%2 == 1 {
		slices.Reverse(modes)
	}
	for i := range cases {
		for _, mode := range modes {
			samples = append(samples, runStreamCompareCase(ctx, t, cluster, cases[i].run(client, mode), mode, points, repeat, report.CaseSeconds))
		}
	}
	return samples
}
