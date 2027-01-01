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

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
)

const (
	groupName     = "handoff-bench"
	traceName     = "sw"
	timestampRule = "timestamp"
	tagTraceID    = "trace_id"
	tagServiceID  = "service_id"
	tagDuration   = "duration"
	tagSpanID     = "span_id"
	tagTimestamp  = "timestamp"
	// sampledTraceIDs is how many traces are looked up by ID.
	sampledTraceIDs = 500
	// searchPatience is how long a search is repeated without finding more traces.
	searchPatience = 10 * time.Second
)

// workload describes the traces to write. Trace i is the same in every run, except for its timestamp.
type workload struct {
	Traces        int `json:"traces"`
	SpansPerTrace int `json:"spans_per_trace"`
	SpanBytes     int `json:"span_bytes"`
	Services      int `json:"services"`
	Writers       int `json:"writers"`
	BulkTraces    int `json:"bulk_traces"`
}

func traceID(i int) string { return fmt.Sprintf("trace-%08d", i) }

func (w *workload) serviceID(trace int) string { return fmt.Sprintf("service-%04d", trace%w.Services) }

func createSchema(ctx context.Context, conn *grpc.ClientConn) error {
	days := func(n uint32) *commonv1.IntervalRule {
		return &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: n}
	}
	_, err := databasev1.NewGroupRegistryServiceClient(conn).Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{Group: &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: groupName},
		Catalog:  commonv1.Catalog_CATALOG_TRACE,
		// Each shard has a copy on both data nodes.
		ResourceOpts: &commonv1.ResourceOpts{ShardNum: 2, Replicas: 1, SegmentInterval: days(1), Ttl: days(3)},
	}})
	if err != nil {
		return fmt.Errorf("create group: %w", err)
	}
	_, err = databasev1.NewTraceRegistryServiceClient(conn).Create(ctx, &databasev1.TraceRegistryServiceCreateRequest{Trace: &databasev1.Trace{
		Metadata: &commonv1.Metadata{Name: traceName, Group: groupName},
		Tags: []*databasev1.TraceTagSpec{
			{Name: tagTraceID, Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: tagServiceID, Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: tagDuration, Type: databasev1.TagType_TAG_TYPE_INT},
			{Name: tagSpanID, Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: tagTimestamp, Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
		},
		TraceIdTagName: tagTraceID, SpanIdTagName: tagSpanID, TimestampTagName: tagTimestamp,
	}})
	if err != nil {
		return fmt.Errorf("create trace: %w", err)
	}
	rules := map[string]string{timestampRule: tagTimestamp, "duration": tagDuration}
	binding := &databasev1.IndexRuleBinding{
		Metadata: &commonv1.Metadata{Name: "sw-binding", Group: groupName},
		Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_TRACE, Name: traceName},
		BeginAt:  timestamppb.New(time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)),
		ExpireAt: timestamppb.New(time.Date(2121, 1, 1, 0, 0, 0, 0, time.UTC)),
	}
	for name, sortTag := range rules {
		_, err = databasev1.NewIndexRuleRegistryServiceClient(conn).Create(ctx, &databasev1.IndexRuleRegistryServiceCreateRequest{IndexRule: &databasev1.IndexRule{
			Metadata: &commonv1.Metadata{Name: name, Group: groupName},
			Tags:     []string{tagServiceID, sortTag},
			Type:     databasev1.IndexRule_TYPE_TREE,
		}})
		if err != nil {
			return fmt.Errorf("create index rule %s: %w", name, err)
		}
		binding.Rules = append(binding.Rules, name)
	}
	_, err = databasev1.NewIndexRuleBindingRegistryServiceClient(conn).Create(ctx,
		&databasev1.IndexRuleBindingRegistryServiceCreateRequest{IndexRuleBinding: binding})
	if err != nil {
		return fmt.Errorf("create index rule binding: %w", err)
	}
	return nil
}

// warmUp writes a trace outside the workload until the schema has reached every node.
func warmUp(ctx context.Context, c *cluster) error {
	w := &workload{SpansPerTrace: 1, SpanBytes: 1, Services: 1}
	logf("warming up")
	base := time.Now().Truncate(time.Millisecond)
	// The trace ID is out of reach of a workload, and the service ID is not used by it.
	const warmUpTrace = 99999999
	err := poll(ctx, "a write to succeed", startTimeout, func() (bool, error) {
		writeErr := writeTraces(ctx, c.conn, w, warmUpTrace, 1, base, func(int) string { return "warm-up" })
		return writeErr == nil, writeErr
	})
	if err != nil {
		return err
	}
	if _, err = c.waitSynced(ctx); err != nil {
		return err
	}
	return poll(ctx, "the first trace to be found", startTimeout, func() (bool, error) {
		found, findErr := findByService(ctx, c.conn, "warm-up", 1, base)
		return len(found) == 1, findErr
	})
}

// writeResult describes the writes of a whole workload.
type writeResult struct {
	// AckSeconds is the time until every span was acknowledged.
	AckSeconds float64 `json:"ack_seconds"`
	// SyncedSeconds is the time until the last part left the liaison's write queue.
	SyncedSeconds float64 `json:"synced_seconds"`
	// The latencies are those of one bulk, from opening its stream to its last acknowledgement.
	P50Millis float64 `json:"p50_ms"`
	P95Millis float64 `json:"p95_ms"`
	P99Millis float64 `json:"p99_ms"`
}

// writeAll writes the workload as fast as the liaison acknowledges it.
func writeAll(ctx context.Context, c *cluster, w *workload, base time.Time) (*writeResult, error) {
	conns := make([]*grpc.ClientConn, w.Writers)
	for i := range conns {
		conn, err := c.dial()
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		conns[i] = conn
	}
	var next atomic.Int64
	latencies := make([][]time.Duration, w.Writers)
	errs := make([]error, w.Writers)
	var wg sync.WaitGroup
	logf("writing %d traces", w.Traces)
	start := time.Now()
	for i := range w.Writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				first := int(next.Add(int64(w.BulkTraces))) - w.BulkTraces
				if first >= w.Traces {
					return
				}
				bulkStart := time.Now()
				if errs[i] = writeBulk(ctx, conns[i], w, first, min(w.BulkTraces, w.Traces-first), base); errs[i] != nil {
					return
				}
				latencies[i] = append(latencies[i], time.Since(bulkStart))
			}
		}()
	}
	wg.Wait()
	acked := time.Now()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	synced, err := c.waitSynced(ctx)
	if err != nil {
		return nil, err
	}
	all := slices.Concat(latencies...)
	slices.Sort(all)
	percentile := func(p int) float64 { return float64(all[(len(all)-1)*p/100].Microseconds()) / 1000 }
	return &writeResult{
		AckSeconds: acked.Sub(start).Seconds(), SyncedSeconds: max(acked.Sub(start), synced.Sub(start)).Seconds(),
		P50Millis: percentile(50), P95Millis: percentile(95), P99Millis: percentile(99),
	}, nil
}

func writeBulk(ctx context.Context, conn *grpc.ClientConn, w *workload, first, count int, base time.Time) error {
	return writeTraces(ctx, conn, w, first, count, base, w.serviceID)
}

// writeTraces writes consecutive traces in one stream and checks that every span is accepted.
func writeTraces(ctx context.Context, conn *grpc.ClientConn, w *workload, first, count int, base time.Time, serviceID func(int) string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	stream, err := tracev1.NewTraceServiceClient(conn).Write(ctx)
	if err != nil {
		return err
	}
	received := make(chan error, 1)
	go func() {
		accepted := 0
		for {
			resp, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				if accepted != count*w.SpansPerTrace {
					recvErr = fmt.Errorf("%d of %d spans were acknowledged", accepted, count*w.SpansPerTrace)
				} else {
					recvErr = nil
				}
				received <- recvErr
				return
			}
			if recvErr == nil && resp.GetStatus() != modelv1.Status_STATUS_SUCCEED.String() {
				recvErr = fmt.Errorf("a span was refused with %s", resp.GetStatus())
			}
			if recvErr != nil {
				received <- recvErr
				cancel()
				return
			}
			accepted++
		}
	}()
	str := func(s string) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: s}}}
	}
	metadata := &commonv1.Metadata{Name: traceName, Group: groupName}
	for i := first; i < first+count; i++ {
		for j := range w.SpansPerTrace {
			err = stream.Send(&tracev1.WriteRequest{
				Metadata: metadata,
				Version:  uint64(i*w.SpansPerTrace + j + 1),
				Span:     payload(uint64(i), uint64(j), w.SpanBytes),
				Tags: []*modelv1.TagValue{
					str(traceID(i)), str(serviceID(i)),
					{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: int64(i%1000 + j)}}},
					str(fmt.Sprintf("%s-%d", traceID(i), j)),
					{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(base.Add(time.Duration(i%10000+j) * time.Millisecond))}},
				},
			})
			if err != nil {
				// The cause is what the server sent.
				return errors.Join(err, <-received)
			}
			metadata = nil
		}
	}
	return errors.Join(stream.CloseSend(), <-received)
}

// payload returns the same bytes for the same span in every run. They compress to about half their size.
func payload(trace, span uint64, size int) []byte {
	random := rand.New(rand.NewPCG(trace, span)) //nolint:gosec // The data must be reproducible.
	data := make([]byte, size)
	for i := range data {
		data[i] = "0123456789abcdef"[random.Uint32()%16]
	}
	return data
}

// searchedTraces tells how many of the written traces were found.
type searchedTraces struct {
	// Indexed counts all traces that a query by the indexed service_id tag found.
	Indexed  int `json:"indexed"`
	Expected int `json:"expected"`
	// ByID counts the traces of a sample that a query by trace ID found.
	ByID         int `json:"by_id"`
	ExpectedByID int `json:"expected_by_id"`
}

func searchTraces(ctx context.Context, c *cluster, w *workload, traces int, base time.Time) (searchedTraces, error) {
	logf("searching")
	result := searchedTraces{Expected: traces, ExpectedByID: min(traces, sampledTraceIDs)}
	perService := (traces + w.Services - 1) / w.Services
	var byIDErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		result.ByID, byIDErr = countUntilSettled(ctx, result.ExpectedByID, func() (int, error) {
			return sumParallel(result.ExpectedByID, func(i int) (int, error) {
				found, findErr := findTraces(ctx, c.conn, tagTraceID, traceID(i*traces/result.ExpectedByID), 1, base, nil)
				return len(found), findErr
			})
		})
	}()
	indexed, err := countUntilSettled(ctx, traces, func() (int, error) {
		return sumParallel(w.Services, func(service int) (int, error) {
			// Ask for more than there should be, to notice traces that don't belong to the service.
			found, findErr := findByService(ctx, c.conn, w.serviceID(service), perService+10, base)
			if findErr != nil {
				return 0, findErr
			}
			count := 0
			for i := service; i < traces; i += w.Services {
				if _, ok := found[traceID(i)]; ok {
					count++
				}
			}
			if count != len(found) {
				return 0, fmt.Errorf("the query for %s returned traces of other services", w.serviceID(service))
			}
			return count, nil
		})
	})
	wg.Wait()
	result.Indexed = indexed
	return result, errors.Join(err, byIDErr)
}

// countUntilSettled repeats a count until it reaches want or stops growing, since new data takes a moment to show up.
func countUntilSettled(ctx context.Context, want int, count func() (int, error)) (int, error) {
	best := 0
	progress := time.Now()
	for {
		found, err := count()
		if found > best {
			best, progress = found, time.Now()
		}
		if best >= want {
			return best, nil
		}
		if time.Since(progress) > searchPatience {
			return best, err
		}
		if err = sleep(ctx, 500*time.Millisecond); err != nil {
			return best, err
		}
	}
}

// sumParallel adds up the results of n calls.
func sumParallel(n int, call func(i int) (int, error)) (int, error) {
	var total, next atomic.Int64
	// More queries at once can exhaust the query memory of a small machine.
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for worker := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				count, err := call(i)
				if err != nil {
					errs[worker] = err
					return
				}
				total.Add(int64(count))
			}
		}()
	}
	wg.Wait()
	return int(total.Load()), errors.Join(errs...)
}

// findByService finds traces through the secondary index.
func findByService(ctx context.Context, conn *grpc.ClientConn, serviceID string, limit int, base time.Time) (map[string]struct{}, error) {
	return findTraces(ctx, conn, tagServiceID, serviceID, limit, base, &modelv1.QueryOrder{IndexRuleName: timestampRule, Sort: modelv1.Sort_SORT_DESC})
}

func findTraces(ctx context.Context, conn *grpc.ClientConn, tag, value string, limit int, base time.Time, order *modelv1.QueryOrder) (map[string]struct{}, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	resp, err := tracev1.NewTraceServiceClient(conn).Query(ctx, &tracev1.QueryRequest{
		Groups:    []string{groupName},
		Name:      traceName,
		TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(base.Add(-time.Minute)), End: timestamppb.New(base.Add(time.Minute))},
		Criteria: &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
			Name: tag, Op: modelv1.Condition_BINARY_OP_EQ,
			Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: value}}},
		}}},
		OrderBy:       order,
		Limit:         uint32(limit),
		TagProjection: []string{tagTraceID},
	})
	if err != nil {
		return nil, err
	}
	found := make(map[string]struct{}, len(resp.GetTraces()))
	for _, trace := range resp.GetTraces() {
		found[trace.GetTraceId()] = struct{}{}
	}
	return found, nil
}
