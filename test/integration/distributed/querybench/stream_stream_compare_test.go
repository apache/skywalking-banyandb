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
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	test_stream "github.com/apache/skywalking-banyandb/pkg/test/stream"
)

const (
	compareStreamGroup = "default"
	compareStreamName  = "sw"
)

type streamElementChecksum struct {
	elements     int
	unorderedSum uint64
	seqHash      uint64
}

func (c *streamElementChecksum) add(el *streamv1.Element, ordered bool) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(el.GetElementId()))
	if ts := el.GetTimestamp(); ts != nil {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(ts.AsTime().UnixNano()))
		_, _ = h.Write(buf[:])
	}
	opts := proto.MarshalOptions{Deterministic: true}
	for _, fam := range el.GetTagFamilies() {
		_, _ = h.Write([]byte(fam.GetName()))
		for _, tag := range fam.GetTags() {
			_, _ = h.Write([]byte(tag.GetKey()))
			if b, err := opts.Marshal(tag.GetValue()); err == nil {
				_, _ = h.Write(b)
			}
		}
	}
	rowHash := h.Sum64()
	c.elements++
	c.unorderedSum += rowHash
	if ordered {
		seq := fnv.New64a()
		var prev [16]byte
		binary.LittleEndian.PutUint64(prev[:8], c.seqHash)
		binary.LittleEndian.PutUint64(prev[8:], rowHash)
		_, _ = seq.Write(prev[:])
		c.seqHash = seq.Sum64()
	}
}

type streamModelCompareCase struct {
	query     *streamv1.QueryRequest
	options   *modelv1.StreamOptions
	name      string
	wantCount int
	ordered   bool
	want      streamElementChecksum
}

// streamCompareElement creates one unique row; neither seeding nor the oracle retains the whole fixture.
func streamCompareElement(base time.Time, i int) *streamv1.Element {
	id := fmt.Sprintf("bench-el-%09d", i)
	str := func(value string) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: value}}}
	}
	integer := func(value int64) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: value}}}
	}
	return &streamv1.Element{
		ElementId: id, Timestamp: timestamppb.New(base.Add(time.Duration(i) * time.Millisecond)),
		TagFamilies: []*modelv1.TagFamily{{Name: "searchable", Tags: []*modelv1.Tag{
			{Key: "trace_id", Value: str(id)},
			{Key: "service_id", Value: str(fmt.Sprintf("svc-%d", i%4))},
			{Key: "duration", Value: integer(int64(i))},
			{Key: "service_instance_id", Value: str("bench-instance")},
			{Key: "state", Value: integer(0)},
		}}},
	}
}

func streamCompareExpected(base time.Time, count int) streamElementChecksum {
	var expected streamElementChecksum
	for i := range count {
		expected.add(streamCompareExpectedRow(base, i), true)
	}
	return expected
}

func streamCompareExpectedRow(base time.Time, i int) *streamv1.Element {
	row := streamCompareElement(base, i)
	row.ElementId = hex.EncodeToString(convert.Uint64ToBytes(convert.HashStr(compareStreamGroup + "|" + compareStreamName + "|" + row.ElementId)))
	row.TagFamilies[0].Tags = row.TagFamilies[0].Tags[:3] // Only projected tags contribute.
	return row
}

func buildStreamModelCompareCases(base time.Time, total int) []streamModelCompareCase {
	fullLimit := uint32(total)
	if total > maxStreamCompareWindow {
		fullLimit = math.MaxInt32
	}
	newQuery := func(limit uint32) *streamv1.QueryRequest {
		return &streamv1.QueryRequest{
			Groups: []string{compareStreamGroup},
			Name:   compareStreamName,
			Limit:  limit,
			TimeRange: &modelv1.TimeRange{
				Begin: timestamppb.New(base.Add(-time.Minute)),
				End:   timestamppb.New(base.Add(time.Duration(total)*time.Millisecond + time.Minute)),
			},
			OrderBy: &modelv1.QueryOrder{Sort: modelv1.Sort_SORT_ASC},
			Projection: &modelv1.TagProjection{
				TagFamilies: []*modelv1.TagProjection_TagFamily{
					{Name: "searchable", Tags: []string{"trace_id", "service_id", "duration"}},
				},
			},
		}
	}
	cases := []streamModelCompareCase{
		{
			name:      "window_100",
			query:     newQuery(100),
			wantCount: min(100, total),
			ordered:   true,
		},
		{
			name:      "full",
			query:     newQuery(fullLimit),
			wantCount: total,
			ordered:   true,
		},
		{
			name:  "dedup_window",
			query: newQuery(fullLimit),
			options: &modelv1.StreamOptions{
				StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{
					MaxTimestampDistanceNs: uint64((20 * time.Millisecond).Nanoseconds()),
				},
			},
			ordered:   true,
			wantCount: total,
		},
	}
	for i := range cases {
		cases[i].want = streamCompareExpected(base, cases[i].wantCount)
	}
	for _, direction := range []modelv1.Sort{modelv1.Sort_SORT_ASC, modelv1.Sort_SORT_DESC} {
		q := newQuery(fullLimit)
		q.OrderBy = &modelv1.QueryOrder{IndexRuleName: "duration", Sort: direction}
		q.Criteria = &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
			Name: "service_id", Op: modelv1.Condition_BINARY_OP_EQ,
			Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "svc-0"}}},
		}}}
		var expected streamElementChecksum
		for step := range total {
			i := step
			if direction == modelv1.Sort_SORT_DESC {
				i = total - step - 1
			}
			if i%4 == 0 {
				expected.add(streamCompareExpectedRow(base, i), true)
			}
		}
		cases = append(cases, streamModelCompareCase{
			name: "index_filter_" + direction.String(), query: q, ordered: true,
			want: expected, wantCount: expected.elements,
		})
	}
	return cases
}

func TestStreamCompareHelpers(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	rows := make([]*streamv1.Element, 200)
	for i := range rows {
		rows[i] = streamCompareElement(base, i)
	}
	require.Len(t, rows, 200)

	// Ordered checksum distinguishes element order; additive multiset sum preserves duplicates.
	var ordA, ordB, unordA, unordB, dupA, dupB streamElementChecksum
	for _, el := range rows[:10] {
		ordA.add(el, true)
		unordA.add(el, false)
	}
	for i := 9; i >= 0; i-- {
		ordB.add(rows[i], true)
		unordB.add(rows[i], false)
	}
	require.Equal(t, unordA, unordB)
	require.NotEqual(t, ordA, ordB)
	dupA.add(rows[1], false)
	dupB.add(rows[1], false)
	dupB.add(rows[0], false)
	dupB.add(rows[0], false)
	require.NotEqual(t, dupA.unorderedSum, dupB.unorderedSum)

	cases := buildStreamModelCompareCases(base, len(rows))
	require.Len(t, cases, 5)
	require.Equal(t, "window_100", cases[0].name)
	require.Equal(t, uint32(100), cases[0].query.GetLimit())
	require.Equal(t, "full", cases[1].name)
	require.Equal(t, uint32(200), cases[1].query.GetLimit())
	require.Equal(t, "dedup_window", cases[2].name)
	require.Equal(t, 50, cases[3].want.elements)
	require.Equal(t, cases[3].want.unorderedSum, cases[4].want.unorderedSum)
	require.NotEqual(t, cases[3].want.seqHash, cases[4].want.seqHash)
	require.Equal(t, cases[1].want, cases[2].want)
	require.Equal(t, 200, cases[2].want.elements)
	require.NotEqual(t, rows[0].GetElementId(), rows[50].GetElementId())
	require.Equal(t, "bench-instance", rows[0].GetTagFamilies()[0].GetTags()[3].GetValue().GetStr().GetValue())
	require.Contains(t, (&streamCompareReport{Model: engineStream}).markdown(), "Elements")
	require.Equal(t, uint64((20 * time.Millisecond).Nanoseconds()),
		cases[2].options.GetStreamDeduplicationWindow().GetMaxTimestampDistanceNs())
}

// TestStreamStreamCompare starts fresh processes per repetition and alternates modes on the same unique rows.
func TestStreamStreamCompare(t *testing.T) {
	runStreamCompareReport(t, engineStream, "1000,10000,100000,1000000", runStreamModelCompare)
}

func runStreamModelCompare(t *testing.T, dir string, total, repeat int, report *streamCompareReport) []streamCompareSample {
	t.Helper()
	require.Positive(t, total)
	logDir := filepath.Join(dir, "stream-logs", fmt.Sprintf("%d-%d", total, repeat))
	require.NoError(t, os.MkdirAll(logDir, 0o755))
	cluster := startStreamCompareCluster(t, logDir, compareModel{
		preload: test_stream.PreloadSchema, kind: schema.KindStream, scan: "streamQueryProcessor).Rev",
	})
	defer cluster.stop()
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	client := streamv1.NewStreamServiceClient(cluster.conn)
	base := time.Unix(0, report.BaseNanos)
	const batchSize = 256
	for start := 0; start < total; start += batchSize {
		rows := make([]*streamv1.Element, min(batchSize, total-start))
		for i := range rows {
			rows[i] = streamCompareElement(base, start+i)
		}
		writeStreamBenchData(ctx, client, rows)
	}
	cases := buildStreamModelCompareCases(base, total)
	require.NoError(t, cluster.recordSeededRSS())
	full := cases[1]
	memory := full.run(client, modeStreaming)
	memory.name, memory.cold = caseFullMemory, true
	samples := []streamCompareSample{runStreamCompareCase(ctx, t, cluster, memory, modeStreaming, total, repeat, report.CaseSeconds)}
	gomega.Eventually(func() error {
		call, err := callStreamModel(ctx, client, &full, modeStreaming)
		if err == nil && !call.match {
			return fmt.Errorf("stream data is not complete: expected %d unique elements", total)
		}
		return err
	}, 2*time.Minute, time.Second).Should(gomega.Succeed())
	for i := range cases {
		for _, mode := range compareModes(repeat) {
			samples = append(samples, runStreamCompareCase(ctx, t, cluster, cases[i].run(client, mode), mode, total, repeat, report.CaseSeconds))
		}
	}
	qlClient := bydbqlStreamClient{client: bydbqlv1.NewBydbQLServiceClient(cluster.conn)}
	qlCases := bydbqlStreamCases(cases)
	for i := range qlCases {
		for _, mode := range compareModes(repeat) {
			samples = append(samples, runStreamCompareCase(ctx, t, cluster, qlCases[i].run(qlClient, mode), mode, total, repeat, report.CaseSeconds))
		}
	}
	return samples
}

func (tc *streamModelCompareCase) run(client streamv1.StreamServiceClient, mode string) compareRun {
	return compareRun{
		call: func(ctx context.Context) (streamCompareCall, error) { return callStreamModel(ctx, client, tc, mode) },
		name: tc.name, workers: 1, rows: tc.wantCount,
	}
}

// callStreamModel compares every response with the generated-data oracle, not with another query response.
func callStreamModel(ctx context.Context, client streamv1.StreamServiceClient, tc *streamModelCompareCase, mode string) (streamCompareCall, error) {
	start := time.Now()
	var call streamCompareCall
	var got streamElementChecksum
	if mode == modeUnary {
		response, err := client.Query(ctx, tc.query)
		if err != nil {
			return call, err
		}
		call.first, call.chunks, call.bytes = time.Since(start), 1, uint64(proto.Size(response))
		for _, row := range response.GetElements() {
			got.add(row, tc.ordered)
		}
	} else {
		stream, err := client.StreamQuery(ctx, &streamv1.StreamQueryRequest{Query: tc.query, Options: tc.options})
		if err != nil {
			return call, err
		}
		var header *modelv1.StreamHeader
		var trailer *modelv1.StreamTrailer
		for {
			event, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				call.got.spans, call.completion = got.elements, time.Since(start)
				return call, recvErr
			}
			if h := event.GetHeader(); h != nil {
				header = h
			}
			if tr := event.GetTrailer(); tr != nil {
				trailer = tr
			}
			rows := event.GetChunk().GetElements()
			if len(rows) == 0 {
				continue
			}
			if call.first == 0 {
				call.first = time.Since(start)
			}
			call.chunks++
			call.bytes += uint64(proto.Size(event.GetChunk()))
			for _, row := range rows {
				got.add(row, tc.ordered)
			}
		}
		if header == nil || trailer == nil {
			return call, fmt.Errorf("stream ended without header or trailer")
		}
		stats := trailer.GetStats()
		call.chunks, call.bytes = stats.GetChunks(), stats.GetBytes()
		if stats.GetRows() != uint64(got.elements) {
			return call, fmt.Errorf("trailer counts %d rows, received %d", stats.GetRows(), got.elements)
		}
	}
	call.completion, call.match = time.Since(start), got == tc.want
	call.got.spans = got.elements
	return call, nil
}

func writeStreamBenchData(ctx context.Context, client streamv1.StreamServiceClient, rows []*streamv1.Element) {
	spec := []*streamv1.TagFamilySpec{{Name: "searchable", TagNames: []string{"trace_id", "service_id", "duration", "service_instance_id", "state"}}}
	gomega.Eventually(func(innerGm gomega.Gomega) {
		wc, err := client.Write(ctx)
		innerGm.Expect(err).NotTo(gomega.HaveOccurred())
		for i, el := range rows {
			req := &streamv1.WriteRequest{
				MessageId: uint64(i + 1),
				Element: &streamv1.ElementValue{
					ElementId: el.GetElementId(),
					Timestamp: el.GetTimestamp(),
					TagFamilies: []*modelv1.TagFamilyForWrite{{
						Tags: []*modelv1.TagValue{
							el.GetTagFamilies()[0].GetTags()[0].GetValue(),
							el.GetTagFamilies()[0].GetTags()[1].GetValue(),
							el.GetTagFamilies()[0].GetTags()[2].GetValue(),
							el.GetTagFamilies()[0].GetTags()[3].GetValue(),
							el.GetTagFamilies()[0].GetTags()[4].GetValue(),
						},
					}},
				},
			}
			if i == 0 {
				req.Metadata = &commonv1.Metadata{Group: compareStreamGroup, Name: compareStreamName}
				req.TagFamilySpec = spec
			}
			innerGm.Expect(wc.Send(req)).To(gomega.Succeed())
		}
		innerGm.Expect(wc.CloseSend()).To(gomega.Succeed())
		for {
			ack, recvErr := wc.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			innerGm.Expect(recvErr).NotTo(gomega.HaveOccurred())
			innerGm.Expect(ack.GetStatus()).To(gomega.Equal(modelv1.Status_STATUS_SUCCEED.String()))
		}
	}, time.Minute, 200*time.Millisecond).Should(gomega.Succeed())
}

// A failed stream must retain diagnostics without becoming a successful result.
func TestStreamComparePartialFailure(t *testing.T) {
	row := streamCompareElement(time.Unix(1, 0), 0)
	event := &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Chunk{
		Chunk: &streamv1.ElementChunk{Elements: []*streamv1.Element{row}},
	}}
	client := &partialStreamCompareClient{event: event}
	call, err := callStreamModel(context.Background(), client, &streamModelCompareCase{query: &streamv1.QueryRequest{}}, modeStreaming)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Equal(t, 1, call.got.spans)
	require.EqualValues(t, 1, call.chunks)
	require.Positive(t, call.bytes)
	require.Positive(t, call.first)
	require.Positive(t, call.completion)
	require.False(t, call.match)
}

type partialStreamCompareClient struct {
	streamv1.StreamServiceClient
	event *streamv1.StreamQueryResponse
}

func (c *partialStreamCompareClient) StreamQuery(context.Context, *streamv1.StreamQueryRequest, ...grpc.CallOption) (
	grpc.ServerStreamingClient[streamv1.StreamQueryResponse], error,
) {
	return &partialStreamCompareResult{event: c.event}, nil
}

type partialStreamCompareResult struct {
	grpc.ClientStream
	event *streamv1.StreamQueryResponse
}

func (s *partialStreamCompareResult) Recv() (*streamv1.StreamQueryResponse, error) {
	if s.event != nil {
		event := s.event
		s.event = nil
		return event, nil
	}
	return nil, status.Error(codes.ResourceExhausted, "test capacity refusal")
}
