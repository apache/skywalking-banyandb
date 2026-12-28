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

package streamstream_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	casesstream "github.com/apache/skywalking-banyandb/test/cases/stream"
	stream_test_data "github.com/apache/skywalking-banyandb/test/cases/stream/data"
)

const (
	incIndexGroupName  = "inc_index_group"
	incIndexStreamName = "sw_inc_index"
	incIndexServiceID  = "standalone-inc-index-svc"
	incIndexMatchDur   = int64(100)
	incIndexSkipDur    = int64(200)
	incIndexBatches    = 4
	incIndexRowsBatch  = 600 // 300 matching rows per batch > firstIndexWindow (256)
)

func createIncrementalIndexStream() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn := casesstream.SharedContext.Connection

	// Use an isolated single-shard group so every batch lands in one dedicated
	// tsTable and native index, without unrelated segments from the default group.
	groupReg := databasev1.NewGroupRegistryServiceClient(conn)
	gotGroup, err := groupReg.Get(ctx, &databasev1.GroupRegistryServiceGetRequest{Group: "default"})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	clonedGroup := gotGroup.GetGroup()
	clonedGroup.Metadata = &commonv1.Metadata{Name: incIndexGroupName}
	clonedGroup.ResourceOpts.ShardNum = 1
	_, err = groupReg.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{Group: clonedGroup})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	ruleReg := databasev1.NewIndexRuleRegistryServiceClient(conn)
	gotRule, err := ruleReg.Get(ctx, &databasev1.IndexRuleRegistryServiceGetRequest{
		Metadata: &commonv1.Metadata{Group: "default", Name: "duration"},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	clonedRule := gotRule.GetIndexRule()
	clonedRule.Metadata = &commonv1.Metadata{Group: incIndexGroupName, Name: "duration"}
	_, err = ruleReg.Create(ctx, &databasev1.IndexRuleRegistryServiceCreateRequest{IndexRule: clonedRule})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	reg := databasev1.NewStreamRegistryServiceClient(conn)
	got, err := reg.Get(ctx, &databasev1.StreamRegistryServiceGetRequest{
		Metadata: &commonv1.Metadata{Group: "default", Name: "sw"},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cloned := got.GetStream()
	cloned.Metadata = &commonv1.Metadata{Group: incIndexGroupName, Name: incIndexStreamName}
	_, err = reg.Create(ctx, &databasev1.StreamRegistryServiceCreateRequest{Stream: cloned})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	bindingReg := databasev1.NewIndexRuleBindingRegistryServiceClient(conn)
	_, err = bindingReg.Create(ctx, &databasev1.IndexRuleBindingRegistryServiceCreateRequest{
		IndexRuleBinding: &databasev1.IndexRuleBinding{
			Metadata: &commonv1.Metadata{Group: incIndexGroupName, Name: "sw-inc-index-binding"},
			Rules:    []string{"duration"},
			Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_STREAM, Name: incIndexStreamName},
			BeginAt:  timestamppb.New(time.Now().Add(-24 * time.Hour)),
			ExpireAt: timestamppb.New(time.Now().Add(24 * time.Hour)),
		},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func writeIncrementalIndexRows(base time.Time, startOrdinal, count int) []string {
	var matchedIDs []string
	gomega.Eventually(func(innerGm gomega.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		wc, err := streamv1.NewStreamServiceClient(casesstream.SharedContext.Connection).Write(ctx)
		innerGm.Expect(err).NotTo(gomega.HaveOccurred())
		spec := []*streamv1.TagFamilySpec{
			{Name: "data", TagNames: []string{"data_binary"}},
			{Name: "searchable", TagNames: []string{"trace_id", "state", "service_id", "service_instance_id", "duration"}},
		}
		matchedIDs = matchedIDs[:0]
		for j := range count {
			ordinal := startOrdinal + j
			id := fmt.Sprintf("inc-%04d", ordinal)
			dur := incIndexSkipDur
			if ordinal%2 == 0 {
				dur = incIndexMatchDur
				matchedIDs = append(matchedIDs, id)
			}
			req := &streamv1.WriteRequest{
				MessageId: uint64(j + 1),
				Element: &streamv1.ElementValue{
					ElementId: id,
					Timestamp: timestamppb.New(base.Add(time.Duration(ordinal) * time.Millisecond)),
					TagFamilies: []*modelv1.TagFamilyForWrite{
						{Tags: []*modelv1.TagValue{{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte("b")}}}},
						{Tags: []*modelv1.TagValue{
							{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: id}}},
							{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 1}}},
							{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: incIndexServiceID}}},
							{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "inst-1"}}},
							{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: dur}}},
						}},
					},
				},
			}
			if j == 0 {
				req.Metadata = &commonv1.Metadata{Group: incIndexGroupName, Name: incIndexStreamName}
				req.TagFamilySpec = spec
			}
			innerGm.Expect(wc.Send(req)).To(gomega.Succeed())
		}
		innerGm.Expect(wc.CloseSend()).To(gomega.Succeed())
		stream_test_data.ExpectWriteSucceeded(innerGm, wc)
	}, flags.EventuallyTimeout).Should(gomega.Succeed())
	return matchedIDs
}

func elementTraceID(el *streamv1.Element) string {
	for _, tf := range el.GetTagFamilies() {
		for _, tag := range tf.GetTags() {
			if tag.GetKey() == "trace_id" {
				return tag.GetValue().GetStr().GetValue()
			}
		}
	}
	return ""
}

type standalonePostingBarrier struct {
	gate    chan struct{}
	restore func()
	entered atomic.Int32
	loaded  atomic.Int32
	closed  atomic.Bool
}

func (b *standalonePostingBarrier) release() {
	if b.closed.CompareAndSwap(false, true) {
		close(b.gate)
	}
}

func (b *standalonePostingBarrier) cleanup() {
	b.release()
	b.restore()
}

func installStandalonePostingBarrier() *standalonePostingBarrier {
	b := &standalonePostingBarrier{gate: make(chan struct{})}
	b.restore = native.SetSortReadHookForTest(func(ctx context.Context, _ uint64, ordinal uint64) error {
		// Each initial 256-match page needs 512 alternating matching/nonmatching
		// timestamp terms. Block further runs within that same native segment.
		if ordinal >= 512 {
			b.entered.Add(1)
			select {
			case <-b.gate:
				if err := ctx.Err(); err != nil {
					return err
				}
				b.loaded.Add(1)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	return b
}

var _ = ginkgo.Describe("Incremental secondary-index filtering in standalone StreamQuery", ginkgo.Ordered, func() {
	var (
		incBase    time.Time
		wantAscIDs []string
	)

	buildQuery := func(sort modelv1.Sort, limit uint32) *streamv1.QueryRequest {
		return &streamv1.QueryRequest{
			Groups: []string{incIndexGroupName},
			Name:   incIndexStreamName,
			TimeRange: &modelv1.TimeRange{
				Begin: timestamppb.New(incBase.Add(-time.Minute)),
				End:   timestamppb.New(incBase.Add(time.Minute)),
			},
			OrderBy: &modelv1.QueryOrder{Sort: sort},
			Criteria: &modelv1.Criteria{
				Exp: &modelv1.Criteria_Le{
					Le: &modelv1.LogicalExpression{
						Op: modelv1.LogicalExpression_LOGICAL_OP_AND,
						Left: &modelv1.Criteria{
							Exp: &modelv1.Criteria_Condition{
								Condition: &modelv1.Condition{
									Name:  "service_id",
									Op:    modelv1.Condition_BINARY_OP_EQ,
									Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: incIndexServiceID}}},
								},
							},
						},
						Right: &modelv1.Criteria{
							Exp: &modelv1.Criteria_Condition{
								Condition: &modelv1.Condition{
									Name:  "duration",
									Op:    modelv1.Condition_BINARY_OP_EQ,
									Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: incIndexMatchDur}}},
								},
							},
						},
					},
				},
			},
			Projection: &modelv1.TagProjection{
				TagFamilies: []*modelv1.TagProjection_TagFamily{
					{Name: "searchable", Tags: []string{"trace_id", "duration"}},
				},
			},
			Limit: limit,
		}
	}

	ginkgo.BeforeAll(func() {
		createIncrementalIndexStream()
		incBase = casesstream.SharedContext.BaseTime
		// Prime the newly created stream's discovery cache outside the query
		// time window so the priming segment is time-disjoint and pruned upfront.
		_ = writeIncrementalIndexRows(incBase.Add(-2*time.Minute), -1, 1)
		// Write 4 separate non-overlapping batches into the SAME entity & segment
		// (one tsTable) and wait for each batch to become visible so every batch
		// lands in its own native index segment inside that single table.
		for b := range incIndexBatches {
			wantAscIDs = append(wantAscIDs, writeIncrementalIndexRows(incBase, b*incIndexRowsBatch, incIndexRowsBatch)...)
			expected := len(wantAscIDs)
			gomega.Eventually(func(innerGm gomega.Gomega) {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				res, err := stream_test_data.CollectStream(ctx, innerGm, casesstream.SharedContext.Connection, &streamv1.StreamQueryRequest{
					Query: buildQuery(modelv1.Sort_SORT_ASC, uint32(expected+10)),
				})
				innerGm.Expect(err).NotTo(gomega.HaveOccurred())
				innerGm.Expect(res.Rows).To(gomega.HaveLen(expected))
			}, flags.EventuallyTimeout).Should(gomega.Succeed())
		}
	})

	ginkgo.It("delivers client data chunks before releasing later posting runs in the same table", func() {
		wantDescIDs := make([]string, len(wantAscIDs))
		for i := range wantAscIDs {
			wantDescIDs[i] = wantAscIDs[len(wantAscIDs)-1-i]
		}

		for _, tc := range []struct {
			name    string
			wantIDs []string
			sort    modelv1.Sort
		}{
			{name: "asc", sort: modelv1.Sort_SORT_ASC, wantIDs: wantAscIDs},
			{name: "desc", sort: modelv1.Sort_SORT_DESC, wantIDs: wantDescIDs},
		} {
			barrier := installStandalonePostingBarrier()
			defer barrier.cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			client := streamv1.NewStreamServiceClient(casesstream.SharedContext.Connection)
			stream, err := client.StreamQuery(ctx, &streamv1.StreamQueryRequest{
				Query:   buildQuery(tc.sort, uint32(len(tc.wantIDs)+100)),
				Options: &modelv1.StreamOptions{MaxChunkRows: 32},
			})
			gomega.Expect(err).NotTo(gomega.HaveOccurred(), tc.name)

			// First event is the header; second event must be a client data chunk
			// arriving while later index matches in the SAME table stay blocked.
			headerEv, err := stream.Recv()
			gomega.Expect(err).NotTo(gomega.HaveOccurred(), tc.name)
			gomega.Expect(headerEv.GetHeader()).NotTo(gomega.BeNil(), tc.name)

			firstChunkEv, err := stream.Recv()
			gomega.Expect(err).NotTo(gomega.HaveOccurred(), tc.name)
			gomega.Expect(firstChunkEv.GetChunk()).NotTo(gomega.BeNil(), tc.name)
			gomega.Expect(firstChunkEv.GetChunk().GetElements()).NotTo(gomega.BeEmpty(), tc.name)
			gomega.Expect(barrier.loaded.Load()).To(gomega.BeZero(), "%s: later same-table posting runs must not load before first client chunk", tc.name)

			var gotIDs []string
			for _, el := range firstChunkEv.GetChunk().GetElements() {
				gotIDs = append(gotIDs, elementTraceID(el))
			}

			// Release the barrier and drain the remaining chunks to completion.
			barrier.release()
			var completion modelv1.StreamCompletion
			for {
				ev, recvErr := stream.Recv()
				if errors.Is(recvErr, io.EOF) {
					break
				}
				gomega.Expect(recvErr).NotTo(gomega.HaveOccurred(), tc.name)
				if ch := ev.GetChunk(); ch != nil {
					for _, el := range ch.GetElements() {
						gotIDs = append(gotIDs, elementTraceID(el))
					}
				}
				if tr := ev.GetTrailer(); tr != nil {
					completion = tr.GetCompletion()
				}
			}
			cancel()
			barrier.cleanup()

			gomega.Expect(completion).To(gomega.Equal(modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED), tc.name)
			gomega.Expect(barrier.loaded.Load()).To(gomega.BeNumerically(">", 0), "%s: remaining posting runs in the same table must cross the barrier", tc.name)
			gomega.Expect(gotIDs).To(gomega.Equal(tc.wantIDs), tc.name)
		}
	})

	ginkgo.It("stops same-table index work on LIMIT and client cancellation", func() {
		// LIMIT: receives 32 elements and LIMIT_REACHED trailer while later
		// same-segment posting runs stay permanently blocked behind the barrier.
		func() {
			barrier := installStandalonePostingBarrier()
			defer barrier.cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			res, err := stream_test_data.CollectStream(ctx, gomega.Default, casesstream.SharedContext.Connection, &streamv1.StreamQueryRequest{
				Query:   buildQuery(modelv1.Sort_SORT_ASC, 32),
				Options: &modelv1.StreamOptions{MaxChunkRows: 16},
			})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(res.Rows).To(gomega.HaveLen(32))
			limitIDs := make([]string, len(res.Rows))
			for i, el := range res.Rows {
				limitIDs[i] = elementTraceID(el)
			}
			gomega.Expect(limitIDs).To(gomega.Equal(wantAscIDs[:32]))
			gomega.Expect(res.Trailer.GetCompletion()).To(gomega.Equal(modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED))
			gomega.Expect(barrier.entered.Load()).To(gomega.BeZero(), "LIMIT must stop before reaching blocked same-table posting runs")
			gomega.Expect(barrier.loaded.Load()).To(gomega.BeZero(), "LIMIT must not load blocked same-table posting runs")
		}()

		// Client cancellation: cancel after the first chunk while later
		// same-segment posting runs stay blocked behind the barrier.
		func() {
			barrier := installStandalonePostingBarrier()
			defer barrier.cleanup()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			client := streamv1.NewStreamServiceClient(casesstream.SharedContext.Connection)
			stream, err := client.StreamQuery(ctx, &streamv1.StreamQueryRequest{
				Query:   buildQuery(modelv1.Sort_SORT_DESC, uint32(len(wantAscIDs)+100)),
				Options: &modelv1.StreamOptions{MaxChunkRows: 32},
			})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())

			headerEv, err := stream.Recv()
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(headerEv.GetHeader()).NotTo(gomega.BeNil())

			chunkEv, err := stream.Recv()
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(chunkEv.GetChunk().GetElements()).NotTo(gomega.BeEmpty())
			gomega.Expect(barrier.loaded.Load()).To(gomega.BeZero())

			cancel()
			for {
				_, recvErr := stream.Recv()
				if recvErr != nil {
					gomega.Expect(status.Code(recvErr)).To(gomega.Equal(codes.Canceled))
					break
				}
			}
			// Even if the server buffered the first page's chunks into the HTTP/2 send
			// window and parked at the next posting run before cancel arrived, cancel must
			// abort before loading any blocked posting run or advancing further.
			gomega.Expect(barrier.loaded.Load()).To(gomega.BeZero(), "client cancellation must stop before loading blocked same-table posting runs")
			gomega.Expect(barrier.entered.Load()).To(gomega.BeNumerically("<=", 1), "client cancellation must not advance past the first blocked posting run")
		}()
	})
})
