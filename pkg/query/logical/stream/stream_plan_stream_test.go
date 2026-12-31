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

package stream

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	streamframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream/frame"
)

type recordingScatterContext struct {
	lastPayload any
	lastTopic   bus.Topic
	fakeDistributedContext
}

func (r *recordingScatterContext) Scatter(ctx context.Context, topic bus.Topic, msg bus.Message, opts bus.ScatterOptions) ([]bus.NodeStream, error) {
	r.lastTopic = topic
	r.lastPayload = msg.Data()
	return r.fakeDistributedContext.Scatter(ctx, topic, msg, opts)
}

type barrierNodeStream struct {
	nextFn func(context.Context, int) (bus.Message, error)
	name   string
	calls  int
	closed atomic.Bool
}

func (b *barrierNodeStream) Node() string { return b.name }

func (*barrierNodeStream) Stage() int { return 0 }

func (b *barrierNodeStream) Next(ctx context.Context) (bus.Message, error) {
	idx := b.calls
	b.calls++
	return b.nextFn(ctx, idx)
}

func (b *barrierNodeStream) Close() { b.closed.Store(true) }

type customScatterContext struct {
	streams []bus.NodeStream
}

func (c *customScatterContext) Broadcast(time.Duration, bus.Topic, bus.Message) ([]bus.Future, error) {
	return nil, errors.New("not used")
}

func (c *customScatterContext) Scatter(context.Context, bus.Topic, bus.Message, bus.ScatterOptions) ([]bus.NodeStream, error) {
	return c.streams, nil
}

func (c *customScatterContext) TimeRange() *modelv1.TimeRange {
	return &modelv1.TimeRange{Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(10, 0))}
}

func (c *customScatterContext) NodeSelectors() map[string][]string { return nil }

func streamCollect(ctx context.Context, plan *distributedPlan, dctx executor.DistributedExecutionContext,
	dedupWindow *modelv1.StreamDeduplicationWindow,
) ([]*streamv1.Element, error) {
	var out []*streamv1.Element
	err := plan.ExecuteStream(executor.WithDistributedExecutionContext(ctx, dctx), dedupWindow, func(res executor.StreamElementResult) error {
		out = append(out, res.Elements...)
		return nil
	})
	return out, err
}

func TestDistributedPlanExecuteStream_EmitsBeforeTrailingChunkAndStopsOnLimit(t *testing.T) {
	t.Run("emits first element before trailing chunk arrives", func(t *testing.T) {
		releaseTrailing := make(chan struct{})
		firstEmitted := make(chan struct{})
		nodeA := &barrierNodeStream{
			name: "node-a",
			nextFn: func(_ context.Context, call int) (bus.Message, error) {
				switch call {
				case 0:
					return bus.NewMessageWithNode(1, "node-a", &streamv1.QueryResponse{
						Elements: []*streamv1.Element{scatterElement(10, 1)},
					}), nil
				case 1:
					<-releaseTrailing
					return bus.NewMessageWithNode(1, "node-a", &streamv1.QueryResponse{
						Elements: []*streamv1.Element{scatterElement(30, 3)},
					}), nil
				default:
					return bus.Message{}, io.EOF
				}
			},
		}
		nodeB := &barrierNodeStream{
			name: "node-b",
			nextFn: func(_ context.Context, call int) (bus.Message, error) {
				if call == 0 {
					return bus.NewMessageWithNode(1, "node-b", &streamv1.QueryResponse{
						Elements: []*streamv1.Element{scatterElement(20, 2)},
					}), nil
				}
				return bus.Message{}, io.EOF
			},
		}
		plan := newScatterTestPlan()
		plan.limit = 3
		var got []string
		done := make(chan error, 1)
		go func() {
			done <- plan.ExecuteStream(executor.WithDistributedExecutionContext(context.Background(), &customScatterContext{
				streams: []bus.NodeStream{nodeA, nodeB},
			}), nil, func(res executor.StreamElementResult) error {
				for _, el := range res.Elements {
					got = append(got, el.GetElementId())
				}
				if len(got) == 1 {
					close(firstEmitted)
				}
				return nil
			})
		}()
		select {
		case <-firstEmitted:
		case <-time.After(5 * time.Second):
			t.Fatal("first element was not emitted before trailing chunk arrived")
		}
		close(releaseTrailing)
		require.NoError(t, <-done)
		require.Equal(t, []string{hexElementID(1), hexElementID(2), hexElementID(3)}, got)
		require.True(t, nodeA.closed.Load())
		require.True(t, nodeB.closed.Load())
	})

	t.Run("batches ready elements from decoded chunks into one emit", func(t *testing.T) {
		nodeA := &fakeNodeStream{name: "a", chunks: []any{&streamv1.QueryResponse{
			Elements: []*streamv1.Element{scatterElement(10, 1), scatterElement(30, 3), scatterElement(50, 5)},
		}}}
		nodeB := &fakeNodeStream{name: "b", chunks: []any{&streamv1.QueryResponse{
			Elements: []*streamv1.Element{scatterElement(20, 2), scatterElement(40, 4)},
		}}}
		plan := newScatterTestPlan()
		plan.limit = 10
		var batches int
		var got []string
		err := plan.ExecuteStream(executor.WithDistributedExecutionContext(context.Background(), &fakeDistributedContext{
			streams: []*fakeNodeStream{nodeA, nodeB},
		}), nil, func(res executor.StreamElementResult) error {
			batches++
			for _, el := range res.Elements {
				got = append(got, el.GetElementId())
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, []string{hexElementID(1), hexElementID(2), hexElementID(3), hexElementID(4), hexElementID(5)}, got)
		require.Less(t, batches, len(got), "in-memory merged elements should batch before the next node fetch")
	})

	t.Run("early limit stops blocked sibling scan", func(t *testing.T) {
		nodeA := &fakeNodeStream{name: "a", chunks: oneElementPerChunk([]*streamv1.Element{
			scatterElement(10, 1), scatterElement(20, 2),
		})}
		nodeB := &fakeNodeStream{name: "b", chunks: oneElementPerChunk([]*streamv1.Element{
			scatterElement(15, 3),
		}), block: true}
		plan := newScatterTestPlan()
		plan.limit = 2
		elems, err := streamCollect(context.Background(), plan, &fakeDistributedContext{streams: []*fakeNodeStream{nodeA, nodeB}}, nil)
		require.NoError(t, err)
		require.Len(t, elems, 2)
		require.True(t, nodeA.closed.Load())
		require.True(t, nodeB.closed.Load())
	})
}

func TestDistributedPlanExecuteStream_PanicAndErrors(t *testing.T) {
	t.Run("recovers panic in readHeads and cancels sibling", func(t *testing.T) {
		canceled := make(chan struct{})
		panicking := &barrierNodeStream{
			name: "panic-node",
			nextFn: func(context.Context, int) (bus.Message, error) {
				panic("corrupt head")
			},
		}
		slow := &barrierNodeStream{
			name: "slow-node",
			nextFn: func(ctx context.Context, _ int) (bus.Message, error) {
				<-ctx.Done()
				close(canceled)
				return bus.Message{}, ctx.Err()
			},
		}
		plan := newScatterTestPlan()
		_, err := streamCollect(context.Background(), plan, &customScatterContext{
			streams: []bus.NodeStream{panicking, slow},
		}, nil)
		require.ErrorContains(t, err, "panicked")
		select {
		case <-canceled:
		case <-time.After(5 * time.Second):
			t.Fatal("sibling scan was not canceled on panic")
		}
		require.True(t, panicking.closed.Load())
		require.True(t, slow.closed.Load())
	})

	t.Run("mid-stream node error after first output", func(t *testing.T) {
		boom := errors.New("disk read failed")
		nodeA := &fakeNodeStream{
			name:   "a",
			chunks: oneElementPerChunk([]*streamv1.Element{scatterElement(10, 1)}),
			err:    boom,
		}
		nodeB := &fakeNodeStream{
			name:   "b",
			chunks: oneElementPerChunk([]*streamv1.Element{scatterElement(20, 2)}),
		}
		plan := newScatterTestPlan()
		var emitted int
		err := plan.ExecuteStream(executor.WithDistributedExecutionContext(context.Background(), &fakeDistributedContext{
			streams: []*fakeNodeStream{nodeA, nodeB},
		}), nil, func(res executor.StreamElementResult) error {
			emitted += len(res.Elements)
			return nil
		})
		require.ErrorIs(t, err, boom)
		require.Equal(t, 1, emitted)
	})

	t.Run("rejects non-monotonic sort order per node", func(t *testing.T) {
		// Within-chunk out of order.
		nodeWithin := &fakeNodeStream{
			name: "within",
			chunks: []any{&streamv1.QueryResponse{
				Elements: []*streamv1.Element{scatterElement(20, 1), scatterElement(10, 2)},
			}},
		}
		plan := newScatterTestPlan()
		_, err := streamCollect(context.Background(), plan, &fakeDistributedContext{streams: []*fakeNodeStream{nodeWithin}}, nil)
		require.ErrorContains(t, err, "out of order")

		// Cross-chunk out of order.
		nodeAcross := &fakeNodeStream{
			name: "across",
			chunks: oneElementPerChunk([]*streamv1.Element{
				scatterElement(20, 1), scatterElement(10, 2),
			}),
		}
		_, err = streamCollect(context.Background(), plan, &fakeDistributedContext{streams: []*fakeNodeStream{nodeAcross}}, nil)
		require.ErrorContains(t, err, "out of order")
	})
}

func TestDistributedPlanExecuteStream_WindowDedupAndBypassProof(t *testing.T) {
	t.Run("rejects non-time order window", func(t *testing.T) {
		plan := &distributedPlan{queryTemplate: &streamv1.QueryRequest{Name: "s"}, sortByTime: false}
		_, err := streamCollect(context.Background(), plan, &fakeDistributedContext{}, &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 10})
		require.ErrorIs(t, err, executor.ErrInvalidQuery)
	})

	t.Run("routes window queries to TopicInternalStreamQuery and proves global correctness", func(t *testing.T) {
		// Cross-node proof: nodeA holds ts=10 and ts=55 (would drop ts=55 if nodeA applied W=45 locally),
		// while nodeB holds ts=8. Global merge anchors id=1 at ts=8, so ts=55 (55-8=47 > 45) MUST survive.
		nodeA := &fakeNodeStream{name: "a", chunks: oneElementPerChunk([]*streamv1.Element{
			scatterElement(10, 1),
			scatterElement(55, 1),
		})}
		nodeB := &fakeNodeStream{name: "b", chunks: oneElementPerChunk([]*streamv1.Element{
			scatterElement(8, 1),
		})}
		dctx := &recordingScatterContext{
			fakeDistributedContext: fakeDistributedContext{streams: []*fakeNodeStream{nodeA, nodeB}},
		}
		plan := newScatterTestPlan()
		elems, err := streamCollect(context.Background(), plan, dctx, &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 45})
		require.NoError(t, err)
		require.Equal(t, data.TopicInternalStreamQuery, dctx.lastTopic)
		require.IsType(t, &streamv1.StreamQueryRequest{}, dctx.lastPayload)
		require.Len(t, elems, 2)
		require.Equal(t, int64(8), elems[0].GetTimestamp().AsTime().UnixNano())
		require.Equal(t, int64(55), elems[1].GetTimestamp().AsTime().UnixNano())
	})
}

func TestDistributedPlanExecuteStream_MixedFrameAndProtoAndBudget(t *testing.T) {
	data.SetStreamWireModeRaw(true)
	defer data.SetStreamWireModeRaw(false)
	beforePins := vectorized.OutstandingOwnerPins()

	schema := vstream.BuildStreamBatchSchema([]model.TagProjection{{Family: "fam", Names: []string{"svc"}}}, "", "")
	buildBatch := func(rows []nodeRow, svc string) []byte {
		b := vectorized.NewRecordBatch(schema, len(rows))
		ts := b.Columns[schema.TimestampIndex()].(*vectorized.TypedColumn[int64])
		eid := b.Columns[schema.ElementIDIndex()].(*vectorized.TypedColumn[int64])
		sid := b.Columns[schema.SeriesIDIndex()].(*vectorized.TypedColumn[int64])
		tagIdx, ok := schema.TagIndex("fam", "svc")
		require.True(t, ok)
		tagCol := b.Columns[tagIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
		for _, r := range rows {
			ts.Append(r.ts)
			eid.Append(vstream.ElementIDToColumn(r.elementID))
			sid.Append(vstream.SeriesIDToColumn(0))
			tagCol.Append(&modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: svc}}})
		}
		b.Len = len(rows)
		frame, err := streamframe.Encode(b)
		require.NoError(t, err)
		return frame
	}

	t.Run("mixed native frame and proto lossless upgrade", func(t *testing.T) {
		lease := &windowTestLease{limit: 1 << 20}
		ctx := query.WithBudgetLease(context.Background(), lease)
		frameA := buildBatch([]nodeRow{{ts: 10, elementID: 100}, {ts: 30, elementID: 101}}, "svc-a")
		protoB := &streamv1.QueryResponse{Elements: []*streamv1.Element{
			scatterElement(20, 100), // duplicate of frameA elementID=100!
			scatterElement(40, 200),
		}}
		plan := newScatterTestPlan()
		plan.limit = 10
		elems, err := streamCollect(ctx, plan, &fakeDistributedContext{streams: []*fakeNodeStream{
			{name: "a", chunks: []any{frameA}},
			{name: "b", chunks: []any{protoB}},
		}}, nil)
		require.NoError(t, err)
		require.Equal(t, []string{hexElementID(100), hexElementID(101), hexElementID(200)}, elementIDSeq(elems))
		require.Zero(t, lease.Used())
		require.Equal(t, beforePins, vectorized.OutstandingOwnerPins())
	})

	t.Run("memory budget exhaustion leaks zero pins and zero budget", func(t *testing.T) {
		lease := &windowTestLease{limit: 64}
		ctx := query.WithBudgetLease(context.Background(), lease)
		frameA := buildBatch([]nodeRow{{ts: 10, elementID: 1}, {ts: 20, elementID: 2}}, "very-long-service-name-to-exhaust-64-bytes")
		plan := newScatterTestPlan()
		plan.limit = 10
		_, err := streamCollect(ctx, plan, &fakeDistributedContext{streams: []*fakeNodeStream{
			{name: "a", chunks: []any{frameA}},
		}}, nil)
		require.Error(t, err)
		require.Zero(t, lease.Used())
		require.Equal(t, beforePins, vectorized.OutstandingOwnerPins())
	})
}

func TestDistributedPlanExecuteStream_TraceAndIndexOrder(t *testing.T) {
	plan := &distributedPlan{
		queryTemplate: &streamv1.QueryRequest{Name: "s"},
		sortByTime:    false,
		sortTagSpec:   logical.TagSpec{TagFamilyIdx: 0, TagIdx: 0},
	}
	mkElem := func(id uint64, val int64) *streamv1.Element {
		return &streamv1.Element{
			ElementId: hexElementID(id),
			Timestamp: timestamppb.New(time.Unix(0, val)),
			TagFamilies: []*modelv1.TagFamily{{
				Name: "fam",
				Tags: []*modelv1.Tag{{
					Key:   "score",
					Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: val}}},
				}},
			}},
		}
	}
	nodeA := &fakeNodeStream{name: "a", chunks: []any{&streamv1.QueryResponse{
		Elements: []*streamv1.Element{mkElem(1, 10), mkElem(2, 30)},
		Trace:    &commonv1.Trace{Spans: []*commonv1.Span{{Message: "node-a"}}},
	}}}
	nodeB := &fakeNodeStream{name: "b", chunks: []any{&streamv1.QueryResponse{
		Elements: []*streamv1.Element{mkElem(3, 20)},
	}}}
	tracer, ctx := query.NewTracer(context.Background(), "now")
	elems, err := streamCollect(ctx, plan, &fakeDistributedContext{streams: []*fakeNodeStream{nodeA, nodeB}}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{hexElementID(1), hexElementID(3), hexElementID(2)}, elementIDSeq(elems))
	require.Contains(t, tracer.ToProto().String(), "node-a")
}

func TestDistributedPlanExecuteStream_ProtoChunkNoDoubleCharge(t *testing.T) {
	el := &streamv1.Element{
		ElementId: hexElementID(1),
		Timestamp: timestamppb.New(time.Unix(0, 10)),
		TagFamilies: []*modelv1.TagFamily{{
			Name: "fam",
			Tags: []*modelv1.Tag{{
				Key:   "payload",
				Value: &modelv1.TagValue{Value: &modelv1.TagValue_BinaryData{BinaryData: make([]byte, 2048)}},
			}},
		}},
	}
	elemSize := uint64(proto.Size(el))
	// Exact element size + exact dedup entry bytes (40 B for 1 string entry).
	// Double-charging the live proto element would require > 2*elemSize and fail.
	lease := &windowTestLease{limit: elemSize + streamDedupExactEntryBytes + uint64(len(el.GetElementId()))}
	ctx := query.WithBudgetLease(context.Background(), lease)
	plan := newScatterTestPlan()
	plan.limit = 5

	var observedUsedDuringEmit uint64
	err := plan.ExecuteStream(executor.WithDistributedExecutionContext(ctx, &fakeDistributedContext{
		streams: []*fakeNodeStream{{
			name:   "a",
			chunks: []any{&streamv1.QueryResponse{Elements: []*streamv1.Element{el}}},
		}},
	}), nil, func(res executor.StreamElementResult) error {
		observedUsedDuringEmit = lease.Used()
		require.Len(t, res.Elements, 1)
		require.Equal(t, elemSize, res.Charge.Size())
		return nil
	})
	require.NoError(t, err)
	require.LessOrEqual(t, observedUsedDuringEmit, lease.limit)
	require.Zero(t, lease.Used())
}

func TestDistributedPlanExecuteStream_NegativeTimestampsEpochCrossing(t *testing.T) {
	negTS := func(ns int64, id uint64) *streamv1.Element {
		return &streamv1.Element{
			ElementId: hexElementID(id),
			Timestamp: timestamppb.New(time.Unix(0, ns)),
		}
	}
	collectTS := func(els []*streamv1.Element) []int64 {
		out := make([]int64, len(els))
		for i, el := range els {
			out[i] = el.GetTimestamp().AsTime().UnixNano()
		}
		return out
	}

	for _, desc := range []bool{false, true} {
		name := "asc"
		if desc {
			name = "desc"
		}
		t.Run(name, func(t *testing.T) {
			nodeA := []*streamv1.Element{negTS(-10, 1), negTS(10, 2)}
			nodeB := []*streamv1.Element{negTS(0, 1)}
			if desc {
				nodeA = []*streamv1.Element{negTS(10, 2), negTS(-10, 1)}
			}
			plan := newScatterTestPlan()
			plan.desc = desc

			// Exact dedup across single-node & multi-node epoch crossing (-10, 0, +10).
			single, err := streamCollect(context.Background(), plan, &fakeDistributedContext{
				streams: []*fakeNodeStream{{name: "a", chunks: oneElementPerChunk(nodeA)}},
			}, nil)
			require.NoError(t, err)
			multi, err := streamCollect(context.Background(), plan, &fakeDistributedContext{
				streams: []*fakeNodeStream{
					{name: "a", chunks: oneElementPerChunk(nodeA)},
					{name: "b", chunks: oneElementPerChunk(nodeB)},
				},
			}, nil)
			require.NoError(t, err)
			if desc {
				require.Equal(t, []int64{10, -10}, collectTS(single))
				require.Equal(t, []int64{10, 0}, collectTS(multi))
			} else {
				require.Equal(t, []int64{-10, 10}, collectTS(single))
				require.Equal(t, []int64{-10, 10}, collectTS(multi))
			}

			// Window dedup (W=9ns) retains id=1 at both -10 and 0 (distance 10 > 9).
			win := &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 9}
			winOut, err := streamCollect(context.Background(), plan, &fakeDistributedContext{
				streams: []*fakeNodeStream{
					{name: "a", chunks: oneElementPerChunk(nodeA)},
					{name: "b", chunks: oneElementPerChunk(nodeB)},
				},
			}, win)
			require.NoError(t, err)
			if desc {
				require.Equal(t, []int64{10, 0, -10}, collectTS(winOut))
			} else {
				require.Equal(t, []int64{-10, 0, 10}, collectTS(winOut))
			}
		})
	}
}

func TestStreamMergeTransfersProtoOwnershipBeforeEmit(t *testing.T) {
	ctx := context.Background()
	first, second := scatterElement(1, 1), scatterElement(2, 2)
	row, err := protoRowFromElement(first, true, logical.TagSpec{})
	require.NoError(t, err)
	source := &streamNodeSource{head: row, elements: []*streamv1.Element{first, second}, elementsCharge: uint64(proto.Size(first) + proto.Size(second))}
	merge := &streamStreamMerge{plan: newScatterTestPlan(), maxBatchRows: 1}
	merge.charged.Store(source.elementsCharge)
	merge.emit = func(result executor.StreamElementResult) error {
		require.Same(t, first, result.Elements[0])
		require.Nil(t, source.elements[0], "source must stop retaining the transferred row before its charge can be released")
		require.Nil(t, source.head.element)
		require.Same(t, second, source.elements[1])
		return nil
	}
	require.NoError(t, merge.bufferElement(ctx, source))
}

func TestStreamMergeReservesBeforeMaterializing(t *testing.T) {
	batch := buildNodeBatch(vstream.BuildStreamBatchSchema(nil, "", ""), []nodeRow{{ts: 1, elementID: 1}})
	defer batch.ReleaseOwners()
	plan := newScatterTestPlan()
	built := false
	plan.buildElement = func(*vectorized.RecordBatch, []model.TagProjection, int) (*streamv1.Element, error) {
		built = true
		return scatterElement(1, 1), nil
	}
	lease := &windowTestLease{limit: 1}
	ctx := query.WithBudgetLease(context.Background(), lease)
	merge := &streamStreamMerge{plan: plan, maxBatchRows: 1}
	source := &streamNodeSource{head: frameRowFromBatch(batch, nil, 0, true)}
	require.Error(t, merge.bufferElement(ctx, source))
	require.False(t, built, "memory admission must precede building or cloning the protobuf row")
	require.Zero(t, lease.Used())
}

func TestStreamMergeDropsProtoReferencesOnAdvance(t *testing.T) {
	ctx := context.Background()
	plan := newScatterTestPlan()
	first, second := scatterElement(1, 1), scatterElement(2, 2)
	source := &streamNodeSource{elements: []*streamv1.Element{first, second}, elementsCharge: uint64(proto.Size(first) + proto.Size(second))}
	source.head, _ = protoRowFromElement(first, true, logical.TagSpec{})
	merge := &streamStreamMerge{plan: plan}
	merge.charged.Store(source.elementsCharge)
	// This path also handles rows discarded by offset or deduplication.
	require.NoError(t, merge.advance(ctx, source))
	require.Nil(t, source.elements[0])
	require.Same(t, second, source.head.element)
	source.stream = &barrierNodeStream{name: "a", nextFn: func(context.Context, int) (bus.Message, error) {
		require.Nil(t, source.head, "the last head must be released before waiting on the next node chunk")
		require.Nil(t, source.elements)
		return bus.Message{}, io.EOF
	}}
	require.NoError(t, merge.advance(ctx, source))
	require.Zero(t, merge.charged.Load())
}

func TestStreamMergeMaterializationReservationLifecycle(t *testing.T) {
	for _, failure := range []string{"build", "emit", "success"} {
		t.Run(failure, func(t *testing.T) {
			batch := buildNodeBatch(vstream.BuildStreamBatchSchema(nil, "", ""), []nodeRow{{ts: 1, elementID: 1}})
			defer batch.ReleaseOwners()
			lease := &windowTestLease{limit: 1 << 20}
			ctx := query.WithBudgetLease(context.Background(), lease)
			plan := newScatterTestPlan()
			injected := errors.New("injected failure")
			plan.buildElement = func(*vectorized.RecordBatch, []model.TagProjection, int) (*streamv1.Element, error) {
				require.Positive(t, lease.Used(), "reserve before the first output allocation")
				if failure == "build" {
					return nil, injected
				}
				return scatterElement(1, 1), nil
			}
			merge := &streamStreamMerge{plan: plan, maxBatchRows: 1, emit: func(result executor.StreamElementResult) error {
				require.Equal(t, lease.Used(), result.Charge.Size())
				require.Greater(t, result.Charge.Size(), uint64(proto.Size(result.Elements[0])), "charge Go objects and clone overlap, not just wire bytes")
				if failure == "emit" {
					return injected
				}
				return nil
			}}
			err := merge.bufferElement(ctx, &streamNodeSource{head: frameRowFromBatch(batch, nil, 0, true)})
			if failure == "success" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, injected)
			}
			require.Zero(t, lease.Used())
		})
	}
}

func TestStreamMergeRetainsChargeForBorrowedIndexKey(t *testing.T) {
	key := make([]byte, 4096)
	element := scatterElement(1, 1)
	element.TagFamilies = []*modelv1.TagFamily{{Tags: []*modelv1.Tag{{Value: &modelv1.TagValue{
		Value: &modelv1.TagValue_BinaryData{BinaryData: key},
	}}}}}
	plan := newScatterTestPlan()
	plan.sortByTime = false
	row, err := protoRowFromElement(element, false, logical.TagSpec{})
	require.NoError(t, err)
	size := uint64(proto.Size(element))
	lease := &windowTestLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	require.NoError(t, query.Charge(ctx, size))
	source := &streamNodeSource{head: row, elements: []*streamv1.Element{element}, elementsCharge: size, stream: &fakeNodeStream{name: "a"}}
	merge := &streamStreamMerge{
		plan: plan, sources: []*streamNodeSource{source}, maxBatchRows: 1,
		emit: func(executor.StreamElementResult) error { return nil },
	}
	merge.charged.Store(size)
	require.NoError(t, merge.bufferElement(ctx, source))
	require.Nil(t, source.elements[0])
	require.Equal(t, uint64(cap(key)), lease.Used(), "only the index key remains source-owned after emitting the row")
	merge.close(ctx)
	require.Nil(t, source.head)
	require.Zero(t, lease.Used())
}
