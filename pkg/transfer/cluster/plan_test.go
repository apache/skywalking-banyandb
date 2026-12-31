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

package cluster

import (
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
)

func TestMergeShardPieces_AddsContinuationsToTheShard(t *testing.T) {
	merged := mergeShardPieces([]*transferv1.ShardStat{
		{ShardId: 3, Parts: []*transferv1.PartStat{{Id: 5}}},
		{
			ShardId: 1, MinTimestamp: 10, MaxTimestamp: 20, PartsCount: 3, TotalCount: 30, EstimatedCompressedBytes: 7, EstimatedUncompressedBytes: 9,
			Parts: []*transferv1.PartStat{{Id: 1}},
		},
		{ShardId: 3, MinTimestamp: 1, MaxTimestamp: 2, PartsCount: 1, TotalCount: 4, Parts: []*transferv1.PartStat{{Id: 6}}},
		{ShardId: 1, Parts: []*transferv1.PartStat{{Id: 2}, {Id: 3}}},
	})
	want := []*transferv1.ShardStat{
		{
			ShardId: 1, MinTimestamp: 10, MaxTimestamp: 20, PartsCount: 3, TotalCount: 30, EstimatedCompressedBytes: 7, EstimatedUncompressedBytes: 9,
			Parts: []*transferv1.PartStat{{Id: 1}, {Id: 2}, {Id: 3}},
		},
		{ShardId: 3, MinTimestamp: 1, MaxTimestamp: 2, PartsCount: 1, TotalCount: 4, Parts: []*transferv1.PartStat{{Id: 5}, {Id: 6}}},
	}
	if len(merged) != len(want) {
		t.Fatalf("want %d shards, got %d", len(want), len(merged))
	}
	for i := range want {
		if !proto.Equal(merged[i], want[i]) {
			t.Fatalf("shard %d: got %v, want %v", i, merged[i], want[i])
		}
	}
}

// planFrames is a Plan stream that sends its frames.
type planFrames struct {
	grpc.ClientStream
	frames []*transferv1.PlanResponse
}

func (p *planFrames) Recv() (*transferv1.PlanResponse, error) {
	if len(p.frames) == 0 {
		return nil, io.EOF
	}
	next := p.frames[0]
	p.frames = p.frames[1:]
	return next, nil
}

func TestCollectPlanFramesWithin_CountsEveryFrameOfEveryNode(t *testing.T) {
	unit := func(node string, shard uint32) *transferv1.PlanResponse {
		return &transferv1.PlanResponse{Frame: &transferv1.PlanResponse_Units{Units: &transferv1.UnitFrame{
			NodeId: node, Units: []*transferv1.UnitInventory{{Kind: &transferv1.UnitInventory_Segment{Segment: &transferv1.SegmentInventory{
				Unit:   &transferv1.SegmentUnit{Group: "g", SegmentSuffix: "20261222", ShardIds: []uint32{shard}},
				Shards: []*transferv1.ShardStat{{ShardId: shard, PartsCount: 1}},
			}}}},
		}}}
	}
	// The plan of node a is split over three frames, which must not start the count again.
	frames := func() []*transferv1.PlanResponse {
		return []*transferv1.PlanResponse{unit("a", 1), unit("a", 2), unit("a", 3), unit("b", 1), {Frame: &transferv1.PlanResponse_Summary{
			Summary: &transferv1.PlanSummary{AnsweredNodes: []string{"a", "b"}},
		}}}
	}
	var total, last uint64
	for _, f := range frames() {
		last = uint64(proto.Size(f))
		total += last
	}
	for limit, fits := range map[uint64]bool{total + 1: true, total: true, total - 1: false, total - last - 1: false, 1: false} {
		size := allowance.New("the plan", limit)
		res, err := CollectPlanFramesWithin(&planFrames{frames: frames()}, size)
		if size.Used() > limit {
			t.Fatalf("limit %d: %d bytes kept", limit, size.Used())
		}
		var exceeded *allowance.ExceededError
		if fits && (err != nil || len(res.Frames) != 2) {
			t.Fatalf("limit %d: %v %v", limit, res, err)
		}
		if !fits && !errors.As(err, &exceeded) {
			t.Fatalf("limit %d: want the limit exceeded, got %v", limit, err)
		}
	}
	if _, err := CollectPlanFrames(&planFrames{frames: frames()}); err != nil {
		t.Fatalf("an ordinary export has no limit: %v", err)
	}
}

// The limit on the plan counts the node id of a frame once, so the merge must not copy it for
// each unit of the frame.
func TestMergeSegmentPieces_DoesNotCopyTheNodeIDForEachUnit(t *testing.T) {
	const units = 400
	frame := &transferv1.UnitFrame{NodeId: strings.Repeat("n", 256<<10)}
	for i := range units {
		frame.Units = append(frame.Units, &transferv1.UnitInventory{Kind: &transferv1.UnitInventory_Segment{Segment: &transferv1.SegmentInventory{
			Unit: &transferv1.SegmentUnit{Catalog: commonv1.Catalog_CATALOG_STREAM, Group: "g", SegmentSuffix: fmt.Sprintf("%08d", i)},
		}}})
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	kept := mergeSegmentPieces([]*transferv1.UnitFrame{frame})
	runtime.ReadMemStats(&after)
	if len(kept) != 1 || len(kept[0].GetUnits()) != units {
		t.Fatalf("every segment stays a unit of its own, got %d frames", len(kept))
	}
	if allocated, limit := after.TotalAlloc-before.TotalAlloc, uint64(4*len(frame.GetNodeId())); allocated > limit {
		t.Fatalf("merging %d units allocated %d bytes, more than %d: the node id is copied for the units", units, allocated, limit)
	}
}
