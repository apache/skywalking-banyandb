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

package exporter

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/cluster"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
)

const logGroup = "_monitoring_log"

// at is a time of 22 December 2026, or of the day before with a negative hour, in UTC.
func at(hour, minute int) int64 {
	return time.Date(2026, 12, 22, hour, minute, 0, 0, time.UTC).UnixNano()
}

func strValue(s string) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: s}}}
}

// logSelection is the window [10:00, 10:05) for two producers.
func logSelection() *transferv1.Selection {
	return &transferv1.Selection{
		Begin: at(10, 0), End: at(10, 5), Group: logGroup, Stream: "log",
		Tuples: []*transferv1.EntityTuple{
			{Values: []*modelv1.TagValue{strValue("data-a"), strValue("error")}},
			{Values: []*modelv1.TagValue{strValue("liaison-1"), strValue("error")}},
		},
	}
}

// logUnit is a unit of the log group whose shards have the given first and last times.
func logUnit(suffix string, shards ...[2]int64) *plannedUnit {
	inv := &transferv1.SegmentInventory{Unit: &transferv1.SegmentUnit{
		Catalog: commonv1.Catalog_CATALOG_STREAM, Group: logGroup, SegmentSuffix: suffix,
	}}
	for i, s := range shards {
		inv.Unit.ShardIds = append(inv.Unit.ShardIds, uint32(i))
		inv.Shards = append(inv.Shards, &transferv1.ShardStat{ShardId: uint32(i), MinTimestamp: s[0], MaxTimestamp: s[1], PartsCount: 1, TotalCount: 1})
	}
	return &plannedUnit{segment: inv}
}

func TestMayHoldRows(t *testing.T) {
	noStat := logUnit("20261222", [2]int64{at(1, 0), at(2, 0)})
	noStat.segment.Unit.ShardIds = append(noStat.segment.Unit.ShardIds, 7)
	for _, tc := range []struct {
		unit *plannedUnit
		name string
		want bool
	}{
		{name: "around the window", unit: logUnit("20261222", [2]int64{at(0, 0), at(23, 0)}), want: true},
		{name: "the last row is at the begin", unit: logUnit("20261222", [2]int64{at(9, 0), at(10, 0)}), want: true},
		{name: "the last row is just before the begin", unit: logUnit("20261222", [2]int64{at(9, 0), at(10, 0) - 1})},
		{name: "the first row is at the end", unit: logUnit("20261222", [2]int64{at(10, 5), at(11, 0)})},
		{name: "the first row is just before the end", unit: logUnit("20261222", [2]int64{at(10, 5) - 1, at(11, 0)}), want: true},
		{name: "one shard of two is outside", unit: logUnit("20261222", [2]int64{at(1, 0), at(2, 0)}, [2]int64{at(10, 1), at(10, 2)}), want: true},
		{name: "every shard is outside", unit: logUnit("20261222", [2]int64{at(1, 0), at(2, 0)}, [2]int64{at(11, 0), at(12, 0)})},
		{name: "a shard without timestamps", unit: logUnit("20261222", [2]int64{0, 0}), want: true},
		{name: "a shard the plan has no statistics of", unit: noStat, want: true},
		{name: "no shard on disk", unit: logUnit("20261222")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, mayHoldRows(tc.unit.segment, logSelection()))
		})
	}
}

// A segment whose inventory came in several frames is judged by all of its pieces: here only the
// second one, which also holds the rest of shard 0, reaches into the window.
func TestSelectUnits_JoinedInventory(t *testing.T) {
	first, second := logUnit("20261222", [2]int64{at(1, 0), at(2, 0)}), logUnit("20261222", [2]int64{0, 0}, [2]int64{at(10, 1), at(10, 2)})
	frame := func(u *plannedUnit) *transferv1.PlanResponse {
		return &transferv1.PlanResponse{Frame: &transferv1.PlanResponse_Units{Units: &transferv1.UnitFrame{
			NodeId: nodeA, Units: []*transferv1.UnitInventory{{Kind: &transferv1.UnitInventory_Segment{Segment: u.segment}}},
		}}}
	}
	f := newFakeLiaison()
	f.planFrames = []*transferv1.PlanResponse{frame(first), frame(second)}
	plan, err := cluster.RunPlan(t.Context(), dial(t, serveLiaison(t, f)), nil)
	require.NoError(t, err)
	jobs, err := buildJobs(plan)
	require.NoError(t, err)
	units, err := selectUnits(jobs, logSelection(), map[string]string{nodeA: "UTC"})
	require.NoError(t, err)
	require.Len(t, units, 1)
	require.Equal(t, []uint32{0, 1}, units[0].unit.shardIDs())
}

func TestSelectUnits_OrderAndEarliest(t *testing.T) {
	sel := logSelection()
	sel.Begin, sel.End = at(-48, 0), at(48, 0)
	inWindow := [2]int64{at(10, 0), at(10, 1)}
	type read struct {
		node, suffix string
		earliest     int64
	}
	for _, tc := range []struct {
		name  string
		zones map[string]string
		jobs  []*nodeJob
		want  []read
	}{
		{
			name:  "segment by segment, nodes by id",
			zones: map[string]string{nodeA: "UTC", nodeB: "UTC"},
			jobs: []*nodeJob{
				{nodeID: nodeB, units: []*plannedUnit{logUnit("20261222", inWindow), logUnit("20261221", inWindow)}},
				{nodeID: nodeA, units: []*plannedUnit{logUnit("20261222", inWindow), logUnit("20261221", inWindow)}},
			},
			want: []read{{nodeA, "20261221", at(-24, 0)}, {nodeB, "20261221", at(-24, 0)}, {nodeA, "20261222", at(0, 0)}, {nodeB, "20261222", at(0, 0)}},
		},
		{
			// 22 December starts at 18:30 UTC of the day before in Colombo and at 05:00 UTC in New York.
			name:  "the same suffix in two time zones",
			zones: map[string]string{nodeA: "America/New_York", nodeB: "Asia/Colombo"},
			jobs: []*nodeJob{
				{nodeID: nodeA, units: []*plannedUnit{logUnit("20261222", inWindow)}},
				{nodeID: nodeB, units: []*plannedUnit{logUnit("20261222", inWindow)}},
			},
			want: []read{{nodeB, "20261222", at(-6, 30)}, {nodeA, "20261222", at(5, 0)}},
		},
		{
			name:  "hour segments",
			zones: map[string]string{nodeA: "UTC"},
			jobs:  []*nodeJob{{nodeID: nodeA, units: []*plannedUnit{logUnit("2026122210", inWindow), logUnit("2026122209", inWindow)}}},
			want:  []read{{nodeA, "2026122209", at(9, 0)}, {nodeA, "2026122210", at(10, 0)}},
		},
		{
			name:  "no usable time zone",
			zones: map[string]string{nodeB: "Mars/Olympus"},
			jobs: []*nodeJob{
				{nodeID: nodeA, units: []*plannedUnit{logUnit("20261222", inWindow)}},
				{nodeID: nodeB, units: []*plannedUnit{logUnit("20261221", inWindow)}},
			},
			want: []read{{nodeB, "20261221", unknownStart}, {nodeA, "20261222", unknownStart}},
		},
		{
			name:  "a row before the start of its segment",
			zones: map[string]string{nodeA: "UTC"},
			jobs:  []*nodeJob{{nodeID: nodeA, units: []*plannedUnit{logUnit("20261222", inWindow, [2]int64{at(-1, 0), at(3, 0)}, [2]int64{0, 0})}}},
			want:  []read{{nodeA, "20261222", at(-1, 0)}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			units, err := selectUnits(tc.jobs, sel, tc.zones)
			require.NoError(t, err)
			var got []read
			for _, u := range units {
				got = append(got, read{u.job.nodeID, u.unit.segment.GetUnit().GetSegmentSuffix(), u.earliest})
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func TestSelectUnits_RefusesWhatWasNotAskedFor(t *testing.T) {
	for name, change := range map[string]func(*transferv1.SegmentUnit){
		"another group":   func(u *transferv1.SegmentUnit) { u.Group = "sw_record" },
		"another catalog": func(u *transferv1.SegmentUnit) { u.Catalog = commonv1.Catalog_CATALOG_TRACE },
		"a bad suffix":    func(u *transferv1.SegmentUnit) { u.SegmentSuffix = "20261399" },
	} {
		u := logUnit("20261222", [2]int64{at(10, 0), at(10, 1)})
		change(u.segment.Unit)
		_, err := selectUnits([]*nodeJob{{nodeID: nodeA, units: []*plannedUnit{u}}}, logSelection(), nil)
		require.Error(t, err, name)
		require.Equal(t, exitcode.ExitRuntime, exitcode.For(err), name)
	}
}

func TestCheckConfirmed(t *testing.T) {
	init := &transferv1.ExportRequest_Init{TargetNode: nodeA, Selection: logSelection(), MaxRows: proto.Uint64(100), MaxTotalBytes: proto.Uint64(4096)}
	for _, tc := range []struct {
		change func(*transferv1.Ready)
		name   string
		says   string
	}{
		{name: "the same", change: func(*transferv1.Ready) {}},
		{name: "an older node", says: "older version", change: func(r *transferv1.Ready) { proto.Reset(r) }},
		{name: "no selection", says: "confirmed another", change: func(r *transferv1.Ready) { r.Selection = nil }},
		{name: "a smaller range", says: "confirmed another", change: func(r *transferv1.Ready) { r.Selection.Begin++ }},
		{name: "another stream", says: "confirmed another", change: func(r *transferv1.Ready) { r.Selection.Stream = "event" }},
		{name: "a missing tuple", says: "confirmed another", change: func(r *transferv1.Ready) { r.Selection.Tuples = r.Selection.Tuples[:1] }},
		{name: "the tuples in another order", says: "confirmed another", change: func(r *transferv1.Ready) {
			r.Selection.Tuples[0], r.Selection.Tuples[1] = r.Selection.Tuples[1], r.Selection.Tuples[0]
		}},
		{name: "another row limit", says: "confirmed another", change: func(r *transferv1.Ready) { r.MaxRows = proto.Uint64(101) }},
		{name: "no byte limit", says: "confirmed another", change: func(r *transferv1.Ready) { r.MaxTotalBytes = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready := &transferv1.Ready{Selection: logSelection(), MaxRows: proto.Uint64(100), MaxTotalBytes: proto.Uint64(4096)}
			tc.change(ready)
			err := checkConfirmed(init, ready)
			if tc.says == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.says)
			require.ErrorContains(t, err, nodeA)
			require.Equal(t, exitcode.ExitRuntime, exitcode.For(err))
		})
	}
	// A limit that is absent is not a limit of zero.
	noLimit := &transferv1.ExportRequest_Init{TargetNode: nodeA, Selection: logSelection()}
	require.NoError(t, checkConfirmed(noLimit, &transferv1.Ready{Selection: logSelection()}))
	require.Error(t, checkConfirmed(noLimit, &transferv1.Ready{Selection: logSelection(), MaxRows: proto.Uint64(0)}))
}
