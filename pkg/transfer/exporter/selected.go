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
	"cmp"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
)

// unknownStart is the earliest row of a unit when nothing tells it: before any time range.
const unknownStart = math.MinInt64

// selectedUnit is a unit that may hold rows of a selection.
type selectedUnit struct {
	job  *nodeJob
	unit *plannedUnit
	// result is what the node reported of the unit, nil while the unit was not read.
	result *transferv1.SelectionResult
	// segmentStart orders the reading: the start of the segment in the time zone of its node.
	segmentStart int64
	// earliest is a time no row of the unit is before, unknownStart when the time zone of the
	// node is not known.
	earliest int64
}

// selectUnits returns the units of jobs that may hold rows of sel, in the order they are read:
// segments by their start and, within one, the nodes by id. Reading by time rather than by node
// makes what a limit leaves room for reach as far as possible into the time range on every node.
// timezones maps the data nodes to their time zones.
func selectUnits(jobs []*nodeJob, sel *transferv1.Selection, timezones map[string]string) ([]selectedUnit, error) {
	var out []selectedUnit
	for _, job := range jobs {
		loc := transfer.LoadLocation(timezones[job.nodeID])
		for _, u := range job.units {
			if u.catalog() != commonv1.Catalog_CATALOG_STREAM || u.group() != sel.GetGroup() {
				return nil, exitcode.Exit(exitcode.ExitRuntime, "plan: node %s reported unit %s, which the selection of stream group %s did not ask for",
					job.nodeID, u.label(), sel.GetGroup())
			}
			if !mayHoldRows(u.segment, sel) {
				continue
			}
			su, err := newSelectedUnit(job, u, loc)
			if err != nil {
				return nil, err
			}
			out = append(out, su)
		}
	}
	slices.SortFunc(out, func(a, b selectedUnit) int {
		return cmp.Or(
			cmp.Compare(a.segmentStart, b.segmentStart),
			cmp.Compare(a.job.nodeID, b.job.nodeID),
			cmp.Compare(a.unit.segment.GetUnit().GetSegmentSuffix(), b.unit.segment.GetUnit().GetSegmentSuffix()),
		)
	})
	return out, nil
}

// mayHoldRows reports whether a shard of the unit may hold a row in the time range of sel. Only
// timestamps the plan states exclude a shard: one without them may hold anything. A unit without
// shards has no part on disk, so it holds no row.
func mayHoldRows(inv *transferv1.SegmentInventory, sel *transferv1.Selection) bool {
	stats := make(map[uint32]*transferv1.ShardStat, len(inv.GetShards()))
	for _, st := range inv.GetShards() {
		stats[st.GetShardId()] = st
	}
	return slices.ContainsFunc(inv.GetUnit().GetShardIds(), func(id uint32) bool {
		st := stats[id]
		if st.GetMinTimestamp() == 0 || st.GetMaxTimestamp() < st.GetMinTimestamp() {
			return true
		}
		return st.GetMaxTimestamp() >= sel.GetBegin() && st.GetMinTimestamp() < sel.GetEnd()
	})
}

// newSelectedUnit finds when the segment of u starts in loc, the time zone of its node, nil when
// that is not known. The plan may state an earlier row, as when the time zone of the node was
// changed since the segment was created.
func newSelectedUnit(job *nodeJob, u *plannedUnit, loc *time.Location) (selectedUnit, error) {
	suffix := u.segment.GetUnit().GetSegmentSuffix()
	interval := commonv1.IntervalRule_UNIT_DAY
	if len(suffix) == len("YYYYMMDDHH") {
		interval = commonv1.IntervalRule_UNIT_HOUR
	}
	known := loc != nil
	if !known {
		loc = time.UTC // good enough for the order of the reading
	}
	start, err := transfer.ParseSegmentSuffix(suffix, interval, loc)
	if err != nil {
		return selectedUnit{}, exitcode.Exit(exitcode.ExitRuntime, "plan: node %s unit %s: %w", job.nodeID, u.label(), err)
	}
	su := selectedUnit{job: job, unit: u, segmentStart: start.UnixNano(), earliest: unknownStart}
	if !known {
		return su, nil
	}
	su.earliest = su.segmentStart
	for _, st := range u.segment.GetShards() {
		if ts := st.GetMinTimestamp(); ts != 0 {
			su.earliest = min(su.earliest, ts)
		}
	}
	return su, nil
}

// checkConfirmed checks that ready confirms exactly the selection and the limits of init. A node
// that predates them ignores them, answers an empty ready and would send every row.
func checkConfirmed(init *transferv1.ExportRequest_Init, ready *transferv1.Ready) error {
	want := &transferv1.Ready{Selection: init.GetSelection(), MaxRows: init.MaxRows, MaxTotalBytes: init.MaxTotalBytes}
	if proto.Equal(ready, want) {
		return nil
	}
	if proto.Equal(ready, &transferv1.Ready{}) {
		return exitcode.Exit(exitcode.ExitRuntime, "node %s cannot select rows or limit an export: it runs an older version; no data was read from it",
			init.GetTargetNode())
	}
	return exitcode.Exit(exitcode.ExitRuntime, "node %s confirmed another selection or other limits than it was asked for; no data was read from it",
		init.GetTargetNode())
}
