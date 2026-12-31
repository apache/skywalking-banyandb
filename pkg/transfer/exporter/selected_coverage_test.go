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
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
)

// logScope asks for two producers in two levels from 21 December 12:00 to 23 December 00:00 UTC.
func logScope() *NativeLogScope {
	return &NativeLogScope{
		Begin: time.Unix(0, at(-12, 0)), End: time.Unix(0, at(24, 0)), Group: logGroup, Stream: "log",
		Producers: []string{"data-a", "liaison-1"}, Levels: []string{"error", "warn"}, MaxRows: 100, MaxBytes: 4096,
	}
}

func TestNativeLogScope_Selection(t *testing.T) {
	sel := logScope().selection()
	require.Equal(t, at(-12, 0), sel.GetBegin())
	require.Equal(t, at(24, 0), sel.GetEnd())
	require.Equal(t, logGroup, sel.GetGroup())
	require.Equal(t, "log", sel.GetStream())
	var got [][2]string
	for _, tuple := range sel.GetTuples() {
		require.Len(t, tuple.GetValues(), 2)
		got = append(got, [2]string{tuple.GetValues()[0].GetStr().GetValue(), tuple.GetValues()[1].GetStr().GetValue()})
	}
	require.Equal(t, [][2]string{{"data-a", "error"}, {"data-a", "warn"}, {"liaison-1", "error"}, {"liaison-1", "warn"}}, got)
}

func TestNativeLogScope_Check(t *testing.T) {
	producers := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("data-%d", i)
		}
		return out
	}
	full := logScope()
	require.NoError(t, full.check())
	full.Producers = producers(32)
	require.NoError(t, full.check(), "64 combinations")
	for name, change := range map[string]func(*NativeLogScope){
		"no group":                 func(s *NativeLogScope) { s.Group = "" },
		"no stream":                func(s *NativeLogScope) { s.Stream = "" },
		"empty window":             func(s *NativeLogScope) { s.End = s.Begin },
		"no producer":              func(s *NativeLogScope) { s.Producers = nil },
		"no level":                 func(s *NativeLogScope) { s.Levels = nil },
		"33 producers in 2 levels": func(s *NativeLogScope) { s.Producers = producers(33) },
		"no row limit":             func(s *NativeLogScope) { s.MaxRows = 0 },
		"no byte limit":            func(s *NativeLogScope) { s.MaxBytes = 0 },
	} {
		scope := logScope()
		change(scope)
		require.Error(t, scope.check(), name)
	}
}

// A producer or a level given twice makes two equal tuples. Every node refuses those, but only
// after the session exists, so the scope is refused before the cluster is asked.
func TestNativeLogScope_CheckRefusesARepeatedTuple(t *testing.T) {
	scope := logScope()
	scope.Producers = []string{"data-a", "liaison-1", "data-a"}
	require.EqualError(t, scope.check(), `producer "data-a" is given twice`)
	scope = logScope()
	scope.Levels = []string{"error", "error"}
	require.EqualError(t, scope.check(), `level "error" is given twice`)

	f := logFake(exampleNodes())
	r := collectFrom(t, f, func(c *NativeLogCollection, _ *collectionBounds) { c.Scope.Producers = []string{"data-a", "data-a"} })
	requireExit(t, r.err, exitcode.ExitUsage, `producer "data-a" is given twice`)
	require.Zero(t, f.createAttempts, "no session is asked for")
	require.NoDirExists(t, r.c.Output)
}

// A bound that does not fit in Unix nanoseconds would wrap on its way to the nodes: an end in the
// year 9999 becomes a negative number, no unit is selected and the result would be called
// complete.
func TestNativeLogScope_EndBeyondUnixNano(t *testing.T) {
	const says = "a bound of the window is outside the years 1678 to 2261"
	for name, change := range map[string]func(*NativeLogScope){
		"an end in the year 9999":    func(s *NativeLogScope) { s.End = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC) },
		"a start in the year 1600":   func(s *NativeLogScope) { s.Begin = time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC) },
		"an end just past the range": func(s *NativeLogScope) { s.End = time.Unix(0, math.MaxInt64).Add(time.Nanosecond) },
	} {
		scope := logScope()
		change(scope)
		require.EqualError(t, scope.check(), says, name)
	}
	scope := logScope()
	scope.Begin, scope.End = time.Unix(0, math.MinInt64), time.Unix(0, math.MaxInt64)
	require.NoError(t, scope.check(), "the widest window that fits")
	require.Equal(t, int64(math.MaxInt64), scope.selection().GetEnd())
}

// readUnit is a unit of a segment on node whose rows start no earlier than earliest. The tuples
// are data-a error, data-a warn, liaison-1 error and liaison-1 warn.
func readUnit(node, suffix string, earliest int64, res *transferv1.SelectionResult) selectedUnit {
	return selectedUnit{job: &nodeJob{nodeID: node}, unit: logUnit(suffix), earliest: earliest, result: res}
}

func TestNativeLogEntry_Coverage(t *testing.T) {
	rows := func(n ...uint64) *transferv1.SelectionResult { return &transferv1.SelectionResult{TupleRows: n} }
	stopped := func(by transferv1.Limit, n ...uint64) *transferv1.SelectionResult {
		return &transferv1.SelectionResult{TupleRows: n, StoppedBy: by}
	}
	const byRows, byBytes = transferv1.Limit_LIMIT_ROWS, transferv1.Limit_LIMIT_BYTES
	const first, second = "20261221", "20261222"
	const begin, segment22 = "2026-12-21T12:00:00Z", "2026-12-22T00:00:00Z"
	all := rows(1, 1, 1, 1)
	for _, tc := range []struct {
		name       string
		until      string
		stoppedBy  string
		units      []selectedUnit
		incomplete []manifest.IncompleteUnit
	}{
		{name: "every unit was read", units: []selectedUnit{readUnit(nodeA, first, at(-24, 0), all), readUnit(nodeA, second, at(0, 0), all)}},
		{name: "no unit may hold rows"},
		{
			name: "the first segment is complete on node a only", until: begin, stoppedBy: "rows",
			units: []selectedUnit{
				readUnit(nodeA, first, at(-24, 0), all), readUnit(nodeB, first, at(-24, 0), stopped(byRows, 0, 0, 0, 0)),
				readUnit(nodeA, second, at(0, 0), nil),
			},
			incomplete: []manifest.IncompleteUnit{{StorageNode: nodeB, Segment: first, Reason: "limit"}, {StorageNode: nodeA, Segment: second, Reason: "not_collected"}},
		},
		{
			name: "the second segment was stopped", until: segment22, stoppedBy: "bytes",
			units: []selectedUnit{
				readUnit(nodeA, first, at(-24, 0), all), readUnit(nodeB, first, at(-24, 0), all), readUnit(nodeA, second, at(0, 0), stopped(byBytes, 1, 0, 0, 0)),
			},
			incomplete: []manifest.IncompleteUnit{{StorageNode: nodeA, Segment: second, Reason: "limit"}},
		},
		{
			// Nothing says that a row was left out, but nobody looked.
			name: "the limit was used up exactly at the end of a unit", until: segment22,
			units:      []selectedUnit{readUnit(nodeA, first, at(-24, 0), all), readUnit(nodeA, second, at(0, 0), nil)},
			incomplete: []manifest.IncompleteUnit{{StorageNode: nodeA, Segment: second, Reason: "not_collected"}},
		},
		{
			name: "undecidable rows", until: begin,
			units: []selectedUnit{
				readUnit(nodeA, first, at(-24, 0), &transferv1.SelectionResult{TupleRows: []uint64{1, 1, 1, 1}, UndecidableRows: 1}), readUnit(nodeA, second, at(0, 0), all),
			},
			incomplete: []manifest.IncompleteUnit{{StorageNode: nodeA, Segment: first, Reason: "undecidable_rows"}},
		},
		{
			name: "stopped and undecidable", until: segment22, stoppedBy: "rows",
			units: []selectedUnit{
				readUnit(nodeA, second, at(0, 0), &transferv1.SelectionResult{TupleRows: []uint64{1, 1, 1, 1}, StoppedBy: byRows, UndecidableRows: 2}),
			},
			incomplete: []manifest.IncompleteUnit{{StorageNode: nodeA, Segment: second, Reason: "limit"}},
		},
		{
			// 22 December starts at 18:30 UTC of the day before in Colombo and at 05:00 UTC in New York.
			name: "one segment in two time zones", until: "2026-12-21T18:30:00Z",
			units:      []selectedUnit{readUnit(nodeA, second, at(5, 0), nil), readUnit(nodeB, second, at(-6, 30), nil)},
			incomplete: []manifest.IncompleteUnit{{StorageNode: nodeA, Segment: second, Reason: "not_collected"}, {StorageNode: nodeB, Segment: second, Reason: "not_collected"}},
		},
		{
			name: "an unknown time zone", until: begin,
			units:      []selectedUnit{readUnit(nodeA, second, unknownStart, nil)},
			incomplete: []manifest.IncompleteUnit{{StorageNode: nodeA, Segment: second, Reason: "not_collected"}},
		},
		{
			name: "a segment that starts after the window", until: "2026-12-23T00:00:00Z",
			units:      []selectedUnit{readUnit(nodeA, "20261224", at(48, 0), nil)},
			incomplete: []manifest.IncompleteUnit{{StorageNode: nodeA, Segment: "20261224", Reason: "not_collected"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry, err := nativeLogEntry(logScope(), "bydbctl test", manifest.NativeLogSnapshot{}, tc.units, nil)
			require.NoError(t, err)
			require.Equal(t, tc.until, entry.CoveredUntil)
			require.Equal(t, tc.stoppedBy, entry.StoppedBy)
			if len(tc.incomplete) == 0 {
				require.Equal(t, manifest.CoverageComplete, entry.ResultCoverage)
				require.NotNil(t, entry.IncompleteUnits, "an empty list, not null")
				require.Empty(t, entry.IncompleteUnits)
				return
			}
			require.Equal(t, manifest.CoveragePartial, entry.ResultCoverage)
			require.Equal(t, tc.incomplete, entry.IncompleteUnits)
		})
	}
}

// A producer is known by the rows it wrote, whatever node stores them, and a zero proves nothing.
func TestNativeLogEntry_Producers(t *testing.T) {
	units := []selectedUnit{
		readUnit(nodeA, "20261221", at(-24, 0), &transferv1.SelectionResult{TupleRows: []uint64{3, 2, 0, 0}}),
		readUnit(nodeB, "20261222", at(0, 0), &transferv1.SelectionResult{TupleRows: []uint64{4, 0, 0, 0}}),
		readUnit(nodeA, "20261222", at(0, 0), nil),
	}
	snapshot := manifest.NativeLogSnapshot{
		SessionRequestedAt: "2026-12-22T10:06:00.1Z", SessionReadyAt: "2026-12-22T10:06:00.9Z",
		StorageNodes: []manifest.StorageSnapshot{{ID: nodeA, StartedAt: "2026-12-22T10:06:00.25Z"}},
	}
	entry, err := nativeLogEntry(logScope(), "bydbctl test", snapshot, units, nil)
	require.NoError(t, err)
	require.Equal(t, snapshot, entry.Snapshot)
	require.Equal(t, "bydbctl test", entry.Tool)
	require.Equal(t, []manifest.ProducerCoverage{
		{Producer: "data-a", State: "observed", Rows: map[string]uint64{"error": 7, "warn": 2}},
		{Producer: "liaison-1", State: "unknown", Rows: map[string]uint64{"error": 0, "warn": 0}},
	}, entry.ProducerCoverage)
	require.Equal(t, manifest.NativeLogScope{
		Group: logGroup, Stream: "log", Start: "2026-12-21T12:00:00Z", End: "2026-12-23T00:00:00Z",
		Producers: []string{"data-a", "liaison-1"}, Levels: []string{"error", "warn"},
	}, entry.Scope)
	require.Equal(t, manifest.NativeLogLimits{MaxRows: 100, MaxBytes: 4096}, entry.Limits)
	require.Equal(t, "base64", entry.FieldsEncoding)
	require.Equal(t, 1, entry.Version)
}

func TestNativeLogEntry_BoundsTheIncompleteUnits(t *testing.T) {
	var units []selectedUnit
	for range 10 {
		units = append(units, readUnit(nodeA, "20261222", at(0, 0), nil))
	}
	const each = uint64(len(nodeA) + len("20261222") + incompleteUnitOverhead)
	_, err := nativeLogEntry(logScope(), "t", manifest.NativeLogSnapshot{}, units, allowance.New("the metadata", 10*each))
	require.NoError(t, err)
	_, err = nativeLogEntry(logScope(), "t", manifest.NativeLogSnapshot{}, units, allowance.New("the metadata", 10*each-1))
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, err, &exceeded)
}
