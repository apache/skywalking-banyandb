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
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/cluster"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
)

// logFake is a cluster whose two data nodes hold the units of l, with their snapshots begun at
// 10:06:00.250 and 10:06:00.300 UTC.
func logFake(l *logNodes) *fakeLiaison {
	f := newFakeLiaison()
	f.groups = []*commonv1.Group{group(logGroup, commonv1.Catalog_CATALOG_STREAM), group("other", commonv1.Catalog_CATALOG_STREAM)}
	f.schema.streams = []*databasev1.Stream{{Metadata: md(logGroup, "log", logRevision)}, {Metadata: md("other", "x", 1)}}
	f.startedAt = map[string]int64{nodeA: at(10, 6) + int64(250*time.Millisecond), nodeB: at(10, 6) + int64(300*time.Millisecond)}
	for _, n := range f.dataNodes {
		n.TzName = "UTC"
		frame := &transferv1.UnitFrame{NodeId: n.GetMetadata().GetName()}
		for _, suffix := range []string{"20261221", "20261222"} {
			frame.Units = append(frame.Units, &transferv1.UnitInventory{Kind: &transferv1.UnitInventory_Segment{
				Segment: logUnit(suffix, [2]int64{at(10, 0), at(10, 1)}).segment,
			}})
		}
		f.planFrames = append(f.planFrames, &transferv1.PlanResponse{Frame: &transferv1.PlanResponse_Units{Units: frame}})
	}
	f.exportScript = l.export
	return f
}

type collectionRun struct {
	entry *manifest.NativeLog
	err   error
	log   *syncBuffer
	env   Env
	c     NativeLogCollection
}

// collectFrom runs a collection of f; change adapts it and its limits first.
func collectFrom(t *testing.T, f *fakeLiaison, change func(*NativeLogCollection, *collectionBounds)) *collectionRun {
	t.Helper()
	r := &collectionRun{log: &syncBuffer{}, c: NativeLogCollection{Output: filepath.Join(t.TempDir(), "incident"), Tool: "bydbctl test", Scope: *logScope()}}
	r.c.Scope.MaxBytes = math.MaxUint32
	bounds := defaultCollectionBounds
	if change != nil {
		change(&r.c, &bounds)
	}
	r.env = envFor(t, testOptions{Log: r.log, Out: r.log}, f)
	r.env.Confirm = func(context.Context, string) bool {
		t.Error("a collection never asks to take over a session")
		return true
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	r.entry, r.err = collectNativeLogs(ctx, r.env, r.c, bounds)
	return r
}

func (r *collectionRun) requireNoManifest(t *testing.T) {
	t.Helper()
	require.Nil(t, r.entry)
	require.NoFileExists(t, filepath.Join(r.c.Output, manifest.FileName))
}

// requireSessionKept checks that a failed run left the session and told how to release it.
func (r *collectionRun) requireSessionKept(t *testing.T, f *fakeLiaison) {
	t.Helper()
	r.requireNoManifest(t)
	require.Equal(t, exitcode.ExitRuntime, exitcode.For(r.err), "%v", r.err)
	require.Empty(t, f.releasedIDs())
	require.Contains(t, r.log.String(), "export session "+sessID+" is kept; "+r.c.Output+" has no manifest and is not evidence")
	require.Contains(t, r.log.String(), releaseCommand(sessID))
	require.NotContains(t, r.log.String(), "to resume")
	require.DirExists(t, r.c.Output)
}

func TestCollectNativeLogs_Complete(t *testing.T) {
	l := exampleNodes()
	f := logFake(l)
	before := time.Now()
	r := collectFrom(t, f, nil)
	require.NoError(t, r.err, "%s", r.log)
	require.Equal(t, []string{unitA21, unitB21, unitA22, unitB22}, l.units)

	require.Equal(t, manifest.CoverageComplete, r.entry.ResultCoverage)
	require.Equal(t, map[string]uint64{"error": 14, "warn": 0}, r.entry.ProducerCoverage[0].Rows)
	require.Equal(t, manifest.ProducerUnknown, r.entry.ProducerCoverage[1].State)
	require.True(t, r.entry.HasGaps(), "nothing was found of the second producer")
	require.Equal(t, []manifest.StorageSnapshot{
		{ID: nodeA, StartedAt: "2026-12-22T10:06:00.25Z"}, {ID: nodeB, StartedAt: "2026-12-22T10:06:00.3Z"},
	}, r.entry.Snapshot.StorageNodes)
	requested, err := time.Parse(time.RFC3339Nano, r.entry.Snapshot.SessionRequestedAt)
	require.NoError(t, err)
	ready, err := time.Parse(time.RFC3339Nano, r.entry.Snapshot.SessionReadyAt)
	require.NoError(t, err)
	require.False(t, requested.Before(before.Truncate(0)))
	require.False(t, ready.Before(requested))

	path := filepath.Join(r.c.Output, manifest.FileName)
	m, err := manifest.Read(path)
	require.NoError(t, err)
	wantEntry, err := json.Marshal(r.entry)
	require.NoError(t, err)
	block, err := m.RCABlock()
	require.NoError(t, err)
	require.JSONEq(t, string(wantEntry), string(block.Sources[manifest.NativeLogSource]))
	require.Equal(t, manifest.FormatCSV, m.Format)
	require.Equal(t, manifest.CompressNone, m.Compress)
	require.Len(t, m.Groups, 1, "only the group of the logs")
	require.Len(t, m.Source.Nodes, 2)
	var rows, listed uint64
	for files := range m.FileSets() {
		for _, file := range files {
			info, statErr := os.Stat(filepath.Join(r.c.Output, filepath.FromSlash(file.Path)))
			require.NoError(t, statErr)
			require.Equal(t, uint64(info.Size()), file.Bytes)
			listed++
		}
	}
	require.Equal(t, uint64(4), listed)
	for _, u := range m.Units {
		for _, src := range u.Sources {
			for _, sh := range src.Shards {
				rows += sh.TotalCount
			}
		}
	}
	require.Equal(t, uint64(14), rows)

	body, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NotContains(t, string(body), r.env.Liaisons.All[0].Addr, "the block holds no liaison address")
	entries, err := os.ReadDir(r.c.Output)
	require.NoError(t, err)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	require.ElementsMatch(t, []string{"manifest.json", "nodes", "schema"}, names, "no progress file and no lock is left")
	require.NoError(t, filepath.WalkDir(r.c.Output, func(p string, d fs.DirEntry, walkErr error) error {
		require.NoError(t, walkErr)
		info, infoErr := d.Info()
		require.NoError(t, infoErr)
		want := fs.FileMode(0o600)
		if d.IsDir() {
			want = 0o700
		}
		require.Equal(t, want, info.Mode().Perm(), p)
		return nil
	}))

	require.Equal(t, []string{sessID}, f.releasedIDs())
	create := f.plans[0]
	require.False(t, create.GetCreate().GetPreempt())
	require.Len(t, create.GetSelectors(), 1)
	require.Equal(t, []string{logGroup}, create.GetSelectors()[0].GetGroups())
}

func TestCollectNativeLogs_Limits(t *testing.T) {
	unit := func(node, segment string, reason manifest.IncompleteReason) manifest.IncompleteUnit {
		return manifest.IncompleteUnit{StorageNode: node, Segment: segment, Reason: reason}
	}
	for _, tc := range []struct {
		name       string
		stoppedBy  string
		incomplete []manifest.IncompleteUnit
		segments   []string
		maxRows    uint64
	}{
		{
			name: "stopped in the third unit", maxRows: 10, stoppedBy: "rows", segments: []string{"20261221", "20261222"},
			incomplete: []manifest.IncompleteUnit{unit(nodeA, "20261222", "limit"), unit(nodeB, "20261222", "not_collected")},
		},
		{
			name: "used up at the end of the first segment", maxRows: 7, segments: []string{"20261221"},
			incomplete: []manifest.IncompleteUnit{unit(nodeA, "20261222", "not_collected"), unit(nodeB, "20261222", "not_collected")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := collectFrom(t, logFake(exampleNodes()), func(c *NativeLogCollection, _ *collectionBounds) { c.Scope.MaxRows = tc.maxRows })
			require.NoError(t, r.err)
			require.Equal(t, manifest.CoveragePartial, r.entry.ResultCoverage)
			require.Equal(t, "2026-12-22T00:00:00Z", r.entry.CoveredUntil)
			require.Equal(t, tc.stoppedBy, r.entry.StoppedBy)
			require.Equal(t, tc.incomplete, r.entry.IncompleteUnits)
			require.Equal(t, tc.maxRows, r.entry.ProducerCoverage[0].Rows["error"])
			m, err := manifest.Read(filepath.Join(r.c.Output, manifest.FileName))
			require.NoError(t, err)
			var segments []string
			for _, u := range m.Units {
				segments = append(segments, u.Segment)
			}
			require.Equal(t, tc.segments, segments, "only the units that were read")
		})
	}
}

// Nobody looked into the units that are left, so it does not matter that they hold no such row.
func TestCollectNativeLogs_LeavesEmptyUnits(t *testing.T) {
	for maxRows, coverage := range map[uint64]manifest.Coverage{7: manifest.CoveragePartial, 8: manifest.CoverageComplete} {
		l := exampleNodes()
		l.rows[unitA22], l.rows[unitB22] = 0, 0
		r := collectFrom(t, logFake(l), func(c *NativeLogCollection, _ *collectionBounds) { c.Scope.MaxRows = maxRows })
		require.NoError(t, r.err)
		require.Equal(t, uint64(7), r.entry.ProducerCoverage[0].Rows["error"])
		require.Equal(t, coverage, r.entry.ResultCoverage, "limit %d", maxRows)
		require.Empty(t, r.entry.StoppedBy, "no row was left out")
	}
}

// A data node without logs has no unit. It belongs to the snapshot and does not fail the run.
func TestCollectNativeLogs_NodeWithoutLogs(t *testing.T) {
	l := exampleNodes()
	f := logFake(l)
	f.planFrames = f.planFrames[:1]
	r := collectFrom(t, f, nil)
	require.NoError(t, r.err)
	require.Equal(t, []string{unitA21, unitA22}, l.units)
	require.Equal(t, manifest.CoverageComplete, r.entry.ResultCoverage)
	require.Len(t, r.entry.Snapshot.StorageNodes, 2)
}

func TestCollectNativeLogs_NothingInTheWindow(t *testing.T) {
	l := exampleNodes()
	f := logFake(l)
	r := collectFrom(t, f, func(c *NativeLogCollection, _ *collectionBounds) {
		c.Scope.Begin, c.Scope.End = time.Unix(0, at(12, 0)), time.Unix(0, at(13, 0))
	})
	require.NoError(t, r.err)
	require.Equal(t, manifest.CoverageComplete, r.entry.ResultCoverage)
	require.True(t, r.entry.HasGaps())
	require.Empty(t, l.opened, "no node has anything to confirm")
	require.Equal(t, []string{sessID}, f.releasedIDs())
	m, err := manifest.Read(filepath.Join(r.c.Output, manifest.FileName))
	require.NoError(t, err)
	require.Empty(t, m.Units)
}

func TestCollectNativeLogs_RefusesAnExistingOutput(t *testing.T) {
	for name, prepare := range map[string]func(string) error{
		"empty directory": func(p string) error { return os.Mkdir(p, 0o755) },
		"file":            func(p string) error { return os.WriteFile(p, []byte("mine"), 0o600) },
		"broken link":     func(p string) error { return os.Symlink("nowhere", p) },
	} {
		t.Run(name, func(t *testing.T) {
			f := logFake(exampleNodes())
			r := collectFrom(t, f, func(c *NativeLogCollection, _ *collectionBounds) { require.NoError(t, prepare(c.Output)) })
			requireExit(t, r.err, exitcode.ExitPreflight, "a collection needs a new directory")
			_, err := os.Lstat(r.c.Output)
			require.NoError(t, err, "it stays")
			require.Zero(t, f.createAttempts)
		})
	}
}

// A run that ends before it has a session leaves nothing, so the same command can run again.
func TestCollectNativeLogs_EndsBeforeTheSession(t *testing.T) {
	type setup struct {
		f      *fakeLiaison
		c      *NativeLogCollection
		bounds *collectionBounds
	}
	for _, tc := range []struct {
		change  func(setup)
		name    string
		says    string
		code    int
		created int
	}{
		{
			name: "another session is held", code: exitcode.ExitPreflight, created: 1,
			says: "wait until it ends, or release it with: " + releaseCommand("") + " (check its last heartbeat before you do):\nsession old ",
			change: func(s setup) {
				s.f.startedAt = nil
				s.f.listed = []*transferv1.SessionsResponse{{NodeId: nodeA, Outcome: &transferv1.SessionsResponse_Session{
					Session: &transferv1.SessionLease{SessionId: "old"},
				}}}
			},
		},
		{
			name: "no group", code: exitcode.ExitUsage, says: "does not exist",
			change: func(s setup) { s.f.groups = s.f.groups[1:] },
		},
		{
			name: "no stream in the group", code: exitcode.ExitUsage, says: "stream " + logGroup + "/log does not exist",
			change: func(s setup) { s.f.schema.streams = s.f.schema.streams[1:] },
		},
		{
			name: "an empty window", code: exitcode.ExitUsage, says: "not before its end",
			change: func(s setup) { s.c.Scope.End = s.c.Scope.Begin },
		},
		{
			name: "a schema over the metadata limit", code: exitcode.ExitRuntime, says: "the metadata: over the limit",
			change: func(s setup) { s.bounds.metadata = 10 },
		},
		{
			name: "a schema over the file limit", code: exitcode.ExitRuntime, says: "the files beside the CSV files: over the limit",
			change: func(s setup) { s.bounds.files = 500 },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := logFake(exampleNodes())
			r := collectFrom(t, f, func(c *NativeLogCollection, b *collectionBounds) { tc.change(setup{f: f, c: c, bounds: b}) })
			requireExit(t, r.err, tc.code, tc.says)
			require.NotContains(t, r.err.Error(), "--preempt", "a collection has no such flag")
			require.NoDirExists(t, r.c.Output)
			require.Equal(t, tc.created, f.createAttempts)
			require.DirExists(t, filepath.Dir(r.c.Output))
		})
	}
}

// Something put into the directory meanwhile is not this run's to delete.
func TestCollectNativeLogs_DeletesOnlyWhatItWrote(t *testing.T) {
	f := logFake(exampleNodes())
	f.startedAt = nil
	f.listed = []*transferv1.SessionsResponse{{NodeId: nodeA, Outcome: &transferv1.SessionsResponse_Session{
		Session: &transferv1.SessionLease{SessionId: "old"},
	}}}
	var mine string
	r := collectFrom(t, f, func(c *NativeLogCollection, _ *collectionBounds) {
		mine = filepath.Join(c.Output, "mine")
		f.onCreateAttempt = func(*fakeLiaison, int) { assert.NoError(t, os.WriteFile(mine, []byte("mine"), 0o600)) }
	})
	requireExit(t, r.err, exitcode.ExitPreflight, "old")
	entries, err := os.ReadDir(r.c.Output)
	require.NoError(t, err)
	require.Len(t, entries, 1, "the schema, the progress file and the lock are gone")
	require.FileExists(t, mine)
}

// The list of the sessions is metadata of the servers too.
func TestCollectNativeLogs_SessionListOverTheMetadataLimit(t *testing.T) {
	f := logFake(exampleNodes())
	f.listed = []*transferv1.SessionsResponse{noneFrame(strings.Repeat("n", 100_000))}
	r := collectFrom(t, f, func(_ *NativeLogCollection, b *collectionBounds) { b.metadata = 100_000 })
	require.ErrorContains(t, r.err, "list sessions: the metadata: over the limit of 100000 bytes")
	r.requireSessionKept(t, f)
}

// The plan is received after the session was announced, so the client gives the session back.
func TestCollectNativeLogs_PlanOverItsLimit(t *testing.T) {
	f := logFake(exampleNodes())
	r := collectFrom(t, f, func(_ *NativeLogCollection, b *collectionBounds) { b.plan = 100 })
	requireExit(t, r.err, exitcode.ExitRuntime, "the plan: over the limit of 100 bytes; use a narrower time range")
	require.Equal(t, []string{sessID}, f.releasedIDs())
	require.NoDirExists(t, r.c.Output)
}

func TestCollectNativeLogs_FailsAfterTheSession(t *testing.T) {
	stuck := func(_ string, frames []*transferv1.ExportResponse) []*transferv1.ExportResponse { return frames[:3] }
	for _, tc := range []struct {
		change func(*fakeLiaison, *logNodes)
		name   string
		says   string
		noUnit bool
	}{
		{name: "an old node", says: "older version", noUnit: true, change: func(_ *fakeLiaison, l *logNodes) {
			l.ready = func(n int, ready *transferv1.Ready) {
				if n == 2 {
					proto.Reset(ready)
				}
			}
		}},
		{name: "a node without a lease", says: "node " + nodeB + " does not tell when", change: func(f *fakeLiaison, _ *logNodes) {
			delete(f.startedAt, nodeB)
		}},
		{name: "a broken stream", says: "the node went away", change: func(_ *fakeLiaison, l *logNodes) { l.breakAfter = 3 }},
		{name: "more rows than allowed", says: "over the 96 rows", change: func(_ *fakeLiaison, l *logNodes) {
			l.tamper = func(unit string, frames []*transferv1.ExportResponse) []*transferv1.ExportResponse {
				if unit != unitB21 {
					return frames
				}
				return append([]*transferv1.ExportResponse{wireUnitStarted()}, wireFile(logFile("20261221", 1, []byte(logHeader), 97))...)
			}
		}},
		{name: "a lost session", says: "lost", change: func(f *fakeLiaison, l *logNodes) {
			l.tamper = stuck
			f.hbCode = codes.FailedPrecondition
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortHeartbeat(t, 200*time.Millisecond)
			l := exampleNodes()
			f := logFake(l)
			tc.change(f, l)
			r := collectFrom(t, f, nil)
			require.ErrorContains(t, r.err, tc.says)
			r.requireSessionKept(t, f)
			if tc.noUnit {
				require.Empty(t, l.units, "every node confirms before any unit is read")
			}
		})
	}
}

// The liaison applies the rate, so every stream has to tell it, also the ones that only confirm.
func TestCollectNativeLogs_InitCarriesTheLiaisonRate(t *testing.T) {
	for want, limit := range map[uint64]float64{1 << 20: 1<<20 + 0.4, 0: 0} {
		f := logFake(exampleNodes())
		r := collectFrom(t, f, func(c *NativeLogCollection, _ *collectionBounds) { c.LiaisonRateLimit = limit })
		require.NoError(t, r.err, "%s", r.log)
		require.NotEmpty(t, f.exportInits)
		for _, init := range f.exportInits {
			require.Equal(t, want, init.GetLiaisonBytesPerSecond())
		}
		require.Equal(t, want > 0, strings.Contains(r.log.String(), "rate limit: liaison 1048576 bytes/s per liaison"))
	}
}

func TestCollectNativeLogs_Interrupted(t *testing.T) {
	l := exampleNodes()
	l.tamper = func(_ string, frames []*transferv1.ExportResponse) []*transferv1.ExportResponse { return frames[:3] } // in the middle of a file
	f := logFake(l)
	r := &collectionRun{log: &syncBuffer{}, c: NativeLogCollection{Output: filepath.Join(t.TempDir(), "incident"), Tool: "t", Scope: *logScope()}}
	r.env = envFor(t, testOptions{Log: r.log, Out: r.log}, f)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	r.entry, r.err = CollectNativeLogs(ctx, r.env, r.c)
	require.ErrorContains(t, r.err, "export interrupted")
	r.requireSessionKept(t, f)
	progress, err := os.ReadFile(filepath.Join(r.c.Output, ProgressFileName))
	require.NoError(t, err)
	require.Contains(t, string(progress), sessID, "the session can be found after a crash")

	// An export must not finish the filtered files with unfiltered ones.
	opts, _ := exportOptions(t, f)
	opts.Output, opts.Resume = r.c.Output, true
	requireExit(t, runExport(t, f, opts), exitcode.ExitResume, collectionKind)
	r.requireNoManifest(t)
	// Neither may another collection use the directory.
	again := collectFrom(t, logFake(exampleNodes()), func(c *NativeLogCollection, _ *collectionBounds) { c.Output = r.c.Output })
	requireExit(t, again.err, exitcode.ExitPreflight, "a collection needs a new directory")
}

// The time runs out while the schema is read: there is no session yet, so nothing is left.
func TestCollectNativeLogs_InterruptedBeforeTheSession(t *testing.T) {
	f := logFake(exampleNodes())
	f.schema.firstDelay = 2 * time.Second
	log := &syncBuffer{}
	c := NativeLogCollection{Output: filepath.Join(t.TempDir(), "incident"), Tool: "t", Scope: *logScope()}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err := CollectNativeLogs(ctx, envFor(t, testOptions{Log: log, Out: log}, f), c)
	require.Equal(t, exitcode.ExitRuntime, exitcode.For(err), "%v", err)
	require.Zero(t, f.createAttempts)
	require.NoDirExists(t, c.Output)
}

// cancelOn cancels once a line that holds text is printed.
type cancelOn struct {
	io.Writer
	cancel context.CancelFunc
	text   string
}

func (w cancelOn) Write(p []byte) (int, error) {
	if strings.Contains(string(p), w.text) {
		w.cancel()
	}
	return w.Writer.Write(p)
}

// Every unit was read, and the run is stopped right before it writes the manifest.
func TestCollectNativeLogs_InterruptedBeforeTheManifest(t *testing.T) {
	const warning = "said by the last unit"
	l := exampleNodes()
	l.tamper = func(unit string, frames []*transferv1.ExportResponse) []*transferv1.ExportResponse {
		if unit == unitB22 {
			frames[len(frames)-1].GetUnitFinished().Warnings = []string{warning}
		}
		return frames
	}
	f := logFake(l)
	r := &collectionRun{log: &syncBuffer{}, c: NativeLogCollection{Output: filepath.Join(t.TempDir(), "incident"), Tool: "t", Scope: *logScope()}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.env = envFor(t, testOptions{Log: cancelOn{Writer: r.log, cancel: cancel, text: warning}, Out: r.log}, f)
	r.entry, r.err = CollectNativeLogs(ctx, r.env, r.c)
	require.ErrorContains(t, r.err, "export interrupted")
	require.Len(t, l.units, 4, "every unit was read")
	r.requireSessionKept(t, f)
}

// The lock and the progress file are still there while the manifest is written: a limit that has
// room for the schema and the manifest alone is too small.
func TestCollectNativeLogs_ManifestOverTheFileLimit(t *testing.T) {
	r := collectFrom(t, logFake(exampleNodes()), nil)
	require.NoError(t, r.err)
	left := onDisk(t, filepath.Join(r.c.Output, "schema"))
	info, err := os.Stat(filepath.Join(r.c.Output, manifest.FileName))
	require.NoError(t, err)
	left += uint64(info.Size())

	f := logFake(exampleNodes())
	r = collectFrom(t, f, func(_ *NativeLogCollection, b *collectionBounds) { b.files = left })
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, r.err, &exceeded)
	require.Equal(t, "the files beside the CSV files", exceeded.What)
	r.requireSessionKept(t, f)
	require.LessOrEqual(t, onDisk(t, r.c.Output)-onDisk(t, filepath.Join(r.c.Output, "nodes")), left)
}

func TestCollectNativeLogs_FailedReleaseKeepsTheEvidence(t *testing.T) {
	f := logFake(exampleNodes())
	f.releaseFrames = []*transferv1.SessionsResponse{doneFrame(nodeA), errorFrame(nodeB, "busy")}
	r := collectFrom(t, f, nil)
	require.NoError(t, r.err)
	require.NotNil(t, r.entry)
	require.FileExists(t, filepath.Join(r.c.Output, manifest.FileName))
	require.Contains(t, r.log.String(), "release of export session "+sessID+" failed on "+nodeB+": busy")
	require.Contains(t, r.log.String(), releaseCommand(sessID))
}

// The password is in the connection only: whatever the run tells or writes must not repeat it.
func TestCollectNativeLogs_KeepsThePasswordToItself(t *testing.T) {
	const password = "s3cr3t-pa55word"
	for name, breakAfter := range map[string]int{"success": 0, "failure": 3} {
		t.Run(name, func(t *testing.T) {
			l := exampleNodes()
			l.breakAfter = breakAfter
			f := logFake(l)
			f.requireUser = "auditor"
			log := &syncBuffer{}
			liaisons, info, err := cluster.Preflight(t.Context(), []string{serveLiaison(t, f)},
				cluster.ConnectOptions{Timeout: 5 * time.Second, Log: log, Username: f.requireUser, Password: password})
			require.NoError(t, err)
			defer func() { _ = liaisons.Close() }()
			c := NativeLogCollection{Output: filepath.Join(t.TempDir(), "incident"), Tool: "t", Scope: *logScope()}
			_, err = CollectNativeLogs(t.Context(), Env{Log: log, Out: log, Liaisons: liaisons, Cluster: info, Groups: f.groups}, c)
			if breakAfter == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.NotContains(t, err.Error(), password)
			}
			require.NotContains(t, log.String(), password)
			files := 0
			require.NoError(t, filepath.WalkDir(c.Output, func(p string, d fs.DirEntry, walkErr error) error {
				if walkErr != nil || d.IsDir() {
					return walkErr
				}
				files++
				body, readErr := os.ReadFile(p)
				require.NotContains(t, string(body), password, p)
				return readErr
			}))
			require.NotZero(t, files)
		})
	}
}

// An export asks for neither a selection nor limits, so a node treats it as before they existed.
func TestRunExport_AsksForNoSelectionAndNoLimits(t *testing.T) {
	f := exportFake()
	opts, log := exportOptions(t, f)
	require.NoError(t, runExport(t, f, opts), "%s", log)
	require.NotEmpty(t, f.exportInits)
	for _, init := range f.exportInits {
		require.Nil(t, init.GetSelection())
		require.Nil(t, init.MaxRows)
		require.Nil(t, init.MaxTotalBytes)
	}
	body, err := os.ReadFile(filepath.Join(opts.Output, manifest.FileName))
	require.NoError(t, err)
	require.NotContains(t, string(body), `"rca"`)
}

func TestDefaultCollectionBounds(t *testing.T) {
	require.Equal(t, collectionBounds{plan: 33554432, files: 33554432, metadata: 33554432}, defaultCollectionBounds)
	require.NotEqual(t, progressKind, collectionKind)
}
