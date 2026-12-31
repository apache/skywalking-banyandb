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
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
)

func TestCreateOutput_NeedsAPath(t *testing.T) {
	requireExit(t, createOutput(""), exitcode.ExitUsage, "no output directory")
}

// The parent of "incident/" is taken from the cleaned path. Otherwise the directory itself is made
// as its own parent and then refused as one that exists.
func TestCreateOutput_TrailingSlashOfANewDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "2026", "incident")
	require.NoError(t, createOutput(dir+string(filepath.Separator)))
	require.DirExists(t, dir)
	requireExit(t, createOutput(dir+string(filepath.Separator)), exitcode.ExitPreflight, "exists; a collection needs a new directory")

	f := logFake(exampleNodes())
	r := collectFrom(t, f, func(c *NativeLogCollection, _ *collectionBounds) { c.Output += string(filepath.Separator) })
	require.NoError(t, r.err, "%s", r.log)
	require.FileExists(t, filepath.Join(filepath.Clean(r.c.Output), manifest.FileName))
}

func TestCreateOutput_WhereItMayNotWrite(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may write into a directory without the write bit")
	}
	readOnly := filepath.Join(t.TempDir(), "read-only")
	require.NoError(t, os.Mkdir(readOnly, 0o500))
	t.Cleanup(func() { _ = os.Chmod(readOnly, 0o700) })
	for name, dir := range map[string]string{
		"the directory itself": filepath.Join(readOnly, "incident"),
		"its parent":           filepath.Join(readOnly, "2026", "incident"),
	} {
		t.Run(name, func(t *testing.T) {
			requireExit(t, createOutput(dir), exitcode.ExitUsage, "create output directory")
			entries, err := os.ReadDir(readOnly)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

// The lock file is the first file of a run, and it counts.
func TestCollectNativeLogs_LockOverTheFileLimit(t *testing.T) {
	f := logFake(exampleNodes())
	r := collectFrom(t, f, func(_ *NativeLogCollection, b *collectionBounds) { b.files = 1 })
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, r.err, &exceeded)
	require.Equal(t, "the files beside the CSV files", exceeded.What)
	require.Equal(t, exitcode.ExitRuntime, exitcode.For(r.err), "%v", r.err)
	require.Empty(t, f.schema.calls(), "it ends before the schema is asked for: a later file would be over the limit too")
	require.Zero(t, f.createAttempts)
	require.NoDirExists(t, r.c.Output)
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, errors.New("the terminal is gone") }

// The manifest is on disk before the summary is printed, so a summary that cannot be printed
// costs a warning and not the evidence.
func TestCollectNativeLogs_SummaryThatCannotBePrinted(t *testing.T) {
	f := logFake(exampleNodes())
	log := &syncBuffer{}
	c := NativeLogCollection{Output: filepath.Join(t.TempDir(), "incident"), Tool: "bydbctl test", Scope: *logScope()}
	c.Scope.MaxBytes = math.MaxUint32
	env := envFor(t, testOptions{Log: log, Out: brokenWriter{}}, f)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	entry, err := collectNativeLogs(ctx, env, c, defaultCollectionBounds)
	require.NoError(t, err)
	require.NotNil(t, entry)
	require.FileExists(t, filepath.Join(c.Output, manifest.FileName))
	require.Contains(t, log.String(), "render summary")
	require.Equal(t, []string{sessID}, f.releasedIDs())
}

// A plan the client cannot use is found after the session exists, so the session is kept.
func TestCollectNativeLogs_PlanItCannotUse(t *testing.T) {
	for name, tc := range map[string]struct {
		frame *transferv1.PlanResponse
		want  string
	}{
		"a unit of no kind": {
			frame: &transferv1.PlanResponse{Frame: &transferv1.PlanResponse_Units{Units: &transferv1.UnitFrame{
				NodeId: nodeA, Units: []*transferv1.UnitInventory{{}},
			}}},
			want: "reported a unit of no kind",
		},
		"a unit of another group": {
			frame: unitFrame(nodeA, "", "other", at(10, 0), at(10, 1), 1),
			want:  "did not ask for",
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := logFake(exampleNodes())
			f.planFrames = append(f.planFrames, tc.frame)
			r := collectFrom(t, f, nil)
			require.ErrorContains(t, r.err, tc.want)
			r.requireSessionKept(t, f)
		})
	}
}

// The entry of the manifest names every unit that was not read to its end. Encoding the entry into
// the manifest is the last thing a run takes from the metadata limit, and it takes the entry and
// the block that holds it at the same time. So a limit a little below the smallest one that fits
// fails there: the run ends as a failed collection and no manifest is written. What a run takes
// differs by some bytes from run to run, so the limits tried keep half an entry away from the
// edge.
func TestCollectNativeLogs_EntryOverTheMetadataLimit(t *testing.T) {
	run := func(limit uint64) (*collectionRun, *fakeLiaison) {
		f := logFake(exampleNodes())
		return collectFrom(t, f, func(c *NativeLogCollection, b *collectionBounds) { c.Scope.MaxRows, b.metadata = 10, limit }), f
	}
	fails, fits := uint64(0), defaultCollectionBounds.metadata
	for fits-fails > 1 {
		mid := fails + (fits-fails)/2
		if r, _ := run(mid); r.err == nil {
			fits = mid
		} else {
			fails = mid
		}
	}
	r, _ := run(defaultCollectionBounds.metadata)
	require.NoError(t, r.err)
	require.Len(t, r.entry.IncompleteUnits, 2)
	encoded, err := json.Marshal(r.entry)
	require.NoError(t, err)
	slack := uint64(len(encoded)) / 2

	r, _ = run(fits + slack)
	require.NoError(t, r.err)
	r, f := run(fits - slack)
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, r.err, &exceeded)
	require.Equal(t, "the metadata", exceeded.What)
	requireExit(t, r.err, exitcode.ExitRuntime, ": the metadata: over the limit")
	require.ErrorContains(t, r.err, "encode the ")
	r.requireNoManifest(t)
	r.requireSessionKept(t, f)
}

func TestUnitGuard_ResultOverTheMetadataLimit(t *testing.T) {
	g := newUnitGuard(&transferv1.ExportRequest_Init{Selection: logSelection()}, 1, 1, allowance.New("the metadata", 1))
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, g.finishUnit(&transferv1.SelectionResult{TupleRows: []uint64{0, 0}}), &exceeded)
	require.Nil(t, g.result, "a result that was not paid for is not kept")
	require.Zero(t, g.metadata.Used())
}

// When the sessions cannot be listed either, the refusal still says what the caller can do.
func TestRefusedByOccupant_ListFails(t *testing.T) {
	f := newFakeLiaison()
	f.listCode = codes.Internal
	conn := dial(t, serveLiaison(t, f))
	for noTakeover, way := range map[bool]string{
		false: "another export session is held; give --preempt to take it over",
		true:  "another export session is held; wait until it ends, or release it with: " + releaseCommand(""),
	} {
		occupants, err := refusedByOccupant(t.Context(), conn, []error{errors.New("held by another")}, nil, noTakeover, nil)
		require.Nil(t, occupants)
		requireExit(t, err, exitcode.ExitPreflight, way)
		require.ErrorContains(t, err, "held by another")
		require.ErrorContains(t, err, "the sessions cannot be listed (injected)")
	}
}

// The list of sessions that a refused create asks for is metadata of the servers too: the limit
// is asked before a frame of it is kept.
func TestCollectNativeLogs_OccupantListOverTheMetadataLimit(t *testing.T) {
	f := logFake(exampleNodes())
	f.startedAt = nil
	f.listed = []*transferv1.SessionsResponse{{NodeId: strings.Repeat("n", 200_000), Outcome: &transferv1.SessionsResponse_Session{
		Session: &transferv1.SessionLease{SessionId: "old"},
	}}}
	r := collectFrom(t, f, func(_ *NativeLogCollection, b *collectionBounds) { b.metadata = 100_000 })
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, r.err, &exceeded)
	require.Equal(t, "the metadata", exceeded.What)
	requireExit(t, r.err, exitcode.ExitPreflight, "list sessions: the metadata: over the limit of 100000 bytes")
	require.NotContains(t, r.err.Error(), strings.Repeat("n", 1000), "the list that did not fit is not shown")
}

// A frame without a byte in it is kept like any other, so it is not free: a liaison cannot send
// such frames without end.
func TestListSessionsWithin_EmptyFramesAreNotFree(t *testing.T) {
	f := newFakeLiaison()
	for range 100 {
		f.listed = append(f.listed, &transferv1.SessionsResponse{})
	}
	conn := dial(t, serveLiaison(t, f))
	metadata := allowance.New("the metadata", 1<<20)
	frames, err := listSessionsWithin(t.Context(), conn, metadata)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(frames), 100)
	require.GreaterOrEqual(t, metadata.Used(), uint64(100*sessionFrameCost), "no bytes, and still not free")

	metadata = allowance.New("the metadata", 1024)
	_, err = listSessionsWithin(t.Context(), conn, metadata)
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, err, &exceeded)
	require.LessOrEqual(t, metadata.Used(), uint64(1024))
}

// The frames of one heartbeat are kept until the call has read them all, so they have a limit,
// and every call has the whole of it.
func TestHeartbeatOnce_AnswerOverItsLimit(t *testing.T) {
	saved := heartbeatAnswerLimit
	defer func() { heartbeatAnswerLimit = saved }()
	heartbeatAnswerLimit = 1024
	f := newFakeLiaison()
	f.hbFrames = []*transferv1.SessionsResponse{doneFrame("data-a:17912")}
	conn := dial(t, serveLiaison(t, f))
	require.NoError(t, HeartbeatOnce(t.Context(), conn, "abcd", AllNodes()))
	require.NoError(t, HeartbeatOnce(t.Context(), conn, "abcd", AllNodes()), "the second call has the whole limit again")

	f.mu.Lock()
	f.hbFrames = []*transferv1.SessionsResponse{doneFrame(strings.Repeat("n", 2000))}
	f.mu.Unlock()
	err := HeartbeatOnce(t.Context(), conn, "abcd", AllNodes())
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, err, &exceeded)
	require.Equal(t, "the answer to a heartbeat", exceeded.What)
}

// A manifest whose write failed after the file was put in its place is removed: an error means
// that there is no manifest.
func TestCollectNativeLogs_ManifestPublishedByAFailedWrite(t *testing.T) {
	saved := writeManifestWithin
	defer func() { writeManifestWithin = saved }()
	var written string
	writeManifestWithin = func(ctx context.Context, path string, m *manifest.Manifest, disk *allowance.Allowance) error {
		if err := saved(ctx, path, m, disk); err != nil {
			return err
		}
		written = path
		return fmt.Errorf("write %s: %w", path, &resume.PublishedError{Err: errors.New("sync directory: input/output error")})
	}
	f := logFake(exampleNodes())
	r := collectFrom(t, f, nil)
	requireExit(t, r.err, exitcode.ExitRuntime, "sync directory: input/output error")
	require.NotEmpty(t, written, "the manifest was written")
	r.requireNoManifest(t)
	r.requireSessionKept(t, f)
}

// bigRelease is the answer to a release of a liaison that sends 64 error frames of 64 KiB.
func bigRelease() []*transferv1.SessionsResponse {
	frames := make([]*transferv1.SessionsResponse, 64)
	for i := range frames {
		frames[i] = errorFrame(fmt.Sprintf("data-%d:17912", i), strings.Repeat("e", 64<<10))
	}
	return frames
}

// The answer to a release is kept until its stream ends, so it has a limit of its own, as large
// as the metadata limit of the collection. A release over it is a warning: the manifest is written.
func TestCollectNativeLogs_ReleaseAnswerIsBounded(t *testing.T) {
	const over = "the answer to a release: over the limit of 1048576 bytes"
	small := func(_ *NativeLogCollection, b *collectionBounds) { b.metadata = 1 << 20 }
	f := logFake(exampleNodes())
	f.releaseFrames = bigRelease()
	r := collectFrom(t, f, small)
	require.NoError(t, r.err)
	require.FileExists(t, filepath.Join(r.c.Output, manifest.FileName))
	require.Contains(t, r.log.String(), over)
	require.Contains(t, r.log.String(), "release it with:")
	require.Less(t, len(r.log.String()), 64<<10, "no frame of the answer is printed")

	// The same for the session of a create that failed after it was announced.
	shortenRetries(t)
	f = logFake(exampleNodes())
	f.releaseFrames = bigRelease()
	f.failAfterFirstFrame = true
	r = collectFrom(t, f, small)
	r.requireNoManifest(t)
	require.Contains(t, r.err.Error()+r.log.String(), over)
}

// A create that not every node took gives its session back, within the limit of its options.
func TestCreateSession_ReleaseAnswerOfAnIncompleteCreate(t *testing.T) {
	f := newFakeLiaison()
	f.summary = &transferv1.PlanSummary{AnsweredNodes: []string{"data-a:17912"}, UnreachableNodes: []string{"data-b:17912"}}
	f.releaseFrames = bigRelease()
	conn := dial(t, serveLiaison(t, f))
	_, _, err := CreateSession(t.Context(), conn, nil, SessionOptions{ReleaseLimit: 1 << 20})
	require.ErrorContains(t, err, "did not take the snapshot")
	require.ErrorContains(t, err, "the answer to a release: over the limit of 1048576 bytes")
}

// Every frame of a release leaves something in its result, so the answer has a limit, and every
// call has the whole of it.
func TestReleaseSession_AnswerOverItsLimit(t *testing.T) {
	saved := releaseAnswerLimit
	defer func() { releaseAnswerLimit = saved }()
	releaseAnswerLimit = 1024
	f := newFakeLiaison()
	f.releaseFrames = []*transferv1.SessionsResponse{doneFrame("data-a:17912"), noneFrame("data-b:17912")}
	conn := dial(t, serveLiaison(t, f))
	for range 2 {
		result, err := ReleaseSession(t.Context(), conn, "abcd")
		require.NoError(t, err, "every call has the whole limit")
		require.Equal(t, []string{"data-a:17912"}, result.Released)
		require.Equal(t, []string{"data-b:17912"}, result.NotHeld)
	}

	var exceeded *allowance.ExceededError
	for name, frames := range map[string][]*transferv1.SessionsResponse{
		"one large error frame": {errorFrame("data-a:17912", strings.Repeat("e", 2000))},
		"many empty frames":     make([]*transferv1.SessionsResponse, 100),
	} {
		for i, frame := range frames {
			if frame == nil {
				frames[i] = &transferv1.SessionsResponse{}
			}
		}
		f.mu.Lock()
		f.releaseFrames = frames
		f.mu.Unlock()
		_, err := ReleaseSession(t.Context(), conn, "abcd")
		require.ErrorAs(t, err, &exceeded, name)
		require.Equal(t, "the answer to a release", exceeded.What, name)
		require.Equal(t, uint64(1024), exceeded.Limit, name)
	}
}

// The stage warnings are metadata that the nodes decide the size of, so they count against the
// metadata limit like the warnings of the units. Here node a sends 600 more frames, each with a
// stage of its own that the schema does not declare and one unit without shards, so none is read.
func TestCollectNativeLogs_StageWarningsOverTheMetadataLimit(t *testing.T) {
	undeclared := func() *fakeLiaison {
		f := logFake(exampleNodes())
		day := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
		for i := range 600 {
			f.planFrames = append(f.planFrames, &transferv1.PlanResponse{Frame: &transferv1.PlanResponse_Units{Units: &transferv1.UnitFrame{
				NodeId: nodeA, Stage: fmt.Sprintf("cold-%03d-%s", i, strings.Repeat("x", 400)),
				Units: []*transferv1.UnitInventory{{Kind: &transferv1.UnitInventory_Segment{
					Segment: logUnit(day.AddDate(0, 0, i).Format("20060102")).segment,
				}}},
			}}})
		}
		return f
	}
	r := collectFrom(t, undeclared(), nil)
	require.NoError(t, r.err)
	require.Contains(t, r.log.String(), `reports stage "cold-599-x`)

	r = collectFrom(t, undeclared(), func(_ *NativeLogCollection, b *collectionBounds) { b.metadata = 200_000 })
	requireExit(t, r.err, exitcode.ExitRuntime, "the metadata: over the limit of 200000 bytes")
	r.requireNoManifest(t)
}
