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
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
)

func TestCreateOutput_NeedsAPath(t *testing.T) {
	requireExit(t, createOutput(""), exitcode.ExitUsage, "no output directory")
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

// The entry of the manifest names every unit that was not read to its end, and those names are
// the last thing a run takes from the metadata limit. So the largest limit that still fails is
// the one that fails there.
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
	r, _ := run(fits)
	require.NoError(t, r.err)
	require.Len(t, r.entry.IncompleteUnits, 2)
	r, f := run(fails)
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, r.err, &exceeded)
	require.Equal(t, "the metadata", exceeded.What)
	r.requireSessionKept(t, f)
}

func TestUnitGuard_ResultOverTheMetadataLimit(t *testing.T) {
	g := newUnitGuard(logSelection(), 1, 1, allowance.New("the metadata", 1))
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
		occupants, err := refusedByOccupant(t.Context(), conn, []error{errors.New("held by another")}, nil, noTakeover)
		require.Nil(t, occupants)
		requireExit(t, err, exitcode.ExitPreflight, way)
		require.ErrorContains(t, err, "held by another")
		require.ErrorContains(t, err, "the sessions cannot be listed (injected)")
	}
}
