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
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/cluster"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/output"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
)

// The files of logNodes: a header of 9 bytes and rows of 8.
const (
	logHeader = "_name,id\n"
	logRow    = "log,%03d\n"
	// logRevision is the revision of the stream the rows were encoded with.
	logRevision = 3
)

// logNodes answers Export streams like data nodes that hold log rows and keep to the limits. A
// unit is named "<node>/<segment suffix>".
type logNodes struct {
	// rows holds the rows of each unit, all of the first tuple of the selection.
	rows map[string]int
	// ready changes the ready frame of a stream, which confirms what was asked otherwise. n counts
	// the streams from 1.
	ready func(n int, ready *transferv1.Ready)
	// tamper replaces the frames of a unit.
	tamper func(unit string, frames []*transferv1.ExportResponse) []*transferv1.ExportResponse
	opened []*transferv1.ExportRequest_Init
	units  []string // the units asked for, in order
	// breakAfter fails the stream after that many frames of a unit; 0 never does.
	breakAfter int
	mu         sync.Mutex
	active     int
	maxActive  int
}

func (l *logNodes) export(_ *fakeLiaison, init *transferv1.ExportRequest_Init, stream transferv1.ExportService_ExportServer) error {
	l.mu.Lock()
	l.opened = append(l.opened, init)
	n := len(l.opened)
	l.active++
	l.maxActive = max(l.maxActive, l.active)
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.active--
		l.mu.Unlock()
	}()
	ready := &transferv1.Ready{
		Selection: proto.Clone(init.GetSelection()).(*transferv1.Selection), MaxRows: init.MaxRows, MaxTotalBytes: init.MaxTotalBytes,
	}
	if l.ready != nil {
		l.ready(n, ready)
	}
	if err := stream.Send(&transferv1.ExportResponse{Frame: &transferv1.ExportResponse_Ready{Ready: ready}}); err != nil {
		return err
	}
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		unit := init.GetTargetNode() + "/" + req.GetSegment().GetSegmentSuffix()
		l.mu.Lock()
		l.units = append(l.units, unit)
		l.mu.Unlock()
		frames := logFrames(init, req.GetSegment(), l.rows[unit])
		if l.tamper != nil {
			frames = l.tamper(unit, frames)
		}
		for i, frame := range frames {
			if l.breakAfter > 0 && i == l.breakAfter {
				return status.Error(codes.Unavailable, "the node went away")
			}
			if err = stream.Send(frame); err != nil {
				return err
			}
		}
	}
}

// logFrames are the frames of a unit of one shard that holds rows rows, cut by the limits of init.
func logFrames(init *transferv1.ExportRequest_Init, unit *transferv1.SegmentUnit, rows int) []*transferv1.ExportResponse {
	res := &transferv1.SelectionResult{TupleRows: make([]uint64, len(init.GetSelection().GetTuples()))}
	var content bytes.Buffer
	for i := range rows {
		add := fmt.Sprintf(logRow, i)
		if i == 0 {
			add = logHeader + add
		}
		if res.Rows == init.GetMaxRows() {
			res.StoppedBy = transferv1.Limit_LIMIT_ROWS
			break
		}
		if uint64(content.Len()+len(add)) > init.GetMaxTotalBytes() {
			res.StoppedBy = transferv1.Limit_LIMIT_BYTES
			break
		}
		content.WriteString(add)
		res.Rows++
	}
	res.TupleRows[0], res.Bytes = res.Rows, uint64(content.Len())
	frames := []*transferv1.ExportResponse{wireUnitStarted()}
	if res.Rows > 0 {
		frames = append(frames, wireFile(logFile(unit.GetSegmentSuffix(), 1, content.Bytes(), res.Rows))...)
	}
	return append(frames, wireLogFinished(res))
}

func logFile(suffix string, seq int, content []byte, rows uint64) fakeFile {
	return fakeFile{
		path:    fmt.Sprintf("stream/%s/seg-%s/shard-0-%05d.csv", logGroup, suffix, seq),
		content: content, rows: map[string]uint64{"log": rows}, revs: map[string]int64{"log": logRevision},
	}
}

func wireLogFinished(res *transferv1.SelectionResult) *transferv1.ExportResponse {
	return &transferv1.ExportResponse{Frame: &transferv1.ExportResponse_UnitFinished{UnitFinished: &transferv1.UnitFinished{Selection: res}}}
}

const (
	unitA21 = nodeA + "/20261221"
	unitA22 = nodeA + "/20261222"
	unitB21 = nodeB + "/20261221"
	unitB22 = nodeB + "/20261222"
)

// exampleNodes holds 4 and 5 rows on node a and 3 and 2 rows on node b, on 21 and 22 December.
func exampleNodes() *logNodes {
	return &logNodes{rows: map[string]int{unitA21: 4, unitA22: 5, unitB21: 3, unitB22: 2}}
}

// newLogReader returns a reader of the four units of l with the given limits.
func newLogReader(t *testing.T, l *logNodes, maxRows, maxBytes uint64) (*selectedReader, []selectedUnit) {
	t.Helper()
	f := newFakeLiaison()
	f.exportScript = l.export
	addr := serveLiaison(t, f)
	inWindow := [2]int64{at(10, 0), at(10, 1)}
	sel := logSelection()
	sel.Begin, sel.End = at(-24, 0), at(24, 0)
	var jobs []*nodeJob
	for _, node := range []string{nodeA, nodeB} {
		jobs = append(jobs, &nodeJob{
			nodeID: node, dir: manifest.NodeDir(node), units: []*plannedUnit{logUnit("20261222", inWindow), logUnit("20261221", inWindow)},
		})
	}
	units, err := selectUnits(jobs, sel, map[string]string{nodeA: "UTC", nodeB: "UTC"})
	require.NoError(t, err)
	return &selectedReader{
		init: &transferv1.ExportRequest_Init{
			SessionId: strings.Repeat("a", 32), Format: transferv1.Format_FORMAT_CSV, Compress: transferv1.Compress_COMPRESS_NONE, Selection: sel,
		},
		prog: output.NewProgress(io.Discard, nil, ""), log: io.Discard, output: t.TempDir(),
		liaisons: []*cluster.Liaison{{Addr: addr, Conn: dial(t, addr)}},
		rowsLeft: maxRows, bytesLeft: maxBytes,
	}, units
}

// onDisk adds up the sizes of every file under dir, temporary ones included.
func onDisk(t *testing.T, dir string) uint64 {
	t.Helper()
	var sum uint64
	require.NoError(t, filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, infoErr := d.Info()
		if infoErr == nil {
			sum += uint64(info.Size())
		}
		return infoErr
	}))
	return sum
}

// The sizes are 41, 33, 49 and 25 bytes in reading order, 148 together.
func TestSelectedReader_SharesTheLimits(t *testing.T) {
	const noLimit = math.MaxUint32
	const none, byRows, byBytes = transferv1.Limit_LIMIT_UNSPECIFIED, transferv1.Limit_LIMIT_ROWS, transferv1.Limit_LIMIT_BYTES
	type unitRows struct {
		rows uint64
		stop transferv1.Limit
	}
	for _, tc := range []struct {
		name     string
		want     []unitRows // in reading order; the units after them are not collected
		maxRows  uint64
		maxBytes uint64
	}{
		{name: "more than enough", maxRows: 100, maxBytes: noLimit, want: []unitRows{{4, none}, {3, none}, {5, none}, {2, none}}},
		{name: "exactly every row", maxRows: 14, maxBytes: noLimit, want: []unitRows{{4, none}, {3, none}, {5, none}, {2, none}}},
		{name: "one row short", maxRows: 13, maxBytes: noLimit, want: []unitRows{{4, none}, {3, none}, {5, none}, {1, byRows}}},
		{name: "stopped in the third unit", maxRows: 10, maxBytes: noLimit, want: []unitRows{{4, none}, {3, none}, {3, byRows}}},
		{name: "used up at the end of a unit", maxRows: 7, maxBytes: noLimit, want: []unitRows{{4, none}, {3, none}}},
		{name: "exactly every byte", maxRows: noLimit, maxBytes: 148, want: []unitRows{{4, none}, {3, none}, {5, none}, {2, none}}},
		{name: "one byte short", maxRows: noLimit, maxBytes: 147, want: []unitRows{{4, none}, {3, none}, {5, none}, {1, byBytes}}},
		{name: "no room for a header and a row", maxRows: noLimit, maxBytes: 90, want: []unitRows{{4, none}, {3, none}, {0, byBytes}}},
		{name: "bytes used up at the end of a unit", maxRows: noLimit, maxBytes: 74, want: []unitRows{{4, none}, {3, none}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := exampleNodes()
			r, units := newLogReader(t, l, tc.maxRows, tc.maxBytes)
			require.NoError(t, r.confirm(t.Context(), units))
			require.Empty(t, l.units, "no unit is asked for while the nodes confirm")
			require.Len(t, l.opened, 2, "each node confirms once")
			require.NoError(t, r.read(t.Context(), units))

			require.Equal(t, []string{unitA21, unitB21, unitA22, unitB22}[:len(tc.want)], l.units)
			require.Equal(t, 1, l.maxActive, "one stream at a time")
			rowsLeft, bytesLeft := tc.maxRows, tc.maxBytes
			for i, u := range units {
				if i >= len(tc.want) {
					require.Nil(t, u.result, "unit %d was not read", i)
					continue
				}
				init := l.opened[2+i]
				require.Equal(t, rowsLeft, init.GetMaxRows(), "unit %d is allowed what the ones before it left", i)
				require.Equal(t, bytesLeft, init.GetMaxTotalBytes())
				require.Equal(t, tc.want[i].rows, u.result.GetRows(), "unit %d", i)
				require.Equal(t, tc.want[i].stop, u.result.GetStoppedBy(), "unit %d", i)
				rowsLeft -= u.result.GetRows()
				bytesLeft -= u.result.GetBytes()
			}
			written := onDisk(t, r.output)
			require.LessOrEqual(t, written, tc.maxBytes)
			require.Equal(t, tc.maxBytes-bytesLeft, written)
		})
	}
}

func TestSelectedReader_EveryNodeConfirmsBeforeAnyUnit(t *testing.T) {
	t.Run("an old node next to a new one", func(t *testing.T) {
		l := exampleNodes()
		l.ready = func(n int, ready *transferv1.Ready) {
			if n == 2 {
				proto.Reset(ready)
			}
		}
		r, units := newLogReader(t, l, 100, 1000)
		err := r.confirm(t.Context(), units)
		require.ErrorContains(t, err, nodeB)
		require.ErrorContains(t, err, "older version")
		require.Equal(t, exitcode.ExitRuntime, exitcode.For(err))
		require.Empty(t, l.units)
		require.Zero(t, onDisk(t, r.output))
	})
	t.Run("a node that changes its mind", func(t *testing.T) {
		l := exampleNodes()
		l.ready = func(n int, ready *transferv1.Ready) {
			if n == 4 { // the stream of the second unit
				ready.MaxRows = nil
			}
		}
		r, units := newLogReader(t, l, 100, 1000)
		require.NoError(t, r.confirm(t.Context(), units))
		err := r.read(t.Context(), units)
		require.ErrorContains(t, err, "confirmed another selection")
		require.Equal(t, []string{unitA21}, l.units, "the unit is not sent")
	})
}

// The second unit lies: with 60 bytes and 6 rows in all, the first one leaves it 19 bytes and 2
// rows. Whatever it sends, no more than 60 bytes reach the disk and the run ends there.
func TestSelectedReader_HoldsNodesToWhatTheyConfirmed(t *testing.T) {
	const suffix = "20261221"
	started := wireUnitStarted()
	row := []byte(logHeader + "log,000\n") // 17 bytes
	honest := &transferv1.SelectionResult{TupleRows: []uint64{1, 0}, Rows: 1, Bytes: 17}
	result := func(change func(*transferv1.SelectionResult)) *transferv1.ExportResponse {
		res := proto.Clone(honest).(*transferv1.SelectionResult)
		change(res)
		return wireLogFinished(res)
	}
	file := func(f fakeFile, last ...*transferv1.ExportResponse) []*transferv1.ExportResponse {
		return append(append([]*transferv1.ExportResponse{started}, wireFile(f)...), last...)
	}
	good := logFile(suffix, 1, row, 1)
	otherStream := good
	otherStream.rows = map[string]uint64{"event": 1}
	segmentLevel := good
	segmentLevel.segLevel = true
	drip := []*transferv1.ExportResponse{started, wireFileStarted(good.path, 0, false)}
	for range 1000 {
		drip = append(drip, wireChunk([]byte("x")))
	}
	for _, tc := range []struct {
		name   string
		says   string
		frames []*transferv1.ExportResponse
	}{
		{name: "one chunk over the bytes", says: "a chunk of 20 bytes after 0 bytes, over the 19 bytes", frames: []*transferv1.ExportResponse{
			started, wireFileStarted(good.path, 0, false), wireChunk(make([]byte, 20)),
		}},
		{name: "many small chunks", says: "a chunk of 1 bytes after 19 bytes, over the 19 bytes", frames: drip},
		{name: "more rows than allowed", says: "3 rows after 0 rows, over the 2 rows", frames: file(logFile(suffix, 1, row, 3), wireLogFinished(honest))},
		{name: "a row count that overflows", says: "over the 2 rows", frames: file(logFile(suffix, 1, row, math.MaxUint64), wireLogFinished(honest))},
		{name: "rows of another stream", says: "another stream", frames: file(otherStream, wireLogFinished(honest))},
		{name: "a second file", says: "a second file of shard 0", frames: file(good,
			append(wireFile(logFile(suffix, 2, nil, 0)), wireLogFinished(honest))...)},
		{name: "a segment-level file", says: "segment-level file", frames: file(segmentLevel, wireLogFinished(honest))},
		{name: "no result", says: "no result of the selection", frames: file(good, wireUnitFinished())},
		{name: "one tuple too few", says: "row counts of 1 tuples", frames: file(good, result(func(r *transferv1.SelectionResult) { r.TupleRows = []uint64{1} }))},
		{name: "a wrong total of rows", says: "2 rows in total", frames: file(good, result(func(r *transferv1.SelectionResult) { r.Rows = 2 }))},
		{name: "too few rows of the tuples", says: "0 rows of the tuples", frames: file(good, result(func(r *transferv1.SelectionResult) { r.TupleRows[0] = 0 }))},
		{name: "rows of the tuples that overflow to the right sum", says: "more rows of the tuples", frames: file(good,
			result(func(r *transferv1.SelectionResult) { r.TupleRows = []uint64{math.MaxUint64, 2} }))},
		{name: "a wrong total of bytes", says: "16 bytes in total, but 17 bytes were received", frames: file(good,
			result(func(r *transferv1.SelectionResult) { r.Bytes = 16 }))},
		{name: "a stop at the row limit before it", says: "after 1 of 2 rows", frames: file(good,
			result(func(r *transferv1.SelectionResult) { r.StoppedBy = transferv1.Limit_LIMIT_ROWS }))},
		{name: "a stop at a limit nobody knows", says: "unknown limit 9", frames: file(good,
			result(func(r *transferv1.SelectionResult) { r.StoppedBy = 9 }))},
		{name: "two ends of the unit", says: "after the last unit", frames: file(good, wireLogFinished(honest), wireLogFinished(honest))},
		{name: "a wrong checksum", says: "is corrupt", frames: []*transferv1.ExportResponse{
			started, wireFileStarted(good.path, 0, false), wireChunk(row), {Frame: &transferv1.ExportResponse_FileFinished{FileFinished: &transferv1.FileFinished{
				Bytes: 17, Crc32: crc32.ChecksumIEEE(row) + 1, RowCounts: good.rows,
			}}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := exampleNodes()
			l.tamper = func(unit string, frames []*transferv1.ExportResponse) []*transferv1.ExportResponse {
				if unit == unitB21 {
					return tc.frames
				}
				return frames
			}
			r, units := newLogReader(t, l, 6, 60)
			// A client that let the frames pass would wait for the rest of a unit that never comes.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.NoError(t, r.confirm(ctx, units))
			err := r.read(ctx, units)
			require.ErrorContains(t, err, tc.says)
			require.ErrorContains(t, err, nodeB)
			require.Equal(t, exitcode.ExitRuntime, exitcode.For(err))
			require.LessOrEqual(t, onDisk(t, r.output), uint64(60))
			require.Equal(t, []string{unitA21, unitB21}, l.units, "nothing is read after it")
			require.NotNil(t, units[0].result)
			require.Nil(t, units[1].result, "a unit that failed has no result")
		})
	}
}

// Opening a stream may be repeated; once a unit was asked for, a second try could write rows twice.
func TestSelectedReader_DoesNotRepeatABrokenUnit(t *testing.T) {
	for _, after := range []int{1, 2, 3, 4} {
		t.Run(fmt.Sprintf("after %d frames", after), func(t *testing.T) {
			l := exampleNodes()
			l.breakAfter = after
			r, units := newLogReader(t, l, 100, 1000)
			require.NoError(t, r.confirm(t.Context(), units))
			err := r.read(t.Context(), units)
			require.ErrorContains(t, err, "the node went away")
			require.Equal(t, []string{unitA21}, l.units)
			require.Len(t, l.opened, 3, "two streams to confirm and one to read")
			require.Nil(t, units[0].result)
		})
	}
}

// A warning costs its line in the manifest: 60 bytes to name the node and the unit, 8 for the
// line and its own length.
func TestUnitGuard_CountsWarningsAsTheManifestHoldsThem(t *testing.T) {
	u := logUnit("20261221")
	line, err := resume.EncodeJSON(struct {
		Warnings []string `json:"warnings"`
	}{Warnings: []string{unitWarning(nodeA, u, "abc"), "last"}})
	require.NoError(t, err)
	require.Len(t, strings.SplitAfter(string(line), "\n")[2], 71)
	for _, tc := range []struct {
		name     string
		warnings []string
		limit    uint64
		fits     bool
	}{
		{name: "exactly one", warnings: []string{"abc"}, limit: 71, fits: true},
		{name: "one byte short", warnings: []string{"abc"}, limit: 70},
		{name: "empty ones are not free", warnings: make([]string, 10), limit: 679},
		{name: "exactly ten empty ones", warnings: make([]string, 10), limit: 680, fits: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newUnitGuard(&transferv1.ExportRequest_Init{Selection: logSelection()}, 1, 1, allowance.New("the metadata", tc.limit))
			var exceeded *allowance.ExceededError
			require.Equal(t, !tc.fits, errors.As(g.addWarnings(nodeA, u, tc.warnings), &exceeded))
			require.LessOrEqual(t, g.metadata.Used(), tc.limit)
		})
	}
}

func TestSelectedReader_BoundsWhatItKeepsOfTheUnits(t *testing.T) {
	const warning = "dropped 1 rows: stream rows without series metadata"
	read := func(limit uint64, warnings ...string) (*selectedReader, []selectedUnit, error) {
		l := exampleNodes()
		l.tamper = func(_ string, frames []*transferv1.ExportResponse) []*transferv1.ExportResponse {
			frames[len(frames)-1].GetUnitFinished().Warnings = warnings
			return frames
		}
		r, units := newLogReader(t, l, 100, 1000)
		r.metadata = allowance.New("the metadata", limit)
		require.NoError(t, r.confirm(t.Context(), units))
		return r, units, r.read(t.Context(), units)
	}
	r, _, err := read(math.MaxUint32)
	require.NoError(t, err)
	quiet := r.metadata.Used()
	require.Positive(t, quiet, "files and results count too")
	r, _, err = read(math.MaxUint32, warning)
	require.NoError(t, err)
	used := r.metadata.Used()
	require.Equal(t, quiet+4*uint64(68+len(warning)), used, "one warning of each of the four units")
	_, units, err := read(used, warning)
	require.NoError(t, err, "exactly what is kept fits")
	require.NotNil(t, units[3].result)

	r, units, err = read(used-1, warning)
	require.ErrorContains(t, err, fmt.Sprintf("the metadata: over the limit of %d bytes; use a narrower time range", used-1))
	require.ErrorContains(t, err, "node "+nodeB+" unit stream/"+logGroup+"/seg-20261222")
	require.NotContains(t, err.Error(), "confirmed", "the node did nothing wrong")
	require.Equal(t, exitcode.ExitRuntime, exitcode.For(err))
	require.LessOrEqual(t, r.metadata.Used(), used-1)
	require.Nil(t, units[3].result)
}

// A plan over its limit ends the create at once, and the session it announced can be released.
func TestCreateSession_BoundsThePlan(t *testing.T) {
	f := newFakeLiaison()
	f.planFrames = []*transferv1.PlanResponse{unitFrame(nodeA, "", "m", 100, 200, 5), unitFrame(nodeB, "", "m", 100, 200, 5)}
	conn := dial(t, serveLiaison(t, f))
	free := allowance.New("the plan", math.MaxUint32)
	_, _, err := CreateSession(t.Context(), conn, nil, SessionOptions{PlanSize: free})
	require.NoError(t, err)
	_, plan, err := CreateSession(t.Context(), conn, nil, SessionOptions{PlanSize: allowance.New("the plan", free.Used())})
	require.NoError(t, err)
	require.Len(t, plan.Frames, 2)

	f.mu.Lock()
	f.createAttempts = 0
	f.mu.Unlock()
	_, _, err = CreateSession(t.Context(), conn, nil, SessionOptions{PlanSize: allowance.New("the plan", free.Used()-1)})
	require.ErrorContains(t, err, "the plan: over the limit")
	require.ErrorContains(t, err, releaseCommand(f.sessionID))
	require.Equal(t, exitcode.ExitRuntime, exitcode.For(err))
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Equal(t, 1, f.createAttempts, "a second try would get the same plan")
}

// A selected export has one file for each shard, at one path. A node that names another could
// make directories of its own on the client, which no limit counts.
func TestSelectedReader_RefusesAFileAtAnotherPath(t *testing.T) {
	const dir = "stream/" + logGroup + "/seg-20261221/"
	for name, rel := range map[string]string{
		"directories of its own":    dir + strings.Repeat("d/", 300) + "shard-0-00001.csv",
		"one directory more":        dir + "d/shard-0-00001.csv",
		"another sequence":          dir + "shard-0-00002.csv",
		"compressed":                dir + "shard-0-00001.csv.gz",
		"another segment":           "stream/" + logGroup + "/seg-20261222/shard-0-00001.csv",
		"the file of another shard": dir + "shard-1-00001.csv",
	} {
		t.Run(name, func(t *testing.T) {
			l := exampleNodes()
			l.tamper = func(unit string, frames []*transferv1.ExportResponse) []*transferv1.ExportResponse {
				if unit == unitB21 {
					return []*transferv1.ExportResponse{wireUnitStarted(), wireFileStarted(rel, 0, false)}
				}
				return frames
			}
			r, units := newLogReader(t, l, 100, 1000)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.NoError(t, r.confirm(ctx, units))
			err := r.read(ctx, units)
			require.ErrorContains(t, err, "whose one file is")
			require.ErrorContains(t, err, nodeB)
			require.Equal(t, exitcode.ExitRuntime, exitcode.For(err))
			require.NoDirExists(t, filepath.Join(r.output, nodesDir, manifest.NodeDir(nodeB), "stream"),
				"nothing is created for a file that is refused, no directory either")
		})
	}
}

// The node was told whether to compress, and the name of its file says which it did.
func TestUnitGuard_FileNameFollowsTheCompression(t *testing.T) {
	u := logUnit("20261221", [2]int64{at(10, 0), at(10, 1)})
	const name = "stream/" + logGroup + "/seg-20261221/shard-0-00001.csv"
	for compress, ext := range map[transferv1.Compress]string{
		transferv1.Compress_COMPRESS_NONE: "", transferv1.Compress_COMPRESS_GZIP: ".gz",
	} {
		init := &transferv1.ExportRequest_Init{Selection: logSelection(), Compress: compress}
		g := newUnitGuard(init, 1, 1, allowance.New("the metadata", 1<<10))
		require.NoError(t, g.startFile(u, &transferv1.FileStarted{RelativePath: name + ext}), "%s", compress)
		g = newUnitGuard(init, 1, 1, allowance.New("the metadata", 1<<10))
		other := map[string]string{"": ".gz", ".gz": ""}[ext]
		require.ErrorContains(t, g.startFile(u, &transferv1.FileStarted{RelativePath: name + other}), "whose one file is", "%s", compress)
		require.Zero(t, g.metadata.Used(), "a file that is refused takes nothing")
	}
}

// The nodes decide how many stage warnings there are and how long they are: each is asked of the
// limit by its size in the manifest, and a node that repeats itself gets one.
func TestStageWarningsWithin(t *testing.T) {
	declared := map[string][]string{"g1": {"hot"}}
	frame := &transferv1.UnitFrame{NodeId: "node1", Stage: "warm", Units: []*transferv1.UnitInventory{
		segmentUnit("g1"), segmentUnit("g1"), segmentUnit("gone"), segmentUnit("gone"),
	}}
	result := &cluster.PlanResult{Frames: []*transferv1.UnitFrame{frame, frame}}
	want := []string{
		`node node1 reports group "gone" which is not in the schema`,
		`node node1 reports stage "warm" for group "g1"; the schema declares [hot]`,
	}
	cost := uint64(len(want[0])+len(want[1])) + 2*jsonLineOverhead
	size := allowance.New("the metadata", cost)
	got, err := stageWarningsWithin(declared, result, size)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, cost, size.Used(), "each warning once, however often the node repeats it")
	require.Equal(t, want, stageWarnings(declared, result), "the same without a limit")

	var exceeded *allowance.ExceededError
	got, err = stageWarningsWithin(declared, result, allowance.New("the metadata", cost-1))
	require.ErrorAs(t, err, &exceeded)
	require.Nil(t, got)
}

// A data node sets the stage of its units. The manifest must not copy it for each unit, and not
// for each comparison when it sorts them.
func TestFillManifest_DoesNotCopyTheStageForEachUnit(t *testing.T) {
	const units = 400
	stage := strings.Repeat("s", 256<<10)
	job := &nodeJob{nodeID: nodeA, dir: manifest.NodeDir(nodeA)}
	for i := range units {
		u := logUnit(fmt.Sprintf("%08d", units-i), [2]int64{at(10, 0), at(10, 1)})
		u.stage = stage
		job.units = append(job.units, u)
	}
	m := &manifest.Manifest{Format: manifest.FormatCSV}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fillManifest(m, map[string]string{nodeA: "UTC"}, []*nodeJob{job})
	runtime.ReadMemStats(&after)
	require.Len(t, m.Units, units)
	for i, mu := range m.Units {
		require.Equal(t, fmt.Sprintf("%08d", i+1), mu.Segment, "in the order of the segments")
	}
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(4*len(stage)), "the stage is copied for the units")
}

// A property unit is named by its catalog and group alone. A segment that a node reports with
// that catalog, no stage and no suffix has the same four values and is still a unit of its own.
func TestFillManifest_PropertyUnitAndASegmentOfThatCatalogStayApart(t *testing.T) {
	job := &nodeJob{nodeID: nodeA, dir: manifest.NodeDir(nodeA), units: []*plannedUnit{
		{property: &transferv1.PropertyInventory{Group: "g"}},
		{segment: &transferv1.SegmentInventory{Unit: &transferv1.SegmentUnit{Catalog: commonv1.Catalog_CATALOG_PROPERTY, Group: "g"}}},
	}}
	m := &manifest.Manifest{Format: manifest.FormatCSV}
	fillManifest(m, map[string]string{nodeA: "UTC"}, []*nodeJob{job})
	require.Len(t, m.Units, 2)
}
