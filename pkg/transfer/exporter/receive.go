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
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/cluster"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/artifactpath"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
	"github.com/apache/skywalking-banyandb/pkg/transfer/schemasync"
)

// plannedUnit is one unit a node exports: a segment unit (stream, measure, trace) or a
// property group's shards on that node, and what the node streamed for it.
type plannedUnit struct {
	segment  *transferv1.SegmentInventory
	property *transferv1.PropertyInventory
	stage    string
	files    []receivedFile
	warnings []string
	elapsed  time.Duration
	// done marks a unit a previous run finished; it is not exported again.
	done bool
}

// receivedFile is one file written and verified, with where it belongs in the manifest.
type receivedFile struct {
	rowCounts    map[string]uint64
	file         manifest.File
	shardID      uint32
	segmentLevel bool
}

// plannedParts is the number of parts the session Plan counted in the unit's shards.
func (u *plannedUnit) plannedParts() uint32 {
	var parts uint32
	for _, s := range u.segment.GetShards() {
		parts += s.GetPartsCount()
	}
	return parts
}

func (u *plannedUnit) catalog() commonv1.Catalog {
	if u.property != nil {
		return commonv1.Catalog_CATALOG_PROPERTY
	}
	return u.segment.GetUnit().GetCatalog()
}

func (u *plannedUnit) group() string {
	if u.property != nil {
		return u.property.GetGroup()
	}
	return u.segment.GetUnit().GetGroup()
}

// label names the unit in messages: catalog/group[/seg-suffix].
func (u *plannedUnit) label() string { return u.name("/") }

// displayName names the unit in progress lines: catalog/group[ seg-suffix].
func (u *plannedUnit) displayName() string { return u.name(" ") }

// name is catalog/group, followed by sep and the segment for a segment unit.
func (u *plannedUnit) name(sep string) string {
	n := transfer.CatalogName(u.catalog()) + "/" + u.group()
	if u.segment != nil {
		n += sep + "seg-" + u.segment.GetUnit().GetSegmentSuffix()
	}
	return n
}

// request is the Export frame asking for this unit: the Plan's segment unit unchanged, or a
// property unit with the shards the node reported.
func (u *plannedUnit) request() *transferv1.ExportRequest {
	if u.property != nil {
		return &transferv1.ExportRequest{Frame: &transferv1.ExportRequest_Property{
			Property: &transferv1.PropertyUnit{Group: u.property.GetGroup(), ShardIds: u.shardIDs()},
		}}
	}
	return &transferv1.ExportRequest{Frame: &transferv1.ExportRequest_Segment{Segment: u.segment.GetUnit()}}
}

// shardIDs are the shards the unit asks for.
func (u *plannedUnit) shardIDs() []uint32 {
	if u.property == nil {
		return u.segment.GetUnit().GetShardIds()
	}
	shards := make([]uint32, 0, len(u.property.GetShards()))
	for _, s := range u.property.GetShards() {
		shards = append(shards, s.GetShardId())
	}
	return shards
}

// pathPrefix is the prefix every relative path of this unit must start with.
func (u *plannedUnit) pathPrefix() string {
	return transfer.CatalogName(u.catalog()) + "/" + artifactpath.EscapeComponent(u.group()) + "/"
}

// nodeJob is everything one worker exports from one data node.
type nodeJob struct {
	nodeID string
	dir    string
	units  []*plannedUnit
}

// nodeExport drives one node's Export stream. It starts on liaisons[next] and moves to the
// following liaison each time opening the stream is refused.
type nodeExport struct {
	job      *nodeJob
	init     *transferv1.ExportRequest_Init
	schema   *schemasync.Result // nil when the schema is not exported
	idle     *idleTimer
	progress *nodeProgress
	track    *tracker   // records the units in the progress file; nil records nothing
	guard    *unitGuard // holds the node to its selection and limits; nil for an export without them
	log      io.Writer
	root     string // <output>/nodes/<node-dir>
	relRoot  string // nodes/<node-dir>
	liaisons []*cluster.Liaison
	next     int
	retryFor time.Duration
	idleFor  time.Duration
}

// liaison is the liaison the next open attempt goes through.
func (n *nodeExport) liaison() *cluster.Liaison { return n.liaisons[n.next%len(n.liaisons)] }

// run opens the stream, exports every unit in order and closes it cleanly.
func (n *nodeExport) run(ctx context.Context) error {
	streamCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	errIdle := fmt.Errorf("node %s sent nothing for %s (--node-idle-timeout)", n.job.nodeID, n.idleFor)
	n.idle = newIdleTimer(n.idleFor, func() { cancel(errIdle) })
	defer n.idle.stop()
	err := n.export(streamCtx)
	if err != nil && context.Cause(streamCtx) == errIdle { //nolint:errorlint // identity of our own sentinel
		return exitcode.Exit(exitcode.ExitRuntime, "%w", errIdle)
	}
	if status.Code(err) == codes.FailedPrecondition && n.sessionGone(ctx) {
		// The node no longer holds the session (released, preempted or expired), at the init of
		// the stream or while it read a unit: the session is lost like one the heartbeat finds gone.
		return exitcode.Exit(exitcode.ExitRuntime, "%w", sessionLostError{err})
	}
	return err
}

// sessionGone asks the node's session with a heartbeat after its stream failed with
// FAILED_PRECONDITION, which a node answers for other reasons than a lost session too (a catalog
// the format cannot encode, say): only a heartbeat that finds the session gone says it is. A
// heartbeat that fails otherwise settles nothing, and the stream's own error stands.
func (n *nodeExport) sessionGone(ctx context.Context) bool {
	err := HeartbeatOnce(ctx, n.liaisons[0].Conn, n.init.GetSessionId(), OnlyNodes([]string{n.job.nodeID}))
	return heartbeatLost(err)
}

func (n *nodeExport) export(ctx context.Context) error {
	stream, err := n.open(ctx)
	if err != nil {
		return err
	}
	// The node produces one unit at a time in request order; the next request is queued ahead
	// of the unit being received, so a unit starts without waiting for a round trip.
	units := n.job.units
	// io.EOF means the node ended the stream; receiving the unit being read reports why.
	send := func(u *plannedUnit) error {
		if sendErr := stream.Send(u.request()); sendErr != nil && !errors.Is(sendErr, io.EOF) {
			return n.streamErr(stream, "send unit "+u.label(), sendErr)
		}
		return nil
	}
	if len(units) > 0 {
		if err = send(units[0]); err != nil {
			return err
		}
	}
	for i, u := range units {
		if i+1 < len(units) {
			if err = send(units[i+1]); err != nil {
				return err
			}
		}
		n.idle.touch()
		n.track.unitStarted(n.job.nodeID, u)
		if err = n.receiveUnit(stream, u); err != nil {
			return err
		}
		n.track.unitFinished(n.job.nodeID, u)
	}
	if err = stream.CloseSend(); err != nil {
		return fmt.Errorf("node %s: close the export stream: %w", n.job.nodeID, err)
	}
	resp, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("node %s: end of export stream: %w", n.job.nodeID, err)
	}
	return exitcode.Exit(exitcode.ExitRuntime, "node %s: unexpected %T frame after the last unit", n.job.nodeID, resp.GetFrame())
}

// streamErr turns a Send failure into the stream's status: Send reports io.EOF when the
// server ended the stream, and the reason comes from Recv.
func (n *nodeExport) streamErr(stream transferv1.ExportService_ExportClient, what string, err error) error {
	if errors.Is(err, io.EOF) {
		if _, recvErr := stream.Recv(); recvErr != nil && !errors.Is(recvErr, io.EOF) {
			err = recvErr
		}
	}
	return fmt.Errorf("node %s: %s: %w", n.job.nodeID, what, err)
}

// open opens the Export stream and waits for ready. UNAVAILABLE, RESOURCE_EXHAUSTED and
// NOT_FOUND (a liaison that cannot see the node) move on to the next liaison and are retried
// with a doubling back-off until the retry window (--send-retry-timeout) is used up.
func (n *nodeExport) open(ctx context.Context) (transferv1.ExportService_ExportClient, error) {
	deadline := time.Now().Add(n.retryFor)
	backoff := transfer.RetryBase
	for {
		via := n.liaison()
		stream, err := n.openOnce(ctx, via)
		if err == nil {
			return stream, nil
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("node %s: open export stream: %w", n.job.nodeID, context.Cause(ctx))
		}
		code := status.Code(err)
		if (code != codes.ResourceExhausted && code != codes.Unavailable && code != codes.NotFound) || time.Now().Add(backoff).After(deadline) {
			return nil, err
		}
		n.next++
		nodeRetry(n.log, n.job.nodeID, via.Addr, code.String(), n.liaison().Addr, backoff)
		n.idle.pause()
		if err = transfer.SleepCtx(ctx, backoff); err != nil {
			return nil, fmt.Errorf("node %s: waiting to retry the export stream: %w", n.job.nodeID, err)
		}
		n.idle.resume()
		backoff = transfer.NextBackoff(backoff)
	}
}

// openOnce opens the stream through one liaison and waits for the ready frame.
func (n *nodeExport) openOnce(ctx context.Context, via *cluster.Liaison) (transferv1.ExportService_ExportClient, error) {
	n.idle.touch()
	stream, err := transferv1.NewExportServiceClient(via.Conn).Export(ctx)
	if err != nil {
		return nil, fmt.Errorf("node %s: open export stream via %s: %w", n.job.nodeID, via.Addr, cluster.Unsupported(err))
	}
	if err = stream.Send(&transferv1.ExportRequest{Frame: &transferv1.ExportRequest_Init_{Init: n.init}}); err != nil {
		return nil, n.streamErr(stream, "send init via "+via.Addr, cluster.Unsupported(err))
	}
	resp, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = errors.New("stream ended before ready")
		}
		return nil, fmt.Errorf("node %s: export init via %s: %w", n.job.nodeID, via.Addr, cluster.Unsupported(err))
	}
	if resp.GetReady() == nil {
		return nil, exitcode.Exit(exitcode.ExitRuntime, "node %s: the first export frame must be ready, got %T", n.job.nodeID, resp.GetFrame())
	}
	if n.guard != nil {
		if err = checkConfirmed(n.init, resp.GetReady()); err != nil {
			return nil, err
		}
	}
	n.idle.touch()
	return stream, nil
}

// receiveUnit reads the frames of one unit until unit_finished, writing and verifying its
// files, timing the unit and reporting the progress.
func (n *nodeExport) receiveUnit(stream transferv1.ExportService_ExportClient, u *plannedUnit) (err error) {
	var cur *partialFile
	defer func() {
		if cur != nil {
			cur.abandon()
		}
	}()
	started := false
	var start time.Time
	orderErr := func(frame any) error {
		return exitcode.Exit(exitcode.ExitRuntime, "node %s unit %s: unexpected %T frame", n.job.nodeID, u.label(), frame)
	}
	// The switch checks the order of the frames. What a frame may hold is checked by the method it
	// goes to, which asks the guard before it writes or keeps anything.
	for {
		resp, recvErr := stream.Recv()
		if recvErr != nil {
			if errors.Is(recvErr, io.EOF) {
				return exitcode.Exit(exitcode.ExitRuntime, "node %s unit %s: the stream ended before unit_finished", n.job.nodeID, u.label())
			}
			return fmt.Errorf("node %s unit %s: %w", n.job.nodeID, u.label(), recvErr)
		}
		n.idle.touch()
		switch f := resp.GetFrame().(type) {
		case *transferv1.ExportResponse_UnitStarted:
			if started {
				return orderErr(f)
			}
			started, start = true, time.Now()
			if err = n.receiveUnitStarted(u, f.UnitStarted); err != nil {
				return err
			}
		case *transferv1.ExportResponse_FileStarted:
			if !started || cur != nil {
				return orderErr(f)
			}
			if cur, err = n.receiveFileStarted(u, f.FileStarted); err != nil {
				return err
			}
		case *transferv1.ExportResponse_Chunk:
			if cur == nil {
				return orderErr(f)
			}
			if err = n.receiveChunk(u, cur, f.Chunk); err != nil {
				return err
			}
		case *transferv1.ExportResponse_FileFinished:
			if cur == nil {
				return orderErr(f)
			}
			if err = n.receiveFileFinished(u, cur, f.FileFinished); err != nil {
				return err
			}
			cur = nil
		case *transferv1.ExportResponse_UnitFinished:
			if !started || cur != nil {
				return orderErr(f)
			}
			return n.receiveUnitFinished(u, f.UnitFinished, start)
		default:
			return orderErr(f)
		}
	}
}

// refused is the failure of a unit whose frame the guard did not let through: a limit of the
// client, or a node that sent what it had confirmed not to send.
func (n *nodeExport) refused(u *plannedUnit, guardErr error) error {
	var exceeded *allowance.ExceededError
	if errors.As(guardErr, &exceeded) {
		return exitcode.Exit(exitcode.ExitRuntime, "node %s unit %s: %w", n.job.nodeID, u.label(), guardErr)
	}
	return exitcode.Exit(exitcode.ExitRuntime, "node %s unit %s: the node confirmed the selection and the limits but sent %w", n.job.nodeID, u.label(), guardErr)
}

func (n *nodeExport) receiveUnitStarted(u *plannedUnit, f *transferv1.UnitStarted) error {
	// The session Plan inventoried the same snapshot, so a different part count means a
	// part vanished from it (or appeared) in between: a consistency check, not a guarantee.
	if got, want := f.GetTotalParts(), u.plannedParts(); u.segment != nil && got != want {
		return exitcode.Exit(exitcode.ExitRuntime, "node %s unit %s: the snapshot holds %d parts, the session plan counted %d; export again",
			n.job.nodeID, u.label(), got, want)
	}
	n.progress.unitStarted(u, f.GetTotalShards(), f.GetTotalParts())
	return nil
}

// receiveFileStarted opens the file that the frame starts, after the guard let the frame through.
func (n *nodeExport) receiveFileStarted(u *plannedUnit, f *transferv1.FileStarted) (*partialFile, error) {
	if err := n.guard.startFile(u, f); err != nil {
		return nil, n.refused(u, err)
	}
	cur, err := n.startFile(u, f)
	if err != nil {
		return nil, err
	}
	n.progress.fileStarted(cur.rel, f.GetShardId(), f.GetShardIndex(), f.GetSegmentLevel())
	return cur, nil
}

// receiveChunk writes a chunk to the file being received, after the guard let it through.
func (n *nodeExport) receiveChunk(u *plannedUnit, cur *partialFile, f *transferv1.DataChunk) error {
	if err := n.guard.addChunk(len(f.GetContent())); err != nil {
		return n.refused(u, err)
	}
	if err := cur.write(f.GetContent()); err != nil {
		return fmt.Errorf("node %s: write %s: %w", n.job.nodeID, cur.tmp, err)
	}
	n.progress.chunk(len(f.GetContent()), f.GetRows())
	return nil
}

// receiveFileFinished puts the received file in its place, after the guard let the frame through.
func (n *nodeExport) receiveFileFinished(u *plannedUnit, cur *partialFile, f *transferv1.FileFinished) error {
	if err := n.guard.finishFile(f); err != nil {
		return n.refused(u, err)
	}
	rf, err := n.finishFile(u, cur, f)
	if err != nil {
		return err
	}
	u.files = append(u.files, rf)
	n.progress.fileFinished(rf.rowCounts, rf.file.Bytes)
	return nil
}

// receiveUnitFinished ends a unit that started at start, after the guard let its result and its
// warnings through.
func (n *nodeExport) receiveUnitFinished(u *plannedUnit, f *transferv1.UnitFinished, start time.Time) error {
	if err := n.guard.finishUnit(f.GetSelection()); err != nil {
		return n.refused(u, err)
	}
	if err := n.guard.addWarnings(n.job.nodeID, u, f.GetWarnings()); err != nil {
		return n.refused(u, err)
	}
	u.warnings = append(u.warnings, f.GetWarnings()...)
	u.elapsed = time.Since(start)
	n.progress.unitFinished(u.elapsed)
	return nil
}

// partialFile is the .tmp file being received.
type partialFile struct {
	f            *os.File
	crc          hash.Hash32
	tmp, final   string
	rel          string // slash path relative to the node directory
	size         uint64
	shardID      uint32
	segmentLevel bool
}

func (p *partialFile) write(b []byte) error {
	if _, err := p.f.Write(b); err != nil {
		return err
	}
	_, _ = p.crc.Write(b)
	p.size += uint64(len(b))
	return nil
}

// abandon closes the file and leaves the .tmp in place for inspection; it is never renamed.
func (p *partialFile) abandon() { _ = p.f.Close() }

// safeRelativePath checks a node-supplied relative path: it must be relative, free of ".."
// and backslashes, and lie under the unit's <catalog>/<group>/ prefix. It returns the cleaned
// slash path.
func safeRelativePath(raw, prefix string) (string, error) {
	if raw == "" {
		return "", errors.New("empty relative path")
	}
	if strings.Contains(raw, `\`) || path.IsAbs(raw) || filepath.IsAbs(raw) || filepath.VolumeName(raw) != "" {
		return "", fmt.Errorf("relative path %q is not a relative slash path", raw)
	}
	for _, part := range strings.Split(raw, "/") {
		if part == ".." {
			return "", fmt.Errorf("relative path %q leaves its directory", raw)
		}
	}
	clean := path.Clean(raw)
	if !strings.HasPrefix(clean, prefix) || clean == strings.TrimSuffix(prefix, "/") {
		return "", fmt.Errorf("relative path %q is outside %s", raw, prefix)
	}
	return clean, nil
}

func (n *nodeExport) startFile(u *plannedUnit, fs *transferv1.FileStarted) (*partialFile, error) {
	rel, err := safeRelativePath(fs.GetRelativePath(), u.pathPrefix())
	if err != nil {
		return nil, exitcode.Exit(exitcode.ExitRuntime, "node %s unit %s: %w", n.job.nodeID, u.label(), err)
	}
	if !fs.GetSegmentLevel() && !slices.Contains(u.shardIDs(), fs.GetShardId()) {
		return nil, exitcode.Exit(exitcode.ExitRuntime, "node %s unit %s: file %s is of shard %d, which the unit did not ask for",
			n.job.nodeID, u.label(), rel, fs.GetShardId())
	}
	final := filepath.Join(n.root, filepath.FromSlash(rel))
	if _, statErr := os.Lstat(final); !errors.Is(statErr, os.ErrNotExist) {
		return nil, exitcode.Exit(exitcode.ExitRuntime, "node %s unit %s: %s already exists", n.job.nodeID, u.label(), final)
	}
	// The new directories are made durable with their parents: the unit is recorded done once
	// its files are, and a resume finds them where it recorded them.
	if err = resume.MkdirAll(filepath.Dir(final), 0o700); err != nil {
		return nil, fmt.Errorf("node %s: %w", n.job.nodeID, err)
	}
	tmp := final + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", n.job.nodeID, err)
	}
	return &partialFile{
		f: f, crc: crc32.NewIEEE(), tmp: tmp, final: final, rel: rel,
		shardID: fs.GetShardId(), segmentLevel: fs.GetSegmentLevel(),
	}, nil
}

// finishFile verifies the size, the CRC-32 and, when the schema was exported, the schema
// revisions the node encoded with, then makes the file durable under its final name.
func (n *nodeExport) finishFile(u *plannedUnit, p *partialFile, ff *transferv1.FileFinished) (receivedFile, error) {
	if ff.GetBytes() != p.size || ff.GetCrc32() != p.crc.Sum32() {
		return receivedFile{}, exitcode.Exit(exitcode.ExitRuntime, "node %s: %s is corrupt: received %d bytes crc32 %s, the node announced %d bytes crc32 %s",
			n.job.nodeID, p.rel, p.size, manifest.FormatCRC32(p.crc.Sum32()), ff.GetBytes(), manifest.FormatCRC32(ff.GetCrc32()))
	}
	if err := n.checkSchemaRevisions(u, p, ff); err != nil {
		return receivedFile{}, err
	}
	if err := resume.CommitFile(p.f, p.final); err != nil {
		return receivedFile{}, fmt.Errorf("node %s: persist %s: %w", n.job.nodeID, p.rel, err)
	}
	return receivedFile{
		file: manifest.File{
			Path: n.relRoot + "/" + p.rel, Bytes: p.size, CRC32: manifest.FormatCRC32(p.crc.Sum32()),
			EntryCount: ff.GetEntryCount(),
		},
		rowCounts:    ff.GetRowCounts(),
		shardID:      p.shardID,
		segmentLevel: p.segmentLevel,
	}, nil
}

// checkSchemaRevisions compares the schema a file was encoded with to the exported schema;
// without an exported schema, or for a native file, there is nothing to compare with. Columns are bound by
// position and the layout is built from every resource of the group, so the node must
// report exactly the group's exported resources, each at its exported mod revision.
func (n *nodeExport) checkSchemaRevisions(u *plannedUnit, p *partialFile, ff *transferv1.FileFinished) error {
	// A native file holds the engine files as they are: it binds no column to the schema.
	if n.schema == nil || n.init.GetFormat() == transferv1.Format_FORMAT_NATIVE {
		return nil
	}
	want := n.schema.GroupRevisions(u.catalog(), u.group())
	got := ff.GetSchemaModRevisions()
	names := slices.Sorted(maps.Keys(want))
	for name := range got {
		if _, ok := want[name]; !ok {
			names = append(names, name)
		}
	}
	for _, name := range names {
		wantRev, exported := want[name]
		gotRev, encoded := got[name]
		if exported && encoded && wantRev == gotRev {
			continue
		}
		return exitcode.Exit(exitcode.ExitRuntime, "%w", schemaChangedError{fmt.Errorf(
			"schema of %s %s/%s changed during export: the node encoded %s with mod revision %s, the exported schema has %s; export again",
			transfer.CatalogName(u.catalog()), u.group(), name, p.rel, revisionLabel(gotRev, encoded), revisionLabel(wantRev, exported))})
	}
	return nil
}

// revisionLabel spells a mod revision, or "missing" for a resource one side does not have.
func revisionLabel(rev int64, ok bool) string {
	if !ok {
		return "missing"
	}
	return strconv.FormatInt(rev, 10)
}

// idleTimer fires when no frame was received for its duration (--node-idle-timeout). The
// caller pauses it only while it backs off before reopening a refused stream. A zero duration
// disables it.
type idleTimer struct {
	t *time.Timer
	d time.Duration
}

func newIdleTimer(d time.Duration, fire func()) *idleTimer {
	if d <= 0 {
		return &idleTimer{}
	}
	return &idleTimer{d: d, t: time.AfterFunc(d, fire)}
}

// touch records progress and restarts the countdown.
func (it *idleTimer) touch() {
	if it.t != nil {
		it.t.Reset(it.d)
	}
}

// pause stops the countdown until resume.
func (it *idleTimer) pause() {
	if it.t != nil {
		it.t.Stop()
	}
}

// resume restarts the countdown after a pause.
func (it *idleTimer) resume() { it.touch() }

// stop releases the timer.
func (it *idleTimer) stop() { it.pause() }
