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
	"io"
	"path/filepath"
	"time"

	"google.golang.org/protobuf/proto"

	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/cluster"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/nativefmt"
	"github.com/apache/skywalking-banyandb/pkg/transfer/output"
	"github.com/apache/skywalking-banyandb/pkg/transfer/schemasync"
)

// unitGuard holds a node to the selection and the limits it confirmed while one unit is
// received. The node is trusted neither to stop in time nor to count right: what would go over a
// limit is refused before it is written, and the numbers it reports must agree with each other
// and with what was received. A nil guard, that of an export without a selection, checks nothing.
type unitGuard struct {
	shards map[uint32]struct{} // the shards that have a file
	result *transferv1.SelectionResult
	// metadata is asked before anything but the CSV bytes is kept of what the node sends.
	metadata *allowance.Allowance
	stream   string
	// ext ends the name of a file: the node was told whether to compress.
	ext    string
	tuples int
	// maxRows and maxBytes are what is left of the limits of the run.
	maxRows  uint64
	maxBytes uint64
	rows     uint64
	bytes    uint64
}

func newUnitGuard(init *transferv1.ExportRequest_Init, maxRows, maxBytes uint64, metadata *allowance.Allowance) *unitGuard {
	sel, ext := init.GetSelection(), ".csv"
	if init.GetCompress() == transferv1.Compress_COMPRESS_GZIP {
		ext = ".csv.gz"
	}
	return &unitGuard{
		stream: sel.GetStream(), tuples: len(sel.GetTuples()), shards: map[uint32]struct{}{}, ext: ext,
		maxRows: maxRows, maxBytes: maxBytes, metadata: metadata,
	}
}

// selectedFile is the path of the one file that a selected export has for a shard of the unit,
// as the node names it: <catalog>/<group>/seg-<suffix>/shard-<id>-00001 and the extension.
func (u *plannedUnit) selectedFile(shard uint32, ext string) string {
	return u.pathPrefix() + nativefmt.SegDirPrefix + u.segment.GetUnit().GetSegmentSuffix() + "/" + nativefmt.ShardDir(shard) + "-00001" + ext
}

// startFile accepts one file per shard, at its one path: a selected export does not split files by size, and
// files without rows would otherwise be free of every limit.
func (g *unitGuard) startFile(u *plannedUnit, f *transferv1.FileStarted) error {
	if g == nil {
		return nil
	}
	if f.GetSegmentLevel() {
		return fmt.Errorf("a segment-level file %q, which a stream unit does not have", f.GetRelativePath())
	}
	if _, dup := g.shards[f.GetShardId()]; dup {
		return fmt.Errorf("a second file of shard %d", f.GetShardId())
	}
	// Any other path could make directories of its own, which no limit counts.
	if want := u.selectedFile(f.GetShardId(), g.ext); f.GetRelativePath() != want {
		return fmt.Errorf("the file %q of shard %d, whose one file is %q", f.GetRelativePath(), f.GetShardId(), want)
	}
	g.shards[f.GetShardId()] = struct{}{}
	return g.metadata.Take(uint64(proto.Size(f)))
}

// addChunk accepts a chunk of size bytes that is not written yet.
func (g *unitGuard) addChunk(size int) error {
	if g == nil {
		return nil
	}
	if uint64(size) > g.maxBytes-g.bytes {
		return fmt.Errorf("a chunk of %d bytes after %d bytes, over the %d bytes it was allowed; the chunk was not written", size, g.bytes, g.maxBytes)
	}
	g.bytes += uint64(size)
	return nil
}

// finishFile accepts the row counts of a file: rows of the selected stream only, within the limit.
func (g *unitGuard) finishFile(f *transferv1.FileFinished) error {
	if g == nil {
		return nil
	}
	for resource, rows := range f.GetRowCounts() {
		if resource != g.stream {
			return errors.New("rows of another stream than the selected one")
		}
		if rows > g.maxRows-g.rows {
			return fmt.Errorf("%d rows after %d rows, over the %d rows it was allowed", rows, g.rows, g.maxRows)
		}
		g.rows += rows
	}
	return g.metadata.Take(uint64(proto.Size(f)))
}

// jsonLineOverhead is what a string costs in a list of the manifest beside its bytes: the
// indentation, the quotes, the comma and the line break.
const jsonLineOverhead = 8

// addWarnings accepts the warnings of unit u by the size they have in the manifest, where each
// also names its node and its unit: many short ones are not cheap.
func (g *unitGuard) addWarnings(nodeID string, u *plannedUnit, warnings []string) error {
	if g == nil {
		return nil
	}
	named := uint64(len(unitWarning(nodeID, u, ""))) + jsonLineOverhead
	for _, w := range warnings {
		if err := g.metadata.Take(named + uint64(len(w))); err != nil {
			return err
		}
	}
	return nil
}

// finishUnit keeps the result of the unit once it agrees with the files.
func (g *unitGuard) finishUnit(res *transferv1.SelectionResult) error {
	if g == nil {
		return nil
	}
	if res == nil {
		return errors.New("no result of the selection")
	}
	if len(res.GetTupleRows()) != g.tuples {
		return fmt.Errorf("row counts of %d tuples, not of the %d it was asked for", len(res.GetTupleRows()), g.tuples)
	}
	var sum uint64
	for _, rows := range res.GetTupleRows() {
		if rows > g.rows-sum {
			return fmt.Errorf("more rows of the tuples than the %d rows of the files", g.rows)
		}
		sum += rows
	}
	if res.GetRows() != g.rows || sum != g.rows {
		return fmt.Errorf("%d rows in total and %d rows of the tuples, but %d rows in the files", res.GetRows(), sum, g.rows)
	}
	if res.GetBytes() != g.bytes {
		return fmt.Errorf("%d bytes in total, but %d bytes were received", res.GetBytes(), g.bytes)
	}
	switch res.GetStoppedBy() {
	case transferv1.Limit_LIMIT_UNSPECIFIED, transferv1.Limit_LIMIT_BYTES:
	case transferv1.Limit_LIMIT_ROWS:
		if g.rows != g.maxRows {
			return fmt.Errorf("a stop at the row limit after %d of %d rows", g.rows, g.maxRows)
		}
	default:
		return fmt.Errorf("a stop at the unknown limit %d", res.GetStoppedBy())
	}
	if err := g.metadata.Take(uint64(proto.Size(res))); err != nil {
		return err
	}
	g.result = res
	return nil
}

// selectedReader reads the units of a selection within the limits of the run. It keeps one Export
// stream open at a time, as each stream is allowed what the ones before it left.
type selectedReader struct {
	// init is what every stream asks for, but for its node and its limits.
	init     *transferv1.ExportRequest_Init
	schema   *schemasync.Result
	prog     *output.Progress
	log      io.Writer
	metadata *allowance.Allowance // for what is kept of the units beside the CSV files
	output   string
	liaisons []*cluster.Liaison
	retryFor time.Duration
	// rowsLeft and bytesLeft are what is left of the limits of the run.
	rowsLeft  uint64
	bytesLeft uint64
}

// confirm asks every node with a unit to confirm the selection and the limits. No unit is
// requested, so a node that cannot apply them is found before any data was received.
func (r *selectedReader) confirm(ctx context.Context, units []selectedUnit) error {
	asked := map[string]struct{}{}
	for _, su := range units {
		if _, done := asked[su.job.nodeID]; done {
			continue
		}
		asked[su.job.nodeID] = struct{}{}
		if err := r.stream(su.job).run(ctx); err != nil {
			return err
		}
	}
	return nil
}

// read reads units in their order until all are read, a limit stopped one or nothing is left of
// a limit. It sets the result of each unit it read; a unit without one was not collected.
func (r *selectedReader) read(ctx context.Context, units []selectedUnit) error {
	ids := make([]string, 0, len(units))
	for _, su := range units {
		ids = append(ids, su.job.nodeID)
	}
	width := nodeWidth(ids)
	for i := range units {
		if r.rowsLeft == 0 || r.bytesLeft == 0 {
			return nil
		}
		su := &units[i]
		n := r.stream(su.job, su.unit)
		n.progress = newNodeProgress(r.prog, su.job.nodeID, 1, width, true)
		err := n.run(ctx)
		n.progress.finish(err == nil)
		if err != nil {
			return err
		}
		su.result = n.guard.result
		r.rowsLeft -= su.result.GetRows()
		r.bytesLeft -= su.result.GetBytes()
		if su.result.GetStoppedBy() != transferv1.Limit_LIMIT_UNSPECIFIED {
			return nil
		}
	}
	return nil
}

// stream prepares one Export stream to the node of job for units, with what is left of the
// limits. It has no idle timeout: a node that filters may read for long without sending anything.
func (r *selectedReader) stream(job *nodeJob, units ...*plannedUnit) *nodeExport {
	init := proto.Clone(r.init).(*transferv1.ExportRequest_Init)
	init.TargetNode = job.nodeID
	init.MaxRows, init.MaxTotalBytes = proto.Uint64(r.rowsLeft), proto.Uint64(r.bytesLeft)
	return &nodeExport{
		job:      &nodeJob{nodeID: job.nodeID, dir: job.dir, units: units},
		init:     init,
		guard:    newUnitGuard(init, r.rowsLeft, r.bytesLeft, r.metadata),
		schema:   r.schema,
		log:      r.log,
		liaisons: r.liaisons,
		root:     filepath.Join(r.output, nodesDir, job.dir),
		relRoot:  nodesDir + "/" + job.dir,
		retryFor: r.retryFor,
	}
}
