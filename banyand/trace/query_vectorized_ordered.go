// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package trace

import (
	"container/heap"
	"context"
	"fmt"
	"hash/maphash"
	"math"

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	// firstTraceWindow is the most traces an incremental ordered query selects before it returns the first one. It is the
	// default size of a scan chunk, so the first chunk needs one window. The windows that follow double until they reach
	// their size in bytes (see query.BatchBytes).
	firstTraceWindow = 256
	// scatteredTraces is how many traces a primary block must give a window for it to be worth its read. Random trace IDs
	// are scattered over the parts and give fewer.
	scatteredTraces = 32
	// firstTraceBytes is what the metadata of a trace is taken to need before a window has been measured.
	firstTraceBytes = 2 << 10
	// cursorBytes and cursorTagBytes estimate the memory of the metadata of one block, and of each of its tags.
	cursorBytes    = 640
	cursorTagBytes = 96
)

// orderedTraceSource selects the traces of an ordered query from the secondary index, a window at a time, and finds their
// blocks. The snapshots of the index and of the core data, also that which only completes traces (see
// traceCompletionWindow), are taken together, behind the publication fence, so every window reads the same view. The fence
// is open again before the first read.
//
// For a consumer that collects the whole result, one window selects all the traces.
type orderedTraceSource struct {
	t         *trace
	cursor    *sidx.QueryCursor
	seen      *seenTraces
	snapshots []*snapshot
	// pending are the traces that were selected and not looked up yet.
	pending []selectedTrace
	// completion are the segments that only complete traces. The query owns the others.
	completion []storage.Segment[*tsTable, option]
	qo         queryOptions
	// remaining is how many traces may still be selected.
	remaining int
	// window is the most traces of the next window.
	window int
	// traceBytes is what the metadata of a trace needed in the last window.
	traceBytes uint64
	scattered  bool
	exhausted  bool
	done       bool
}

// selectedTrace is the index row that selected a trace.
type selectedTrace struct {
	id     string
	key    int64
	partID uint64
}

// newOrderedTraceSource pins the view the query reads. maxTraces limits the selected traces; 0 means no limit. The caller
// must release the source.
func (t *trace) newOrderedTraceSource(
	ctx context.Context,
	tables []*tsTable,
	qo queryOptions,
	sidxInstances []sidx.SIDX,
	req sidx.QueryRequest,
	maxTraces int,
	tsdb storage.TSDB[*tsTable, option],
	selected []storage.Segment[*tsTable, option],
	timeRange timestamp.TimeRange,
) (*orderedTraceSource, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("invalid trace index query: %w", err)
	}
	tables, completion, err := t.completionTables(tsdb, selected, timeRange, tables)
	if err != nil {
		return nil, err
	}
	s := &orderedTraceSource{
		t: t, qo: qo, completion: completion,
		seen:      newSeenTraces(sidxRequestDesc(req), t.orderedByTimestamp(qo)),
		remaining: math.MaxInt, window: math.MaxInt, traceBytes: firstTraceBytes,
	}
	if maxTraces > 0 {
		s.remaining = maxTraces
	}
	if qo.incremental {
		s.window = firstTraceWindow
	}
	var indexes []*sidx.Snapshot
	indexes, s.snapshots = pinTraceView(sidxInstances, tables)
	s.cursor = sidx.NewQueryCursor(ctx, req, indexes, t.pm, t.l)
	return s, nil
}

// pinTraceView takes references to the current snapshots of the indexes and the tables, all of the same publication.
func pinTraceView(sidxInstances []sidx.SIDX, tables []*tsTable) ([]*sidx.Snapshot, []*snapshot) {
	defer acquireSnapshotPublicationView(tables)()
	indexes := make([]*sidx.Snapshot, 0, len(sidxInstances))
	for _, instance := range sidxInstances {
		if index := instance.CurrentSnapshot(); index != nil {
			indexes = append(indexes, index)
		}
	}
	return indexes, currentSnapshots(tables)
}

func currentSnapshots(tables []*tsTable) []*snapshot {
	snapshots := make([]*snapshot, 0, len(tables))
	for _, table := range tables {
		if s := table.currentSnapshot(); s != nil {
			snapshots = append(snapshots, s)
		}
	}
	return snapshots
}

// orderedByTimestamp reports whether the key of the index the query reads is the timestamp of the spans.
func (t *trace) orderedByTimestamp(qo queryOptions) bool {
	if qo.Order == nil {
		return false
	}
	name := orderedIndexName(qo.TraceQueryOptions)
	return t.selectedIndexRule(name) != nil && t.selectedIndexTimestampRepresentation(name) == timestampOrderingKey
}

// next selects the next window of traces and returns the cursors of their blocks. The window is empty only when no trace is
// left. The source keeps the snapshots the cursors read.
func (s *orderedTraceSource) next(ctx context.Context) (*scanBatch, error) {
	size := s.windowTraces(ctx)
	if err := s.selectTraces(ctx, size); err != nil {
		return nil, err
	}
	for {
		size = min(size, len(s.pending))
		window := newTraceWindow(s.pending[:size])
		if size == 0 {
			s.done = true
			return &scanBatch{traceBatch: window}, nil
		}
		cursors, primaryBlocks, err := s.t.scanTraceWindow(ctx, s.snapshots, s.qo, window)
		if err != nil {
			return nil, err
		}
		var charge *query.HeldCharge
		if s.qo.incremental {
			held := cursorMemory(cursors)
			if err = query.Charge(ctx, held); err != nil {
				for _, cursor := range cursors {
					releaseBlockCursor(cursor)
				}
				if size == 1 || ctx.Err() != nil {
					return nil, fmt.Errorf("the blocks of trace %s do not fit the query: %w", window.traceIDsOrder[0], err)
				}
				// The traces have more blocks than those before them.
				size /= 2
				continue
			}
			charge = query.HoldCharge(ctx, held)
			s.measure(size, held, primaryBlocks)
		}
		s.pending = s.pending[size:]
		s.done = s.exhausted && len(s.pending) == 0
		s.seen.settle(cursors)
		return &scanBatch{traceBatch: window, cursors: cursors, charge: charge}, nil
	}
}

// windowTraces returns how many traces the next window may have: all that are left for a consumer that collects the result.
func (s *orderedTraceSource) windowTraces(ctx context.Context) int {
	if !s.qo.incremental {
		return s.window
	}
	bound := query.TraceWindowBytes
	if s.scattered {
		bound = query.ScatteredTraceWindowBytes
	}
	return max(1, min(s.window, int(query.BatchBytes(ctx, bound)/s.traceBytes)))
}

// measure learns from a window for the size of the next one.
func (s *orderedTraceSource) measure(traces int, held uint64, primaryBlocks int) {
	s.traceBytes = max(held/uint64(traces), 1)
	if s.window < math.MaxInt/2 {
		s.window *= 2
	}
	// A small window tells little. Trace IDs stay as scattered as they are.
	if traces >= 2*firstTraceWindow && primaryBlocks*scatteredTraces > traces {
		s.scattered = true
	}
}

// cursorMemory estimates the memory of the cursors before their blocks are read.
func cursorMemory(cursors []*blockCursor) uint64 {
	var size uint64
	for _, cursor := range cursors {
		size += cursorBytes + uint64(len(cursor.bm.traceID)) + cursorTagBytes*uint64(len(cursor.bm.tags)+len(cursor.bm.tagType))
	}
	return size
}

func newTraceWindow(selected []selectedTrace) traceBatch {
	window := traceBatch{keys: make(map[string]int64, len(selected)), traceIDs: make(map[uint64][]string)}
	for _, trace := range selected {
		window.traceIDsOrder = append(window.traceIDsOrder, trace.id)
		window.keys[trace.id] = trace.key
		window.traceIDs[trace.partID] = append(window.traceIDs[trace.partID], trace.id)
	}
	return window
}

// selectTraces reads the index until size traces are pending or no trace is left.
func (s *orderedTraceSource) selectTraces(ctx context.Context, size int) error {
	for len(s.pending) < size && !s.exhausted {
		if s.remaining == 0 {
			s.exhausted = true
			break
		}
		row, ok, err := s.cursor.Next(ctx)
		if err != nil {
			return fmt.Errorf("query trace index: %w", err)
		}
		if !ok {
			s.exhausted = true
			break
		}
		if len(row.Data) < 2 || idFormat(row.Data[0]) != idFormatV1 {
			return fmt.Errorf("query trace index: invalid trace ID %x", row.Data)
		}
		s.seen.advance(ctx, row.Key)
		traceID := string(row.Data[1:])
		added, err := s.seen.add(ctx, traceID)
		if err != nil {
			return err
		}
		if added {
			s.pending = append(s.pending, selectedTrace{id: traceID, key: row.Key, partID: row.PartID})
			s.remaining--
		}
	}
	if s.remaining == 0 {
		s.exhausted = true
	}
	if s.exhausted {
		// The rest of the query reads core data only.
		s.cursor.Close() //nolint:contextcheck // reference counting cleanup does not require context.
	}
	return nil
}

// release gives up everything the source holds.
func (s *orderedTraceSource) release(ctx context.Context) {
	s.done = true
	s.cursor.Close() //nolint:contextcheck // reference counting cleanup does not require context.
	s.seen.release(ctx)
	for _, snapshot := range s.snapshots {
		snapshot.decRef()
	}
	s.snapshots = nil
	releaseTraceCompletionSegments(s.completion)
	s.completion = nil
}

// seenTraceBytes is the memory one trace needs in seenTraces, charged to the query.
const seenTraceBytes = 64

// traceFingerprint stands for a trace ID. It has 128 bits under random seeds, so two IDs never share one in practice.
type traceFingerprint [2]uint64

// seenTraces remembers the traces an ordered query has selected, because the index has a row for every span and the later
// rows of a trace must not select it again.
//
// When the index is in timestamp order, the blocks of a trace tell when its last row has passed: the index row of a span has
// the timestamp of the span as its key, and the blocks have the timestamp bounds of all the spans. The trace is then
// forgotten, and what is left are the traces that are open at the current key. With any other key, or for a block without
// known bounds, a trace is remembered until the query ends.
type seenTraces struct {
	traces map[traceFingerprint]struct{}
	// ends has the traces to forget, the one whose last row passes first at the top.
	ends        traceEnds
	seeds       [2]maphash.Seed
	charged     uint64
	desc        bool
	byTimestamp bool
}

func newSeenTraces(desc, byTimestamp bool) *seenTraces {
	return &seenTraces{
		traces: make(map[traceFingerprint]struct{}), seeds: [2]maphash.Seed{maphash.MakeSeed(), maphash.MakeSeed()},
		desc: desc, byTimestamp: byTimestamp,
	}
}

func (s *seenTraces) fingerprint(traceID string) traceFingerprint {
	return traceFingerprint{maphash.String(s.seeds[0], traceID), maphash.String(s.seeds[1], traceID)}
}

// progress maps a key to a number that grows in the direction of the scan.
func (s *seenTraces) progress(key int64) int64 {
	if s.desc {
		return ^key
	}
	return key
}

// add remembers a trace and reports whether it is new.
func (s *seenTraces) add(ctx context.Context, traceID string) (bool, error) {
	id := s.fingerprint(traceID)
	if _, ok := s.traces[id]; ok {
		return false, nil
	}
	if err := query.Charge(ctx, seenTraceBytes); err != nil {
		return false, err
	}
	s.charged += seenTraceBytes
	s.traces[id] = struct{}{}
	return true, nil
}

// advance forgets the traces that have no row at key or after it.
func (s *seenTraces) advance(ctx context.Context, key int64) {
	progress := s.progress(key)
	var forgotten uint64
	for len(s.ends) > 0 && s.ends[0].last < progress {
		end := heap.Pop(&s.ends).(traceEnd)
		delete(s.traces, end.id)
		forgotten += seenTraceBytes
	}
	if forgotten > 0 {
		s.charged -= forgotten
		query.Refund(ctx, forgotten)
	}
}

// settle learns from the blocks of the traces that were added last when their last row passes.
func (s *seenTraces) settle(cursors []*blockCursor) {
	if !s.byTimestamp {
		return
	}
	type bound struct {
		last  int64
		known bool
	}
	bounds := make(map[string]bound)
	for _, cursor := range cursors {
		timestamps := &cursor.bm.timestamps
		last := s.progress(timestamps.max)
		if s.desc {
			last = s.progress(timestamps.min)
		}
		b, found := bounds[cursor.bm.traceID]
		if !found {
			b = bound{last: last, known: true}
		}
		bounds[cursor.bm.traceID] = bound{last: max(b.last, last), known: b.known && timestamps.known}
	}
	for traceID, b := range bounds {
		if b.known {
			heap.Push(&s.ends, traceEnd{id: s.fingerprint(traceID), last: b.last})
		}
	}
}

func (s *seenTraces) release(ctx context.Context) {
	query.Refund(ctx, s.charged)
	s.charged = 0
	s.traces, s.ends = nil, nil
}

// traceEnd is the progress of the scan after which a trace has no more rows.
type traceEnd struct {
	id   traceFingerprint
	last int64
}

type traceEnds []traceEnd

func (e traceEnds) Len() int           { return len(e) }
func (e traceEnds) Less(i, j int) bool { return e[i].last < e[j].last }
func (e traceEnds) Swap(i, j int)      { e[i], e[j] = e[j], e[i] }
func (e *traceEnds) Push(x any)        { *e = append(*e, x.(traceEnd)) }

func (e *traceEnds) Pop() any {
	last := len(*e) - 1
	end := (*e)[last]
	*e = (*e)[:last]
	return end
}
