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
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	snapshotpkg "github.com/apache/skywalking-banyandb/banyand/internal/snapshot"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// heldSnapshots has a reference of its own to the current snapshot of each table of a range and of its timestamp index, so
// their counts can be observed also after the tables have published newer ones.
type heldSnapshots struct {
	tables  []*snapshot
	indexes []*sidx.Snapshot
}

func holdSnapshots(t *testing.T, f *orderedFixture, timeRange timestamp.TimeRange) *heldSnapshots {
	t.Helper()
	segments, err := f.tsdb.SelectSegments(timeRange, true)
	require.NoError(t, err)
	held := &heldSnapshots{}
	for _, segment := range segments {
		tables, _ := segment.Tables()
		for _, table := range tables {
			instance, ok := table.getSidx(orderedTimestampIndex)
			require.True(t, ok)
			held.indexes = append(held.indexes, instance.CurrentSnapshot())
		}
		held.tables = append(held.tables, currentSnapshots(tables)...)
		segment.DecRef()
	}
	return held
}

func (h *heldSnapshots) release() {
	for _, s := range h.tables {
		s.decRef()
	}
	for _, s := range h.indexes {
		s.DecRef()
	}
}

func (h *heldSnapshots) tableRefs() []int32 {
	refs := make([]int32, 0, len(h.tables))
	for _, s := range h.tables {
		refs = append(refs, atomic.LoadInt32(&s.ref))
	}
	return refs
}

func (h *heldSnapshots) indexRefs(t *testing.T) []int32 {
	t.Helper()
	refs := make([]int32, 0, len(h.indexes))
	for _, s := range h.indexes {
		// The index snapshot shows its count in its description only.
		description := s.String()
		ref, err := strconv.ParseInt(strings.TrimSuffix(description[strings.LastIndex(description, "ref=")+len("ref="):], "}"), 10, 32)
		require.NoError(t, err)
		refs = append(refs, int32(ref))
	}
	return refs
}

func allRefs(refs []int32, want int32) bool {
	for _, ref := range refs {
		if ref != want {
			return false
		}
	}
	return len(refs) > 0
}

// requireRefs waits until every held snapshot of the tables and of the indexes has want references.
func (h *heldSnapshots) requireRefs(t *testing.T, want int32) {
	t.Helper()
	require.Eventually(t, func() bool { return allRefs(h.tableRefs(), want) && allRefs(h.indexRefs(t), want) },
		5*time.Second, 10*time.Millisecond, "tables %v and indexes %v, want %d", h.tableRefs(), h.indexRefs(t), want)
}

// prepareViewQuery prepares the query of the timestamp index over the tables of a range.
func prepareViewQuery(t *testing.T, f *orderedFixture, tables []*tsTable, timeRange timestamp.TimeRange) (queryOptions, []sidx.SIDX, sidx.QueryRequest) {
	t.Helper()
	options := f.options(orderedQuery{index: orderedTimestampIndex, timeRange: timeRange})
	qo := queryOptions{
		TraceQueryOptions: options, schemaTagTypes: map[string]pbv1.ValueType{"strTag": pbv1.ValueTypeStr},
		seriesToEntity: map[common.SeriesID][]*modelv1.TagValue{1: nil},
	}
	instances, req, _, err := f.tr.prepareSIDXStreaming(options, qo, tables)
	require.NoError(t, err)
	return qo, instances, req
}

// openTraceView opens the ordered source of the timestamp index, as Query does. The returned function releases the source,
// when there is one, and the selected segments. Only its first call does anything, so it can be deferred and called.
func openTraceView(ctx context.Context, t *testing.T, f *orderedFixture, tsdb storage.TSDB[*tsTable, option], timeRange timestamp.TimeRange,
) (*orderedTraceSource, func(), error) {
	t.Helper()
	segments, err := f.tsdb.SelectSegments(timeRange, true)
	require.NoError(t, err)
	releaseSegments := sync.OnceFunc(func() {
		for _, segment := range segments {
			segment.DecRef()
		}
	})
	tables := collectTables(segments)
	qo, instances, req := prepareViewQuery(t, f, tables, timeRange)
	source, err := f.tr.newOrderedTraceSource(ctx, tables, qo, instances, req, 0, tsdb, segments, timeRange)
	if err != nil {
		return nil, releaseSegments, err
	}
	return source, sync.OnceFunc(func() {
		source.release(ctx)
		releaseSegments()
	}), nil
}

// countingTSDB counts the segment references it hands out that are not released.
type countingTSDB struct {
	storage.TSDB[*tsTable, option]
	open *atomic.Int64
}

func (c countingTSDB) SelectSegments(timeRange timestamp.TimeRange, reopenClosed bool) ([]storage.Segment[*tsTable, option], error) {
	segments, err := c.TSDB.SelectSegments(timeRange, reopenClosed)
	for i := range segments {
		c.open.Add(1)
		segments[i] = countedSegment{Segment: segments[i], open: c.open}
	}
	return segments, err
}

type countedSegment struct {
	storage.Segment[*tsTable, option]
	open *atomic.Int64
}

func (s countedSegment) DecRef() {
	s.open.Add(-1)
	s.Segment.DecRef()
}

// newViewFixture writes perDay one-span traces on each of two days, one part a day, and waits until the parts stay.
func newViewFixture(t *testing.T, perDay int) *orderedFixture {
	t.Helper()
	fixture := newOrderedFixture(t)
	for day := range 2 {
		spans := make([]orderedSpan, 0, perDay)
		for i := range perDay {
			id := fmt.Sprintf("trace-%d-%04d", day, i)
			at := fixture.boundary.AddDate(0, 0, day).Add(2*time.Hour + time.Duration(i)*time.Millisecond)
			spans = append(spans, orderedSpan{traceID: id, spanID: id + "-span", at: at, series: 1})
		}
		fixture.write(t, spans)
	}
	fixture.settle(t, timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(47*time.Hour)))
	return fixture
}

// stubTSDB selects the segments it is given, or fails.
type stubTSDB struct {
	storage.TSDB[*tsTable, option]
	err      error
	segments []storage.Segment[*tsTable, option]
}

func (s stubTSDB) SelectSegments(timestamp.TimeRange, bool) ([]storage.Segment[*tsTable, option], error) {
	return slices.Clone(s.segments), s.err
}

// stubSegment has the tables it is given, and counts its releases. It panics when asked for its tables if it has none.
type stubSegment struct {
	storage.Segment[*tsTable, option]
	released *int
	onTables func()
	tables   []*tsTable
}

func (s stubSegment) Tables() ([]*tsTable, []storage.Cache) {
	if s.onTables != nil {
		s.onTables()
	}
	if len(s.tables) == 0 {
		panic("no tables")
	}
	return s.tables, nil
}

func (s stubSegment) DecRef() { *s.released++ }

// fixedSIDX has the snapshot it is given.
type fixedSIDX struct {
	sidx.SIDX
	snapshot *sidx.Snapshot
}

func (f fixedSIDX) CurrentSnapshot() *sidx.Snapshot {
	f.snapshot.IncRef()
	return f.snapshot
}

// viewCharge pins a view of the indexes and the tables, without completion segments, releases it and returns what it was
// charged.
func viewCharge(t *testing.T, instances []sidx.SIDX, tables []*tsTable) uint64 {
	t.Helper()
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	view, err := (&trace{}).pinTraceView(ctx, instances, tables, nil, nil, timestamp.TimeRange{})
	require.NoError(t, err)
	charge := lease.Used()
	view.release(ctx)
	require.Zero(t, lease.Used())
	return charge
}

// The view is charged for the arrays it holds and those its snapshots retain, at their capacity and not their length.
func TestOrderedTraceViewChargesRetainedCapacity(t *testing.T) {
	const pointerBytes = uint64(unsafe.Sizeof(uintptr(0)))

	// The charges below are compared with each other, so the fixed part of each is checked here by its own size.
	t.Run("the descriptors of the view and of a table snapshot", func(t *testing.T) {
		descriptor := uint64(unsafe.Sizeof(traceView{}))
		require.Equal(t, descriptor, viewCharge(t, nil, nil))
		require.Equal(t, descriptor+pointerBytes+uint64(unsafe.Sizeof(snapshot{})), viewCharge(t, nil, []*tsTable{{snapshot: &snapshot{ref: 1}}}))
	})

	t.Run("the part references of a table snapshot", func(t *testing.T) {
		table := func(length, capacity int) []*tsTable {
			return []*tsTable{{snapshot: &snapshot{parts: make([]*partWrapper, length, capacity), ref: 1}}}
		}
		empty := viewCharge(t, nil, table(0, 0))
		require.Equal(t, empty+64*pointerBytes, viewCharge(t, nil, table(0, 64)), "spare capacity is charged")
		require.Equal(t, empty+64*pointerBytes, viewCharge(t, nil, table(64, 64)))
	})

	t.Run("the descriptor and the part references of an index snapshot", func(t *testing.T) {
		fixture := newViewFixture(t, 1)
		defer fixture.cleanup()
		held := holdSnapshots(t, fixture, timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(time.Hour*3)))
		defer held.release()
		index := held.indexes[0]
		without := viewCharge(t, []sidx.SIDX{&fakeSIDX{}}, nil)
		require.Equal(t, without+index.RetainedBytes(), viewCharge(t, []sidx.SIDX{fixedSIDX{snapshot: index}}, nil))
		held.requireRefs(t, 2)
	})

	t.Run("every pinned snapshot is charged", func(t *testing.T) {
		table := func(capacity int) *tsTable {
			return &tsTable{snapshot: &snapshot{parts: make([]*partWrapper, 0, capacity), ref: 1}}
		}
		secondTable := pointerBytes + uint64(unsafe.Sizeof(snapshot{})) + 64*pointerBytes
		require.Equal(t, viewCharge(t, nil, []*tsTable{table(8)})+secondTable, viewCharge(t, nil, []*tsTable{table(8), table(64)}))

		fixture := newViewFixture(t, 1)
		defer fixture.cleanup()
		held := holdSnapshots(t, fixture, timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(47*time.Hour)))
		defer held.release()
		require.Len(t, held.indexes, 2)
		first, second := fixedSIDX{snapshot: held.indexes[0]}, fixedSIDX{snapshot: held.indexes[1]}
		// What a snapshot retains is checked against its descriptor and its capacity in package sidx.
		secondIndex := pointerBytes + held.indexes[1].RetainedBytes()
		require.Equal(t, viewCharge(t, []sidx.SIDX{first}, nil)+secondIndex, viewCharge(t, []sidx.SIDX{first, second}, nil))
		held.requireRefs(t, 2)
	})

	t.Run("the slot of an index or a table without a snapshot", func(t *testing.T) {
		none := viewCharge(t, nil, nil)
		require.Equal(t, none+3*pointerBytes, viewCharge(t, []sidx.SIDX{&fakeSIDX{}, &fakeSIDX{}, &fakeSIDX{}}, nil))
		require.Equal(t, none+2*pointerBytes, viewCharge(t, nil, []*tsTable{{}, {}}))

		lease := &countingLease{limit: viewCharge(t, []sidx.SIDX{&fakeSIDX{}}, []*tsTable{{}}) - 1}
		ctx := query.WithBudgetLease(context.Background(), lease)
		view, err := (&trace{}).pinTraceView(ctx, []sidx.SIDX{&fakeSIDX{}}, []*tsTable{{}}, nil, nil, timestamp.TimeRange{})
		require.ErrorContains(t, err, "over the limit")
		require.Nil(t, view)
		require.Zero(t, lease.Used())
	})
}

// The array that returns the completion segments has room for every candidate, also for the redundant ones, and that room is
// charged as long as the view holds it.
func TestOrderedTraceViewChargesTheCompletionSegments(t *testing.T) {
	// A segment is held as an interface: two words.
	const slotBytes = uint64(unsafe.Sizeof([2]uintptr{}))
	own, other := &tsTable{}, &tsTable{}
	// widened returns the candidates of a lookup, and the releases of each: redundant ones, which only have the selected
	// table, and then kept ones, which have another.
	widened := func(redundant, kept int) (stubTSDB, []int) {
		tsdb := stubTSDB{}
		releases := make([]int, redundant+kept)
		for i := range releases {
			table := own
			if i >= redundant {
				table = other
			}
			tsdb.segments = append(tsdb.segments, stubSegment{tables: []*tsTable{table}, released: &releases[i]})
		}
		return tsdb, releases
	}
	pin := func(limit uint64, tsdb stubTSDB) (*traceView, *countingLease, context.Context, error) {
		lease := &countingLease{limit: limit}
		ctx := query.WithBudgetLease(context.Background(), lease)
		view, err := (&trace{}).pinTraceView(ctx, nil, []*tsTable{own}, tsdb, nil, timestamp.TimeRange{})
		return view, lease, ctx, err
	}
	// charge returns what a view with those candidates is charged, and checks the releases of each.
	charge := func(redundant, kept int) uint64 {
		tsdb, releases := widened(redundant, kept)
		view, lease, ctx, err := pin(1<<30, tsdb)
		require.NoError(t, err)
		require.Len(t, view.completion, kept)
		require.Equal(t, redundant+kept, cap(view.completion))
		require.Equal(t, append(slices.Repeat([]int{1}, redundant), make([]int, kept)...), releases,
			"only the redundant candidates are released at once")
		used := lease.Used()
		view.release(ctx)
		view.release(ctx)
		require.Equal(t, slices.Repeat([]int{1}, redundant+kept), releases, "every candidate is released once")
		require.Zero(t, lease.Used())
		return used
	}
	none := charge(0, 1)
	three := charge(3, 1)
	require.Equal(t, none+3*slotBytes, three)
	// The room stays charged when every candidate is redundant and the view holds no segment.
	require.Equal(t, viewCharge(t, nil, []*tsTable{own})+3*slotBytes, charge(3, 0))

	for limit := range three {
		tsdb, releases := widened(3, 1)
		view, lease, _, err := pin(limit, tsdb)
		require.ErrorContains(t, err, "over the limit", "a budget of %d bytes out of %d", limit, three)
		require.Nil(t, view)
		require.Zero(t, lease.Used())
		require.Equal(t, []int{1, 1, 1, 1}, releases, "a budget of %d bytes out of %d", limit, three)
	}

	// A panic while the candidates are sorted out releases each of them once, also the one not reached yet and not again the one
	// already released, and gives back the room reserved for them.
	var releases [4]int
	var reserved uint64
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	tsdb := stubTSDB{segments: []storage.Segment[*tsTable, option]{
		stubSegment{tables: []*tsTable{own}, released: &releases[0]},
		stubSegment{tables: []*tsTable{other}, released: &releases[1]},
		stubSegment{released: &releases[2], onTables: func() { reserved = lease.Used() }},
		stubSegment{tables: []*tsTable{{}}, released: &releases[3]},
	}}
	require.PanicsWithValue(t, "no tables", func() {
		_, _ = (&trace{}).pinTraceView(ctx, nil, []*tsTable{own}, tsdb, nil, timestamp.TimeRange{})
	})
	require.GreaterOrEqual(t, reserved, 4*slotBytes, "the room for the segments is reserved when the panic happens")
	require.Zero(t, lease.Used())
	require.Equal(t, [4]int{1, 1, 1, 1}, releases)
}

// probeSIDX calls probe when its snapshot is taken, and has none.
type probeSIDX struct {
	sidx.SIDX
	probe func()
}

func (p probeSIDX) CurrentSnapshot() *sidx.Snapshot {
	p.probe()
	return nil
}

// The view's descriptor and its slots are reserved before a snapshot is taken: a budget without room for them pins none.
func TestOrderedTraceViewReservesBeforeItPins(t *testing.T) {
	// The view, one slot for an index and one for a table.
	storageBytes := uint64(unsafe.Sizeof(traceView{})) + 2*uint64(unsafe.Sizeof(uintptr(0)))
	for limit := range storageBytes {
		table := &tsTable{snapshot: &snapshot{ref: 1}}
		indexTaken := false
		var tableRefs []int32
		// The table's references are read at each charge, the refused one included.
		lease := &refusingLease{countingLease: countingLease{limit: limit}, refuse: func(uint64) bool {
			tableRefs = append(tableRefs, atomic.LoadInt32(&table.snapshot.ref))
			return false
		}}
		ctx := query.WithBudgetLease(context.Background(), lease)
		index := probeSIDX{probe: func() { indexTaken = true }}
		view, err := (&trace{}).pinTraceView(ctx, []sidx.SIDX{index}, []*tsTable{table}, nil, nil, timestamp.TimeRange{})
		require.ErrorContains(t, err, "over the limit", "a budget of %d bytes", limit)
		require.Nil(t, view)
		require.False(t, indexTaken, "the index snapshot is taken with a budget of %d bytes", limit)
		require.True(t, allRefs(tableRefs, 1), "the table snapshot is taken with a budget of %d bytes: %v", limit, tableRefs)
		require.Zero(t, lease.Used())
	}
}

// fenceHeld tells whether somebody holds the publication fence of the table.
func fenceHeld(table *tsTable) bool {
	if table.snapshotPublicationMu.TryLock() {
		table.snapshotPublicationMu.Unlock()
		return false
	}
	return true
}

// publicationWaits tells whether a publication waits for the publication fence of a table whose fence is held for reading.
func publicationWaits(table *tsTable) bool {
	if table.snapshotPublicationMu.TryRLock() {
		table.snapshotPublicationMu.RUnlock()
		return false
	}
	return true
}

// publishSnapshot replaces the snapshot of the table, as the introducer does, and closes the returned channel when it is done.
func publishSnapshot(ctx context.Context, table *tsTable) <-chan struct{} {
	done := make(chan struct{})
	run.Go(ctx, "publish-trace-snapshot", logger.GetLogger("test"), func(context.Context) {
		defer close(done)
		txn := snapshotpkg.NewTransaction()
		defer txn.Release()
		transition := snapshotpkg.NewTransition(table, func(*snapshot) *snapshot { return &snapshot{ref: 1, epoch: 2} })
		defer transition.Release()
		snapshotpkg.AddTransition(txn, transition)
		table.commitSnapshotTransaction(txn)
	})
	return done
}

func isClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// The index and table snapshots of a view are those of one publication, the tables that only complete traces included: a
// publication waits from before the first snapshot is taken until after the last one.
func TestOrderedTraceViewPinsOnePublication(t *testing.T) {
	// setup returns a table of the selection, one that only completes traces, and a storage that finds the latter.
	setup := func() (own, completion *tsTable, tsdb stubTSDB) {
		own, completion = &tsTable{snapshot: &snapshot{ref: 1, epoch: 1}}, &tsTable{snapshot: &snapshot{ref: 1, epoch: 1}}
		segment := stubSegment{tables: []*tsTable{completion}, released: new(int)}
		return own, completion, stubTSDB{segments: []storage.Segment[*tsTable, option]{segment}}
	}
	ctx := context.Background()

	t.Run("a publication during the acquisition waits for it", func(t *testing.T) {
		own, completion, tsdb := setup()
		tables := []*tsTable{own, completion}
		old := []*snapshot{own.snapshot, completion.snapshot}
		var published []<-chan struct{}
		index := probeSIDX{probe: func() {
			for _, table := range tables {
				require.True(t, fenceHeld(table), "the fence is held while the index snapshot is taken")
				done := publishSnapshot(ctx, table)
				published = append(published, done)
				require.Eventually(t, func() bool { return isClosed(done) || publicationWaits(table) }, 5*time.Second, time.Millisecond)
			}
		}}
		view, err := (&trace{}).pinTraceView(ctx, []sidx.SIDX{index}, []*tsTable{own}, tsdb, nil, timestamp.TimeRange{})
		require.NoError(t, err)
		defer view.release(ctx)
		require.Len(t, published, len(tables))
		for _, done := range published {
			require.Eventually(t, func() bool { return isClosed(done) }, 5*time.Second, time.Millisecond, "the fence stays closed")
		}
		require.Len(t, view.tables, len(tables))
		for i, table := range tables {
			require.Same(t, old[i], view.tables[i], "the view has the snapshot from before the publication")
			require.NotSame(t, old[i], table.snapshot, "the publication goes through")
		}
		view.release(ctx)
		for _, s := range old {
			require.Zero(t, atomic.LoadInt32(&s.ref), "the view had the last reference")
		}
	})

	t.Run("the fence is held until the last table snapshot is taken", func(t *testing.T) {
		own, completion, tsdb := setup()
		ownSnapshot := own.snapshot
		// Taking the snapshot of the completion table, the last one, waits for this lock.
		completion.Lock()
		unblock := sync.OnceFunc(completion.Unlock)
		defer unblock()
		var view *traceView
		var err error
		done := make(chan struct{})
		run.Go(ctx, "pin-trace-view", logger.GetLogger("test"), func(context.Context) {
			defer close(done)
			view, err = (&trace{}).pinTraceView(ctx, nil, []*tsTable{own}, tsdb, nil, timestamp.TimeRange{})
		})
		require.Eventually(t, func() bool { return atomic.LoadInt32(&ownSnapshot.ref) == 2 }, 5*time.Second, time.Millisecond)
		require.True(t, fenceHeld(own), "the fence of the selected table is open too early")
		require.True(t, fenceHeld(completion), "the fence of the completion table is open too early")
		unblock()
		require.Eventually(t, func() bool { return isClosed(done) }, 5*time.Second, time.Millisecond)
		require.NoError(t, err)
		defer view.release(ctx)
		require.False(t, fenceHeld(own), "the fence stays closed")
		require.False(t, fenceHeld(completion), "the fence stays closed")
	})

	t.Run("a panic during the acquisition opens the fences", func(t *testing.T) {
		own, completion, tsdb := setup()
		index := probeSIDX{probe: func() {
			require.True(t, fenceHeld(own), "the fence is held while the index snapshot is taken")
			require.True(t, fenceHeld(completion), "the fence is held while the index snapshot is taken")
			panic(injectedPanic)
		}}
		require.PanicsWithValue(t, injectedPanic, func() {
			_, _ = (&trace{}).pinTraceView(ctx, []sidx.SIDX{index}, []*tsTable{own}, tsdb, nil, timestamp.TimeRange{})
		})
		require.False(t, fenceHeld(own), "the fence of the selected table stays closed")
		require.False(t, fenceHeld(completion), "the fence of the completion table stays closed")
	})
}

// The view an ordered query pins is charged to it once, by the snapshots it refers to and not by what matches, and every
// reference and byte of it is given back once, however the query ends.
func TestOrderedTraceViewChargeAndRelease(t *testing.T) {
	// More traces than the first window of an incremental query, so that it selects some of them later.
	const perDay = firstTraceWindow + 44
	fixture := newViewFixture(t, perDay)
	defer fixture.cleanup()
	at := func(offset time.Duration) time.Time { return fixture.boundary.Add(offset) }
	oneDay := timestamp.NewInclusiveTimeRange(at(2*time.Hour), at(3*time.Hour))
	// The range ends close to midnight, so the next day completes its traces.
	completed := timestamp.NewInclusiveTimeRange(at(2*time.Hour), at(23*time.Hour+30*time.Minute))
	twoDays := timestamp.NewInclusiveTimeRange(at(2*time.Hour), at(27*time.Hour))
	all := timestamp.NewInclusiveTimeRange(fixture.boundary, at(47*time.Hour))

	t.Run("the charge follows the pinned snapshots and not the matches", func(t *testing.T) {
		more := newViewFixture(t, 4*perDay)
		defer more.cleanup()
		// charge selects the traces of the range, which are matches, and returns what the view is charged.
		charge := func(f *orderedFixture, timeRange timestamp.TimeRange, matches int) uint64 {
			// The two fixtures have their own midnight.
			shift := f.boundary.Sub(fixture.boundary)
			shifted := timestamp.NewInclusiveTimeRange(timeRange.Start.Add(shift), timeRange.End.Add(shift))
			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithBudgetLease(context.Background(), lease)
			source, release, err := openTraceView(ctx, t, f, f.tsdb, shifted)
			require.NoError(t, err)
			defer release()
			view := lease.Used()
			// Select every trace a few at a time. The candidates and the exact IDs are charged apart from the view, and so is
			// the block of the index that is being read. The index of each day has one block, all of one size, so on top of
			// the others there is always that one block, or nothing once a block is read to its end.
			source.window = 16
			selected := 0
			var block uint64
			for !source.done {
				batch, nextErr := source.next(ctx)
				require.NoError(t, nextErr)
				selected += len(batch.traceIDsOrder)
				releaseBlockCursorList(batch.cursors)
				require.Equal(t, view, source.view.charged, "the view charge does not follow the matches, %d selected", selected)
				apart := view + source.charged + source.seen.charged
				if block == 0 {
					require.Greater(t, lease.Used(), apart, "the block of the index is charged")
					block = lease.Used() - apart
				}
				require.Contains(t, []uint64{apart, apart + block}, lease.Used(),
					"the view charge does not follow the matches, %d selected", selected)
			}
			require.Equal(t, matches, selected)
			require.Zero(t, source.charged, "no candidate is left")
			require.Equal(t, view+source.seen.charged, lease.Used(), "the index is read to its end")
			release()
			require.Zero(t, lease.Used())
			return view
		}
		one, withCompletion := charge(fixture, oneDay, perDay), charge(fixture, completed, perDay)
		two := charge(fixture, twoDays, 2*perDay)
		require.NotZero(t, one, "the pinned view is charged")
		require.Greater(t, withCompletion, one, "the completion segment and its table snapshot are charged")
		require.Greater(t, two, withCompletion, "the second index snapshot is charged")
		require.Equal(t, one, charge(more, oneDay, 4*perDay))
		require.Equal(t, withCompletion, charge(more, completed, 4*perDay))
		require.Equal(t, two, charge(more, twoDays, 8*perDay))
	})

	t.Run("a budget too small for the view fails the query", func(t *testing.T) {
		held := holdSnapshots(t, fixture, all)
		defer held.release()
		budget := protector.NewQueryBudget(limitedMemory{limit: 128 << 20})
		ctx, releaseLease, err := budget.AdmitStreamContext(context.Background())
		require.NoError(t, err)
		defer releaseLease()
		lease, ok := query.BudgetLeaseFromContext(ctx)
		require.True(t, ok)
		require.NoError(t, lease.Charge(lease.Limit()-lease.Used()-1))
		baseline := lease.Used()

		var open atomic.Int64
		_, release, err := openTraceView(ctx, t, fixture, countingTSDB{TSDB: fixture.tsdb, open: &open}, completed)
		defer release()
		require.ErrorIs(t, err, protector.ErrQueryResourceExhausted)
		require.Equal(t, baseline, lease.Used())
		require.Zero(t, open.Load(), "a completion segment is still open")

		result, err := fixture.query(ctx, orderedQuery{index: orderedTimestampIndex, timeRange: twoDays})
		require.ErrorIs(t, err, protector.ErrQueryResourceExhausted)
		require.Nil(t, result)
		require.Equal(t, baseline, lease.Used())
		release()
		held.requireRefs(t, 2)
	})

	t.Run("every budget short of the view leaves nothing held", func(t *testing.T) {
		held := holdSnapshots(t, fixture, all)
		defer held.release()
		var open atomic.Int64
		// openWithin opens the view within limit bytes and releases it again. It returns what it held.
		openWithin := func(limit uint64) (uint64, error) {
			lease := &countingLease{limit: limit}
			ctx := query.WithBudgetLease(context.Background(), lease)
			_, release, err := openTraceView(ctx, t, fixture, countingTSDB{TSDB: fixture.tsdb, open: &open}, completed)
			used := lease.Used()
			release()
			require.Zero(t, lease.Used())
			require.Zero(t, open.Load(), "a completion segment is still open")
			return used, err
		}
		full, err := openWithin(1 << 30)
		require.NoError(t, err)
		require.NotZero(t, full)
		for limit := range full {
			used, openErr := openWithin(limit)
			require.ErrorContains(t, openErr, "over the limit", "a budget of %d bytes out of %d", limit, full)
			require.Zero(t, used, "a budget of %d bytes out of %d", limit, full)
		}
		_, err = openWithin(full)
		require.NoError(t, err)
		held.requireRefs(t, 2)
	})

	t.Run("a failure of the completion lookup leaves nothing held", func(t *testing.T) {
		held := holdSnapshots(t, fixture, all)
		defer held.release()
		lease := &countingLease{limit: 1 << 30}
		require.NoError(t, lease.Charge(100))
		ctx := query.WithBudgetLease(context.Background(), lease)
		var open atomic.Int64
		segments, err := countingTSDB{TSDB: fixture.tsdb, open: &open}.SelectSegments(completed, true)
		require.NoError(t, err)
		defer func() {
			for _, segment := range segments {
				segment.DecRef()
			}
		}()
		tables := collectTables(segments)
		qo, instances, req := prepareViewQuery(t, fixture, tables, completed)
		failure := errors.New("cannot select segments")
		source, err := fixture.tr.newOrderedTraceSource(ctx, tables, qo, instances, req, 0, stubTSDB{err: failure}, segments, completed)
		require.ErrorIs(t, err, failure)
		require.Nil(t, source)
		require.Equal(t, uint64(100), lease.Used())
		require.Equal(t, int64(len(segments)), open.Load(), "the selected segments stay the caller's")
		held.requireRefs(t, 2)
	})

	t.Run("a refusal at any step of a query leaves nothing held", func(t *testing.T) {
		held := holdSnapshots(t, fixture, all)
		defer held.release()
		refused := 0
		for n := 1; ; n++ {
			calls := 0
			lease := &refusingLease{countingLease: countingLease{limit: 1 << 30}, refuse: func(uint64) bool {
				calls++
				return calls == n
			}}
			ctx := query.WithBudgetLease(context.Background(), lease)
			result, err := fixture.query(ctx, orderedQuery{index: orderedTimestampIndex, timeRange: oneDay, limit: 2})
			if err == nil {
				collectResults(t, result)
				result.Release()
			} else {
				require.ErrorContains(t, err, "refused")
				refused++
			}
			require.Zero(t, lease.Used())
			held.requireRefs(t, 2)
			if calls < n {
				break
			}
		}
		require.NotZero(t, refused)
	})

	// open starts an incremental query over one day and takes its first trace.
	open := func(t *testing.T, ctx context.Context) (model.TraceQueryResult, string) {
		t.Helper()
		result, err := fixture.query(ctx, orderedQuery{index: orderedTimestampIndex, timeRange: oneDay})
		require.NoError(t, err)
		first := result.Pull()
		require.NotNil(t, first)
		require.NoError(t, first.Error)
		first.Charge.Release()
		return result, first.TID
	}
	for _, tc := range []struct {
		leave func(t *testing.T, cancel context.CancelFunc, result model.TraceQueryResult, held *heldSnapshots)
		name  string
	}{
		{name: "normal drain", leave: func(t *testing.T, _ context.CancelFunc, result model.TraceQueryResult, held *heldSnapshots) {
			require.Len(t, collectResults(t, result), perDay-1)
			// The index is read to its end, so its snapshot is given up. The blocks are read until the release.
			require.Eventually(t, func() bool { return allRefs(held.indexRefs(t), 2) }, 5*time.Second, 10*time.Millisecond)
			require.True(t, allRefs(held.tableRefs(), 3), "tables %v", held.tableRefs())
		}},
		{name: "cancellation", leave: func(t *testing.T, cancel context.CancelFunc, result model.TraceQueryResult, _ *heldSnapshots) {
			cancel()
			require.ErrorIs(t, result.Pull().Error, context.Canceled)
		}},
		{name: "early close", leave: func(*testing.T, context.CancelFunc, model.TraceQueryResult, *heldSnapshots) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The day of oneDay is the first one.
			held := holdSnapshots(t, fixture, oneDay)
			defer held.release()
			held.requireRefs(t, 2)
			lease := &countingLease{limit: 1 << 30}
			ctx, cancel := context.WithCancel(query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease))
			defer cancel()
			result, _ := open(t, ctx)
			defer result.Release()
			require.True(t, allRefs(held.tableRefs(), 3), "tables %v", held.tableRefs())
			tc.leave(t, cancel, result, held)
			result.Release()
			require.Zero(t, lease.Used())
			held.requireRefs(t, 2)
			// A repeated close gives nothing back twice.
			result.Release()
			require.Zero(t, lease.Used())
			held.requireRefs(t, 2)
		})
	}

	t.Run("cancellation before and during the selection", func(t *testing.T) {
		held := holdSnapshots(t, fixture, oneDay)
		defer held.release()
		lease := &countingLease{limit: 1 << 30}
		ctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), lease))
		defer cancel()
		source, release, err := openTraceView(ctx, t, fixture, fixture.tsdb, oneDay)
		require.NoError(t, err)
		defer release()
		view := lease.Used()
		require.NotZero(t, view)
		require.NoError(t, source.selectTraces(ctx, 1))
		cancel()
		require.ErrorIs(t, source.selectTraces(ctx, perDay), context.Canceled)
		require.Equal(t, view, lease.Used(), "the view stays until its release")
		require.True(t, allRefs(held.indexRefs(t), 2), "a failed selection gives the index up: %v", held.indexRefs(t))
		require.True(t, allRefs(held.tableRefs(), 3), "tables %v", held.tableRefs())
		release()
		require.Zero(t, lease.Used())
		held.requireRefs(t, 2)

		_, releaseCanceled, err := openTraceView(ctx, t, fixture, fixture.tsdb, oneDay)
		defer releaseCanceled()
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, lease.Used())
		held.requireRefs(t, 2)
	})

	t.Run("the trace limit gives the index up before the release", func(t *testing.T) {
		held := holdSnapshots(t, fixture, twoDays)
		defer held.release()
		require.Len(t, held.indexes, 2)
		held.requireRefs(t, 2)
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		const limit = 3
		source, release := openCandidateSource(ctx, t, fixture,
			orderedQuery{index: orderedTimestampIndex, timeRange: twoDays, limit: limit}, 0, 1)
		defer release()
		view := lease.Used()
		require.False(t, slices.ContainsFunc(held.indexRefs(t), func(ref int32) bool { return ref < 3 }), "indexes %v", held.indexRefs(t))
		// The index has many more traces, so the limit and not its end stops the selection.
		require.NoError(t, source.selectTraces(ctx, perDay))
		require.Len(t, source.pending, limit)
		require.True(t, allRefs(held.indexRefs(t), 2), "both indexes are given up: %v", held.indexRefs(t))
		require.True(t, allRefs(held.tableRefs(), 3), "tables %v", held.tableRefs())
		require.Equal(t, view, lease.Used()-source.charged-source.seen.charged, "the view stays charged")
		release()
		require.Zero(t, lease.Used())
		held.requireRefs(t, 2)
	})

	t.Run("a repeated release of the source", func(t *testing.T) {
		held := holdSnapshots(t, fixture, all)
		defer held.release()
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		var open atomic.Int64
		source, release, err := openTraceView(ctx, t, fixture, countingTSDB{TSDB: fixture.tsdb, open: &open}, completed)
		require.NoError(t, err)
		defer release()
		require.NotZero(t, lease.Used())
		require.Equal(t, int64(1), open.Load(), "the view holds the segment that completes the traces")
		source.release(ctx)
		source.release(ctx)
		require.Zero(t, lease.Used())
		require.Zero(t, open.Load())
		release()
		held.requireRefs(t, 2)
	})

	// This writes to the fixture, so it comes last.
	t.Run("a newer publication does not change the pinned view", func(t *testing.T) {
		held := holdSnapshots(t, fixture, oneDay)
		defer held.release()
		held.requireRefs(t, 2)
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease)
		result, first := open(t, ctx)
		defer result.Release()
		last := fmt.Sprintf("trace-0-%04d", perDay-1)
		fixture.write(t, []orderedSpan{
			{traceID: "late", spanID: "late-span", at: at(2*time.Hour + time.Second), series: 1},
			{traceID: last, spanID: "late-span-of-the-last", at: at(2*time.Hour + 2*time.Second), series: 1},
		})
		// The tables have given up the old snapshots. Before the later windows are read, the query must keep both itself, not
		// only by the references of the test: the index is not read to its end yet.
		require.Eventually(t, func() bool {
			return allRefs(held.tableRefs(), 2) && !slices.ContainsFunc(held.indexRefs(t), func(ref int32) bool { return ref < 2 })
		}, 5*time.Second, 10*time.Millisecond, "tables %v and indexes %v", held.tableRefs(), held.indexRefs(t))
		got := []string{first}
		for _, r := range collectResults(t, result) {
			require.Equal(t, []string{r.TID + "-span"}, r.SpanIDs)
			got = append(got, r.TID)
		}
		want := make([]string, 0, perDay)
		for i := range perDay {
			want = append(want, fmt.Sprintf("trace-0-%04d", i))
		}
		require.Equal(t, want, got)
		// The blocks are read until the release, so the query still keeps the old table snapshot, and only that one.
		require.True(t, allRefs(held.tableRefs(), 2), "tables %v", held.tableRefs())
		require.True(t, allRefs(held.indexRefs(t), 1), "indexes %v", held.indexRefs(t))

		fresh, err := fixture.query(context.Background(), orderedQuery{index: orderedTimestampIndex, timeRange: oneDay})
		require.NoError(t, err)
		defer fresh.Release()
		published := make(map[string][]string, perDay+1)
		for _, r := range collectResults(t, fresh) {
			published[r.TID] = append(published[r.TID], r.SpanIDs...)
		}
		require.Len(t, published, perDay+1, "the new trace is published")
		require.Equal(t, []string{"late-span"}, published["late"])
		require.ElementsMatch(t, []string{last + "-span", "late-span-of-the-last"}, published[last], "the new span is published")
		fresh.Release()

		result.Release()
		result.Release()
		require.Zero(t, lease.Used())
		// The tables have given up the old snapshots, so only the references of the test are left.
		held.requireRefs(t, 1)
	})
}
