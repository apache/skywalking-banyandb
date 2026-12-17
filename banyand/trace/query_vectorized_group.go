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

package trace

import (
	"context"
	"errors"
	"math"

	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// traceGroupBudgetShare is the share of the free query budget one group of traces may use: the rest is left for what the
// caller does with the group before it asks for the next one (encoding it, and the copies of that).
const traceGroupBudgetShare = 4

// incrementalGroupTraces is the most traces a group may hold when the caller gives each trace up before it asks for many more.
// The decoded spans and tags would otherwise fill the budget share, and take several times that in memory.
const incrementalGroupTraces = 64

// traceGroupLoader decodes the spans of the traces of one or more scan batches a group at a time. A group is as many whole traces, in the
// order of the batch, as the query budget has room for (at least one trace), so the spans held at once follow the budget and
// not the limit of the query. The group is given up when the next one is asked for, and its charge goes back to the lease.
type traceGroupLoader struct {
	// source has the batches that follow the current one. It is nil when there is only one.
	source         *orderedTraceSource
	byTrace        map[string][]*blockCursor
	keys           map[string]int64
	schemaTagTypes map[string]pbv1.ValueType
	order          []string
	snapshots      []*snapshot
	tagCols        []string
	budgetBytes    int64
	charged        uint64
	next           int
	maxTraces      int
	excludeSpan    bool
}

// newTraceGroupLoader takes the cursors, the snapshots and the source of batch.
func newTraceGroupLoader(batch *scanBatch, qo queryOptions) *traceGroupLoader {
	loader := &traceGroupLoader{
		schemaTagTypes: qo.schemaTagTypes, excludeSpan: qo.ExcludeSpan,
		byTrace: make(map[string][]*blockCursor), maxTraces: math.MaxInt,
	}
	if qo.incremental {
		loader.maxTraces = incrementalGroupTraces
	}
	if qo.QueryMemoryMiB > 0 {
		loader.budgetBytes = int64(qo.QueryMemoryMiB) * 1024 * 1024
	}
	if qo.TagProjection != nil && len(qo.TagProjection.Names) > 0 {
		loader.tagCols = append([]string(nil), qo.TagProjection.Names...)
	}
	if batch == nil {
		return loader
	}
	loader.snapshots, batch.snapshots = batch.snapshots, nil
	loader.source, batch.source = batch.source, nil
	loader.setBatch(batch)
	return loader
}

// setBatch makes batch the current one. It keeps the cursors of the traces the batch selects and releases the others. Every
// trace of the batch before it must have been loaded.
func (l *traceGroupLoader) setBatch(batch *scanBatch) {
	l.keys = batch.keys
	l.order, l.next = l.order[:0], 0
	selected := make(map[string]struct{}, len(batch.traceIDsOrder))
	for _, traceID := range batch.traceIDsOrder {
		selected[traceID] = struct{}{}
	}
	for _, cursor := range batch.cursors {
		if cursor == nil {
			continue
		}
		traceID := cursor.bm.traceID
		if _, ok := selected[traceID]; !ok {
			releaseBlockCursor(cursor)
			continue
		}
		l.byTrace[traceID] = append(l.byTrace[traceID], cursor)
	}
	batch.cursors = nil
	// A trace listed twice is loaded once, at its first place.
	queued := make(map[string]struct{}, len(l.byTrace))
	for _, traceID := range batch.traceIDsOrder {
		if _, found := l.byTrace[traceID]; !found {
			continue
		}
		if _, dup := queued[traceID]; dup {
			continue
		}
		queued[traceID] = struct{}{}
		l.order = append(l.order, traceID)
	}
}

// refill moves to the next batch that has a trace, if the current one is used up.
func (l *traceGroupLoader) refill(ctx context.Context) error {
	for l.next >= len(l.order) && l.source != nil && !l.source.done {
		batch, err := l.source.next(ctx)
		if err != nil {
			return err
		}
		l.setBatch(batch)
	}
	return nil
}

// exhausted reports that every trace has been loaded.
func (l *traceGroupLoader) exhausted() bool {
	return l.next >= len(l.order) && (l.source == nil || l.source.done)
}

// groupLimit is how many span bytes the next group may hold, or 0 for no limit. It is a share of what the query budget has
// left, and never more than the soft limit of the query; with neither, one group holds every trace, as before.
func (l *traceGroupLoader) groupLimit(ctx context.Context) uint64 {
	var limit uint64
	if lease, ok := query.BudgetLeaseFromContext(ctx); ok {
		free := uint64(0)
		if lease.Limit() > lease.Used() {
			free = lease.Limit() - lease.Used()
		}
		limit = max(free/traceGroupBudgetShare, 1)
	}
	if l.budgetBytes > 0 && (limit == 0 || uint64(l.budgetBytes) < limit) {
		limit = uint64(l.budgetBytes)
	}
	return limit
}

// load returns the next group of traces, after it has given the budget of the previous group back. A group does not reach
// into the next batch. It returns nil once every trace has been loaded.
func (l *traceGroupLoader) load(ctx context.Context) ([]*model.TraceResult, error) {
	l.refund(ctx)
	if err := l.refill(ctx); err != nil {
		return nil, err
	}
	if l.next >= len(l.order) {
		return nil, nil
	}
	limit := l.groupLimit(ctx)
	if l.excludeSpan {
		return l.loadByPayload(ctx, limit)
	}
	var (
		ids     []string
		cursors []*blockCursor
		size    uint64
	)
	for l.next < len(l.order) && len(ids) < l.maxTraces {
		traceID := l.order[l.next]
		var traceBytes uint64
		for _, cursor := range l.byTrace[traceID] {
			traceBytes += cursor.bm.uncompressedSpanSizeBytes
		}
		if len(ids) > 0 && limit > 0 && size+traceBytes > limit {
			break
		}
		ids = append(ids, traceID)
		cursors = append(cursors, l.byTrace[traceID]...)
		size += traceBytes
		delete(l.byTrace, traceID)
		l.next++
	}
	group := &scanBatch{traceBatch: traceBatch{traceIDsOrder: ids, keys: l.keys}, cursors: cursors}
	results, charged, err := assembleVectorizedTraceResultsCharged(ctx, group, l.tagCols, l.schemaTagTypes, l.budgetBytes, l.excludeSpan)
	l.charged = charged
	return results, err
}

// errTraceGroupFull reports that a trace does not fit the room left in the group being loaded.
var errTraceGroupFull = errors.New("trace does not fit the group")

// loadByPayload loads the next group of a span-excluded query. The block metadata only sizes the span bodies, which such a
// query does not hold, and the size of the span IDs and projected tags is only known once a block is decoded. So every
// trace is charged to the lease block by block as it is decoded. The first trace of a group is bounded by the lease and
// the query threshold only, so a group always holds one trace. A later trace may only use the room the group has left
// under the group limit and the threshold: if one of its blocks does not fit, or the lease refuses it, what the trace
// charged is refunded, its decoded data is dropped, and the trace is loaded again as the first trace of the next group.
func (l *traceGroupLoader) loadByPayload(ctx context.Context, limit uint64) ([]*model.TraceResult, error) {
	var (
		results []*model.TraceResult
		held    uint64
	)
	for l.next < len(l.order) && len(results) < l.maxTraces {
		traceCtx := ctx
		traceID := l.order[l.next]
		cursors := l.byTrace[traceID]
		var retry []*blockCursor
		if len(results) > 0 {
			room := l.groupRoom(held, limit)
			if room == 0 {
				break
			}
			base, _ := query.BudgetLeaseFromContext(ctx)
			traceCtx = query.WithBudgetLease(ctx, &groupRoomLease{base: base, room: room})
			// The assembly consumes the cursors, so keep copies to load the trace again if it has to wait.
			retry = cloneBlockCursors(cursors)
		}
		delete(l.byTrace, traceID)
		l.next++
		group := &scanBatch{traceBatch: traceBatch{traceIDsOrder: []string{traceID}, keys: l.keys}, cursors: cursors}
		traceResults, charged, err := assembleVectorizedTraceResultsCharged(traceCtx, group, l.tagCols, l.schemaTagTypes, l.budgetBytes, true)
		if err != nil {
			if retry != nil && ctx.Err() == nil {
				query.Refund(ctx, charged)
				l.byTrace[traceID] = retry
				l.next--
				break
			}
			releaseBlockCursorList(retry)
			l.charged += charged
			return nil, err
		}
		releaseBlockCursorList(retry)
		l.charged += charged
		held += charged
		results = append(results, traceResults...)
	}
	return results, nil
}

// groupRoom is how many bytes a group holding held bytes may still take under the group limit and the query threshold.
func (l *traceGroupLoader) groupRoom(held, limit uint64) uint64 {
	room := uint64(math.MaxUint64)
	if limit > 0 {
		room = min(room, limit)
	}
	if l.budgetBytes > 0 {
		room = min(room, uint64(l.budgetBytes))
	}
	if held >= room {
		return 0
	}
	return room - held
}

// groupRoomLease charges a trace to the query lease, but refuses any charge beyond the room its group has left.
type groupRoomLease struct {
	base query.BudgetLease
	room uint64
	used uint64
}

func (r *groupRoomLease) Charge(bytes uint64) error {
	if r.used+bytes > r.room {
		return errTraceGroupFull
	}
	if r.base != nil {
		if err := r.base.Charge(bytes); err != nil {
			return err
		}
	}
	r.used += bytes
	return nil
}

func (r *groupRoomLease) Refund(bytes uint64) {
	bytes = min(bytes, r.used)
	r.used -= bytes
	if r.base != nil {
		r.base.Refund(bytes)
	}
}

func (r *groupRoomLease) Limit() uint64 {
	if r.base != nil {
		return r.base.Limit()
	}
	return r.room
}

func (r *groupRoomLease) Used() uint64 {
	if r.base != nil {
		return r.base.Used()
	}
	return r.used
}

func (r *groupRoomLease) Owner() any {
	if r.base != nil {
		return r.base.Owner()
	}
	return r
}

// cloneBlockCursors returns fresh cursors over the same blocks as cursors.
func cloneBlockCursors(cursors []*blockCursor) []*blockCursor {
	clones := make([]*blockCursor, 0, len(cursors))
	for _, cursor := range cursors {
		clone := generateBlockCursor()
		clone.init(cursor.p, &cursor.bm, queryOptions{
			TraceQueryOptions: model.TraceQueryOptions{TagProjection: cursor.tagProjection},
			schemaTagTypes:    cursor.schemaTagTypes,
		})
		clones = append(clones, clone)
	}
	return clones
}

func releaseBlockCursorList(cursors []*blockCursor) {
	for _, cursor := range cursors {
		releaseBlockCursor(cursor)
	}
}

// refund gives the budget of the group in hand back.
func (l *traceGroupLoader) refund(ctx context.Context) {
	if l.charged > 0 {
		query.Refund(ctx, l.charged)
		l.charged = 0
	}
}

// release drops the cursors that were not loaded, refunds the group in hand and releases the snapshots.
func (l *traceGroupLoader) release(ctx context.Context) {
	l.refund(ctx)
	for traceID, cursors := range l.byTrace {
		for _, cursor := range cursors {
			releaseBlockCursor(cursor)
		}
		delete(l.byTrace, traceID)
	}
	l.next = len(l.order)
	for _, snapshot := range l.snapshots {
		snapshot.decRef()
	}
	l.snapshots = nil
	if l.source != nil {
		l.source.release(ctx)
	}
}
