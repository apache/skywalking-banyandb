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
	"fmt"
	"math"

	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// traceGroupBudgetShare is the share of the free query budget one group of traces may use: the rest is left for what the
// caller does with the group before it asks for the next one (encoding it, and the copies of that).
const traceGroupBudgetShare = 4

// traceGroupLoader decodes the spans of the traces of one or more scan batches a group at a time. A group is as many whole traces, in the
// order of the batch, as the query budget has room for (at least one trace), so the spans held at once follow the budget and
// not the limit of the query. The group is given up when the next one is asked for, and its charge goes back to the lease.
//
// For a caller that gives each trace up before it asks for many more, a group is sized by query.BatchBytes with everything a
// decoded trace takes, and every trace carries its own charge, which the caller releases.
type traceGroupLoader struct {
	// source has the batches that follow the current one. It is nil when there is only one.
	source *orderedTraceSource
	// window is the charge for the cursors of the current batch.
	window         *query.HeldCharge
	byTrace        map[string][]*blockCursor
	keys           map[string]int64
	schemaTagTypes map[string]pbv1.ValueType
	order          []string
	snapshots      []*snapshot
	tagCols        []string
	budgetBytes    int64
	charged        uint64
	next           int
	incremental    bool
	excludeSpan    bool
}

// newTraceGroupLoader takes the cursors, the snapshots and the source of batch.
func newTraceGroupLoader(batch *scanBatch, qo queryOptions) *traceGroupLoader {
	loader := &traceGroupLoader{
		schemaTagTypes: qo.schemaTagTypes, excludeSpan: qo.ExcludeSpan,
		byTrace: make(map[string][]*blockCursor), incremental: qo.incremental,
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
	l.window, batch.charge = batch.charge, nil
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
		// Every cursor of the last window is used up.
		l.window.Release()
		// The source gives back the bytes of the IDs it forgets while it selects the next window, so nothing here may
		// refer to them any longer, also not the unused capacity of a slice.
		clear(l.order)
		l.order, l.next, l.keys = l.order[:0], 0, nil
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
	if l.incremental {
		limit := query.BatchBytes(ctx, query.DecodeGroupBytes)
		if l.budgetBytes > 0 {
			limit = min(limit, uint64(l.budgetBytes))
		}
		return limit
	}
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
	for l.next < len(l.order) {
		traceID := l.order[l.next]
		var traceBytes uint64
		for _, cursor := range l.byTrace[traceID] {
			traceBytes += cursor.bm.uncompressedSpanSizeBytes
			if l.incremental {
				traceBytes += cursor.bm.count * decodedSpanBytes(len(l.tagCols))
			}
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
	if l.incremental && err == nil {
		return results, chargeTraces(ctx, results, charged)
	}
	l.charged = charged
	return results, err
}

// decodedSpanBytes estimates what a decoded span takes besides its content.
func decodedSpanBytes(tags int) uint64 {
	return uint64(query.DecodedSpanBytes + tags*query.DecodedTagBytes)
}

// chargeTraces hands the charge for the content of the traces over to them, and charges what else they take, their IDs among
// it: a result may be kept after the scan has forgotten its ID. The content was charged before it was read, so a trace whose
// content does not fit has failed already.
//
// The rest falls short only when one trace takes what is left of the lease. That fails a public stream. A data node of a
// cluster cannot tell one from a query that collects its result, which was never charged for the rest and must not fail for
// it, so there it is charged as far as it goes: the liaison charges each trace of a stream in full.
func chargeTraces(ctx context.Context, results []*model.TraceResult, charged uint64) error {
	for i, result := range results {
		var content uint64
		for _, span := range result.Spans {
			content += uint64(len(span))
		}
		// The block metadata, which the charge follows, may differ a little from the spans.
		content = min(content, charged)
		charged -= content
		extra := uint64(len(result.TID)) + uint64(len(result.SpanIDs))*decodedSpanBytes(len(result.Tags))
		if !query.PublicStream(ctx) {
			extra = query.ChargeAvailable(ctx, extra)
		} else if err := query.Charge(ctx, extra); err != nil {
			query.Refund(ctx, charged+content)
			releaseTraceResults(results[:i])
			return fmt.Errorf("trace %s does not fit the query: %w", result.TID, err)
		}
		result.Charge = query.HoldCharge(ctx, content+extra)
	}
	if len(results) > 0 && charged > 0 {
		results[0].Charge = query.HoldCharge(ctx, charged).Join(results[0].Charge)
		return nil
	}
	query.Refund(ctx, charged)
	return nil
}

func releaseTraceResults(results []*model.TraceResult) {
	for _, result := range results {
		if result != nil {
			result.Charge.Release()
		}
	}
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
	for l.next < len(l.order) {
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
			releaseTraceResults(results)
			return nil, err
		}
		releaseBlockCursorList(retry)
		held += charged
		if l.incremental {
			// The charge has the span IDs and tags. The objects around them count for the size of the group too.
			if err = chargeTraces(ctx, traceResults, charged); err != nil {
				releaseTraceResults(results)
				return nil, err
			}
			for _, result := range traceResults {
				held += result.Charge.Size() - min(charged, result.Charge.Size())
			}
		} else {
			l.charged += charged
		}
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
	l.window.Release()
	if l.source != nil {
		l.source.release(ctx)
	}
}
