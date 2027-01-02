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
	"fmt"
	"unsafe"

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// The bytes of one slot of each array of references a traceView holds.
const (
	indexRefBytes   = uint64(unsafe.Sizeof((*sidx.Snapshot)(nil)))
	tableRefBytes   = uint64(unsafe.Sizeof((*snapshot)(nil)))
	segmentRefBytes = uint64(unsafe.Sizeof(storage.Segment[*tsTable, option](nil)))
)

// traceView is the local read view of an ordered query: the snapshots of the indexes and of the tables, all of one
// publication, and the segments that only complete traces. It is the only owner of these references. The index cursor
// borrows the index snapshots with references of its own (see lendIndexes). The block cursors read the table snapshots
// without any, so they must be released before the view. It is not safe for concurrent use.
//
// The view charges the query for:
//   - itself and its arrays of references, at their capacity, before they are allocated;
//   - the descriptor and the array of part references of each pinned snapshot, at its capacity, once per view. A newer
//     publication may leave the views of queries as the only users of them.
//
// The parts a snapshot refers to, with their data, filters and metadata, are shared between publications and queries, and
// belong to the storage layer: they are not charged. Nothing here grows with the matches of the query. The candidates and the
// exact IDs are charged apart from the view (see traceCandidates and seenTraces).
type traceView struct {
	indexes []*sidx.Snapshot
	tables  []*snapshot
	// completion are the segments that only complete traces. The query owns the others.
	completion []storage.Segment[*tsTable, option]
	charged    uint64
}

// pinTraceView takes references to the current snapshots of the indexes and the tables, all of the same publication, and to
// the segments that only complete traces (see completionTables). The caller must release the view. On an error or a panic
// nothing is held or charged.
func (t *trace) pinTraceView(
	ctx context.Context,
	sidxInstances []sidx.SIDX,
	tables []*tsTable,
	tsdb storage.TSDB[*tsTable, option],
	selected []storage.Segment[*tsTable, option],
	timeRange timestamp.TimeRange,
) (*traceView, error) {
	// pending is what the view will hold. It stays on the stack until everything is reserved and acquired, and is released
	// unless the caller gets it.
	var pending traceView
	handedOver := false
	defer func() {
		if !handedOver {
			pending.release(ctx)
		}
	}()
	reserve := func(size uint64) error {
		if err := query.Charge(ctx, size); err != nil {
			return err
		}
		pending.charged += size
		return nil
	}
	var err error
	tables, pending.completion, err = t.completionTables(tsdb, selected, timeRange, tables, func(segments int) error {
		return reserve(uint64(segments) * segmentRefBytes)
	})
	if err == nil {
		err = reserve(uint64(unsafe.Sizeof(traceView{})) + uint64(len(sidxInstances))*indexRefBytes + uint64(len(tables))*tableRefBytes)
	}
	if err == nil {
		pending.acquire(sidxInstances, tables)
		// What the snapshots retain is known once they are pinned. It exists already, and is charged after the publication
		// fence is open again.
		err = reserve(pending.backingBytes())
	}
	if err != nil {
		return nil, fmt.Errorf("pin the trace view: %w", err)
	}
	v := pending
	handedOver = true
	return &v, nil
}

// acquire takes the current snapshots of the indexes and the tables behind the publication fence. The view holds each as soon
// as it is taken.
func (v *traceView) acquire(sidxInstances []sidx.SIDX, tables []*tsTable) {
	defer acquireSnapshotPublicationView(tables)()
	v.indexes = make([]*sidx.Snapshot, 0, len(sidxInstances))
	for _, instance := range sidxInstances {
		if index := instance.CurrentSnapshot(); index != nil {
			v.indexes = append(v.indexes, index)
		}
	}
	v.tables = make([]*snapshot, 0, len(tables))
	for _, table := range tables {
		if s := table.currentSnapshot(); s != nil {
			v.tables = append(v.tables, s)
		}
	}
}

// backingBytes is what the pinned snapshots retain themselves, without their parts.
func (v *traceView) backingBytes() uint64 {
	var size uint64
	for _, index := range v.indexes {
		size += index.RetainedBytes()
	}
	for _, s := range v.tables {
		size += s.retainedBytes()
	}
	return size
}

// lendIndexes returns the index snapshots with another reference to each, which the borrower releases.
func (v *traceView) lendIndexes() []*sidx.Snapshot {
	for _, index := range v.indexes {
		index.IncRef()
	}
	return v.indexes
}

// releaseIndexes gives up the index snapshots, which nothing needs once the index is not read any further. Their charge
// stays until release.
func (v *traceView) releaseIndexes() {
	indexes := v.indexes
	v.indexes = nil
	releaseEvery(indexes, (*sidx.Snapshot).DecRef)
}

// release gives up every reference and charge the view holds, also when giving one of them up panics; the panic then goes
// on to the caller. It can be called more than once.
func (v *traceView) release(ctx context.Context) {
	tables, completion, charged := v.tables, v.completion, v.charged
	v.tables, v.completion, v.charged = nil, nil, 0
	// Deferred calls run also after a panic, the last one first.
	defer query.Refund(ctx, charged)
	defer releaseTraceCompletionSegments(completion)
	defer releaseEvery(tables, (*snapshot).decRef)
	v.releaseIndexes() //nolint:contextcheck // reference counting cleanup does not require context.
}
