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

package stream

import (
	"bytes"
	"context"
	"fmt"
	"sort"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// mergeRowRef points at a single active row inside a consumed input batch. It
// buffers a reference (batch pointer + row index) rather than deep-copying the
// row, so the sort operates on lightweight handles and the row payload is
// gathered lazily during emission.
type mergeRowRef struct {
	batch  *vectorized.RecordBatch
	src    *mergeBatch
	arrive int
	row    int
}

// mergeBatch tracks one consumed input batch: the bytes charged for it and how
// many of its rows the merge still references. When the last row is pruned the
// batch is garbage and exactly the charged bytes are refunded.
type mergeBatch struct {
	charged  uint64
	retained int
	// size is the number of rows the batch holds.
	size int
	// move marks, during one compaction, a batch whose retained rows are being copied out of it.
	move bool
}

// SortedMerge is a globally-ordering breaker over stream RecordBatches.
//
// It Consumes every input batch (buffering row references), Finalize sorts them
// stably by the schema order key, and NextBatch emits key-ordered output batches
// sized to batchSize. Time-order keys on the Timestamp int64 column (stream
// timestamps are non-negative UnixNano, so a direct int64 compare matches the
// row path's convert.Uint64ToBytes big-endian byte order); index-order keys on
// the OrderKey comparable-bytes column (byte-lexicographic, matching the row
// path's MarshalTagValue bytes). asc/desc is honored; ties preserve input
// arrival order so downstream first-seen dedup stays deterministic.
type SortedMerge struct {
	schema    *vectorized.BatchSchema
	pool      *vectorized.BatchPool
	lease     query.BudgetLease
	rows      []mergeRowRef
	live      []*mergeBatch
	batchSize int
	maxRows   int
	pruneAt   int
	pos       int
	arriveSeq int
	// compactions counts the prunes that moved rows into batches of their own.
	compactions int
	orderKey    int
	tsIdx       int
	elemIdx     int
	desc        bool
	eof         bool
	closed      bool
}

// NewSortedMerge constructs a stream global-merge breaker over the given schema.
func NewSortedMerge(schema *vectorized.BatchSchema, desc bool, batchSize int) *SortedMerge {
	return &SortedMerge{
		schema:    schema,
		desc:      desc,
		batchSize: batchSize,
		orderKey:  schema.OrderKeyIndex(),
		tsIdx:     schema.TimestampIndex(),
		elemIdx:   schema.ElementIDIndex(),
	}
}

// maxPrunableCap is the largest merge cap worth pruning incrementally. A client
// "max limit" query passes maxRows ≈ MaxUint32; a prune buffer of twice that
// exceeds any real result set, so pruning could never fire and the merge falls
// back to the plain sort-then-cap path.
const maxPrunableCap = 1 << 20

// NewSortedMergeWithCap constructs a stream global-merge breaker that keeps only
// the first maxRows rows in sort order — the correct in-order top-N. A maxRows
// of 0 means unbounded (equivalent to NewSortedMerge).
//
// The cap is enforced INCREMENTALLY: Consume prunes the buffer back to the
// in-order top-N whenever it grows past 2*maxRows, so merge state stays O(maxRows)
// rows — peaking just under 2*maxRows plus the batch being consumed — and sort
// work is O(N log maxRows) rather than O(N log N).
//
// This yields the same QUERY result as capping after one full sort (the emitted
// rows are the deduped top-N rather than a duplicate-carrying prefix of it, which
// the downstream Distinct makes indistinguishable). A row dropped by a prune
// already sits behind maxRows distinct ElementIDs. Rows consumed later may sort
// to either side of it, but neither side can rescue it: rows sorting ahead only
// add to the distinct ElementIDs preceding it, and rows sorting behind cannot
// remove any. Its distinct rank therefore never improves, so a row a prune drops
// is one the full sort would have dropped too. Equal sort keys cannot reorder
// across a prune either, because ties break on the globally monotonic arrive
// sequence. The result still matches the row path's cap-after-in-order-merge
// semantics (blockHeap.merge / MergeStreamResults).
func NewSortedMergeWithCap(schema *vectorized.BatchSchema, desc bool, batchSize, maxRows int) *SortedMerge {
	s := NewSortedMerge(schema, desc, batchSize)
	if maxRows > 0 {
		s.maxRows = maxRows
		if maxRows <= maxPrunableCap {
			s.pruneAt = 2 * maxRows
		}
	}
	return s
}

// Init sizes the batch size and prepares the output pool.
func (s *SortedMerge) Init(context.Context) error {
	if s.batchSize <= 0 {
		s.batchSize = vectorized.DefaultBatchSize
	}
	s.pool = vectorized.NewBatchPool(s.schema, s.batchSize)
	return nil
}

// OutputSchema returns the shared input/output schema.
func (s *SortedMerge) OutputSchema() *vectorized.BatchSchema {
	return s.schema
}

// Consume buffers references to every active row in the batch, then prunes the
// buffer back to the in-order top-N once it outgrows the prune threshold or the
// query needs memory headroom. The batch is retained (not copied); callers must
// not recycle a consumed batch until this operator is closed.
func (s *SortedMerge) Consume(ctx context.Context, batch *vectorized.RecordBatch) error {
	if batch == nil || batch.ActiveLen() == 0 {
		return nil
	}
	if batch.Schema != s.schema {
		return fmt.Errorf("SortedMerge: foreign batch schema")
	}
	chargeBytes := vectorized.EstimatedRetainedBytes(batch)
	if chargeErr := query.Charge(ctx, chargeBytes); chargeErr != nil {
		return chargeErr
	}
	if lease, admitted := query.BudgetLeaseFromContext(ctx); admitted {
		s.lease = lease
	}
	src := &mergeBatch{charged: chargeBytes, size: batch.ActiveLen()}
	if chargeBytes > 0 {
		s.live = append(s.live, src)
	}
	if batch.Selection == nil {
		for row := 0; row < batch.Len; row++ {
			s.rows = append(s.rows, mergeRowRef{batch: batch, src: src, row: row, arrive: s.arriveSeq})
			s.arriveSeq++
		}
	} else {
		for _, sel := range batch.Selection {
			s.rows = append(s.rows, mergeRowRef{batch: batch, src: src, row: int(sel), arrive: s.arriveSeq})
			s.arriveSeq++
		}
	}
	// Every prune leaves at most maxRows rows (capByDistinctElementID compacts to
	// one row per retained ElementID), so the threshold needs no backoff. The
	// buffer is checked only after a whole batch has been appended, so it peaks
	// just under pruneAt (2*maxRows) plus one batch; each prune is therefore
	// O(maxRows + batchSize) work, normally amortized O(N log(maxRows + batchSize)).
	//
	// Prune sooner when the query has spent half its lease. Keeping nearly 2*N
	// large rows can prevent the scan from decoding its next block before the
	// normal row threshold is reached. Leave room for decoding and compaction,
	// but avoid sorting when there are no excess rows to discard.
	memoryPressure := s.lease != nil && s.lease.Used() >= s.lease.Limit()/2
	if s.pruneAt > 0 && (len(s.rows) >= s.pruneAt || (len(s.rows) > s.maxRows && memoryPressure)) {
		s.sortRows()
		s.capByDistinctElementID()
		s.refundDropped()
		return s.compactSparse(ctx)
	}
	return nil
}

// Finalize stably sorts the buffered rows by the schema order key, then applies
// the in-order top-N cap.
//
// The cap keeps the first maxRows rows counted by UNIQUE ElementID, in sort
// order. This matches the row path's oracle exactly: MergeStreamResults /
// blockHeap.merge dedup by ElementID DURING their in-order merge and stop once
// the DEDUPED count reaches the limit (mergedResult.Len() < topN). Capping on
// the raw pre-dedup row count would drop unique rows the oracle keeps whenever a
// duplicate ElementID falls inside the retained window (an ElementID can span
// parts). What survives is the FIRST row of each of the maxRows lowest-sorting
// distinct ElementIDs — an element's first row in sort order is the only one the
// downstream Distinct can ever emit, so later duplicates are dropped here rather
// than carried.
func (s *SortedMerge) Finalize(ctx context.Context) error {
	s.sortRows()
	if s.maxRows > 0 {
		s.capByDistinctElementID()
		s.refundDropped()
		return s.compactSparse(ctx)
	}
	return nil
}

// sparseBatchRatio is how thinly the merge may keep a batch before it is compacted: a batch of which it
// retains under 1/sparseBatchRatio of the rows is copied out, and so is any batch of at most
// batchSize/sparseBatchRatio rows, which are consolidated into full ones.
const sparseBatchRatio = 8

// compactSparse copies the rows the merge keeps out of the batches that hold mostly rows it dropped,
// into batches of their own, and releases the charge of the batches they leave.
//
// The merge references rows inside the batches it consumed and charges each whole batch, so a batch
// stays alive and charged for as long as one retained row points into it. A top-N over many series
// keeps its N rows in up to N different batches of thousands of rows each. Copying the survivors
// bounds what the merge holds by the rows it keeps, not by the batches they came from.
//
// Only the rows' home changes: the order of s.rows, each row's arrival sequence and every cell value
// are untouched, so the sort and the ElementID rule see exactly what they saw before. The copies are
// charged before anything is repointed, so a charge that fails leaves the merge as it was. Compacted
// batches are full of retained rows, so they are not copied again unless they are small enough to be
// consolidated, which bounds the work per prune by the rows kept.
func (s *SortedMerge) compactSparse(ctx context.Context) error {
	if len(s.live) == 0 {
		return nil
	}
	small := max(s.batchSize/sparseBatchRatio, 1)
	var (
		movers    int
		moving    int
		oldCharge uint64
		last      *mergeBatch
	)
	for _, mb := range s.live {
		mb.move = mb.retained > 0 && (mb.retained*sparseBatchRatio < mb.size || mb.size <= small)
		if mb.move {
			movers++
			moving += mb.retained
			oldCharge += mb.charged
			last = mb
		}
	}
	// Nothing to move, or one batch that is already nothing but retained rows.
	if movers == 0 || (movers == 1 && moving == last.size) {
		return nil
	}
	type staged struct {
		dst  *mergeBatch
		to   *vectorized.RecordBatch
		from int
		row  int
	}
	var (
		moves    = make([]staged, 0, moving)
		dsts     []*mergeBatch
		batches  []*vectorized.RecordBatch
		cur      *vectorized.RecordBatch
		curBatch *mergeBatch
	)
	seal := func() {
		if cur == nil {
			return
		}
		curBatch.size, curBatch.retained = cur.Len, cur.Len
		curBatch.charged = vectorized.EstimatedRetainedBytes(cur)
		dsts, batches = append(dsts, curBatch), append(batches, cur)
		cur, curBatch = nil, nil
	}
	remaining := moving
	for rowIdx := range s.rows {
		ref := s.rows[rowIdx]
		if !ref.src.move {
			continue
		}
		if cur == nil {
			cur, curBatch = vectorized.NewRecordBatch(s.schema, min(remaining, s.batchSize)), &mergeBatch{}
		}
		if appendErr := appendMergeRow(cur, ref); appendErr != nil {
			return appendErr
		}
		moves = append(moves, staged{from: rowIdx, to: cur, dst: curBatch, row: cur.Len - 1})
		remaining--
		if cur.Len >= s.batchSize {
			seal()
		}
	}
	seal()
	var newCharge uint64
	for _, mb := range dsts {
		newCharge += mb.charged
	}
	if newCharge >= oldCharge {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Compaction is optional: keep the existing batches if copying their
	// survivors would exceed the lease. A later prune can release more rows.
	if s.lease != nil {
		used, limit := s.lease.Used(), s.lease.Limit()
		if used >= limit || newCharge > limit-used {
			return nil
		}
	}
	if chargeErr := query.Charge(ctx, newCharge); chargeErr != nil {
		return chargeErr
	}
	for _, mv := range moves {
		ref := &s.rows[mv.from]
		ref.batch, ref.src, ref.row = mv.to, mv.dst, mv.row
	}
	kept := s.live[:0]
	for _, mb := range s.live {
		if !mb.move {
			kept = append(kept, mb)
			continue
		}
		if s.lease != nil {
			s.lease.Refund(mb.charged)
		}
	}
	clear(s.live[len(kept):])
	kept = append(kept, dsts...)
	s.live = kept
	s.compactions++
	return nil
}

// refundDropped returns the charge of every input batch that no retained row
// references any more, which a prune just made garbage. It charges and refunds
// the same per-batch figure, so the two always balance.
func (s *SortedMerge) refundDropped() {
	if len(s.live) == 0 {
		return
	}
	for _, mb := range s.live {
		mb.retained = 0
	}
	for i := range s.rows {
		s.rows[i].src.retained++
	}
	kept := s.live[:0]
	for _, mb := range s.live {
		if mb.retained > 0 {
			kept = append(kept, mb)
			continue
		}
		if s.lease != nil {
			s.lease.Refund(mb.charged)
		}
	}
	clear(s.live[len(kept):])
	s.live = kept
}

// sortRows stably orders the buffered rows by the schema order key, breaking
// ties on arrival order so downstream first-seen dedup stays deterministic.
func (s *SortedMerge) sortRows() {
	sort.SliceStable(s.rows, func(leftIdx, rightIdx int) bool {
		cmp := s.compare(s.rows[leftIdx], s.rows[rightIdx])
		if cmp == 0 {
			return s.rows[leftIdx].arrive < s.rows[rightIdx].arrive
		}
		if s.desc {
			return cmp > 0
		}
		return cmp < 0
	})
}

// capByDistinctElementID compacts the sorted rows down to the FIRST row of each
// of the first maxRows distinct ElementIDs, in sort order — the in-order top-N.
// When the schema carries no ElementID column it falls back to a raw row cap.
//
// Later duplicates of a retained ElementID are dropped here rather than carried
// to the downstream Distinct, which would drop them anyway (an ElementID's first
// row in sort order is the only one that can ever reach the client). Carrying
// them is not merely wasteful, it breaks the bound: the cap can only fire when a
// NEW distinct ID appears, so on a corpus whose cardinality sits just above
// maxRows the boundary row is dropped by one prune and not re-established for
// thousands of rows, during which every duplicate accumulates and pins its source
// batch. Compacting keeps the buffer at exactly min(maxRows, distinct IDs seen)
// after every prune, in every cardinality regime.
func (s *SortedMerge) capByDistinctElementID() {
	if s.elemIdx < 0 {
		if len(s.rows) > s.maxRows {
			s.truncate(s.maxRows)
		}
		return
	}
	// Size the hint by the actual row count, not maxRows: a client "max limit"
	// query passes maxRows ≈ MaxUint32, and make(map, maxRows) would try to
	// pre-allocate billions of buckets (multi-GB) and hang. The distinct-ID count
	// can never exceed len(s.rows).
	capHint := s.maxRows
	if capHint > len(s.rows) {
		capHint = len(s.rows)
	}
	seen := make(map[int64]struct{}, capHint)
	kept := 0
	for rowIdx := range s.rows {
		ref := s.rows[rowIdx]
		id := ref.batch.Columns[s.elemIdx].(*vectorized.TypedColumn[int64]).Data()[ref.row]
		if _, ok := seen[id]; ok {
			continue
		}
		if len(seen) == s.maxRows {
			break
		}
		seen[id] = struct{}{}
		s.rows[kept] = ref
		kept++
	}
	s.truncate(kept)
}

// truncate cuts the buffer to n rows and clears the dropped tail. Zeroing the
// tail matters: the backing array survives the reslice, so a stale batch pointer
// left there would keep every source batch the merge has ever consumed reachable
// and defeat the bound the prune is there to provide.
func (s *SortedMerge) truncate(n int) {
	clear(s.rows[n:])
	s.rows = s.rows[:n]
}

// compare returns -1/0/1 comparing the sort keys of two row refs. Index-order
// keys compare the OrderKey bytes column lexicographically; time-order keys
// compare the Timestamp int64 column directly.
func (s *SortedMerge) compare(a, b mergeRowRef) int {
	if s.orderKey >= 0 {
		ak := a.batch.Columns[s.orderKey].(*vectorized.TypedColumn[[]byte]).Data()[a.row]
		bk := b.batch.Columns[s.orderKey].(*vectorized.TypedColumn[[]byte]).Data()[b.row]
		return bytes.Compare(ak, bk)
	}
	at := a.batch.Columns[s.tsIdx].(*vectorized.TypedColumn[int64]).Data()[a.row]
	bt := b.batch.Columns[s.tsIdx].(*vectorized.TypedColumn[int64]).Data()[b.row]
	switch {
	case at < bt:
		return -1
	case at > bt:
		return 1
	default:
		return 0
	}
}

// NextBatch emits the next key-ordered output batch. Empty input returns EOF
// immediately.
func (s *SortedMerge) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	if s.eof || s.pos >= len(s.rows) {
		s.eof = true
		return nil, nil
	}
	batch := s.pool.Get()
	for batch.Len < s.batchSize && s.pos < len(s.rows) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			s.pool.Put(batch)
			return nil, ctxErr
		}
		ref := s.rows[s.pos]
		if appendErr := appendMergeRow(batch, ref); appendErr != nil {
			s.pool.Put(batch)
			return nil, appendErr
		}
		s.pos++
	}
	if batch.Len == 0 {
		s.pool.Put(batch)
		s.eof = true
		return nil, nil
	}
	return batch, nil
}

// Close is idempotent, releases buffered references and refunds the charge of
// every batch the merge still retains.
func (s *SortedMerge) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	if s.lease != nil {
		for _, mb := range s.live {
			s.lease.Refund(mb.charged)
		}
	}
	s.live = nil
	s.rows = nil
	return nil
}

// appendMergeRow gathers one full source row into the destination batch by
// appending each column cell through AppendColumnRange (one-row range).
func appendMergeRow(dst *vectorized.RecordBatch, ref mergeRowRef) error {
	for col := range dst.Columns {
		if appendErr := vectorized.AppendColumnRange(dst.Columns[col], ref.batch.Columns[col], ref.row, 1); appendErr != nil {
			return appendErr
		}
	}
	dst.Len++
	return nil
}
