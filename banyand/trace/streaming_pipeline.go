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
	"fmt"

	pkgerrors "github.com/pkg/errors"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

type traceBatch struct {
	err           error
	keys          map[string]int64
	traceIDs      map[uint64][]string
	traceIDsOrder []string // ordered list of trace IDs as they were added
	seq           int
}

type scanBatch struct {
	// source has the batches that follow this one, if any. Whoever takes it releases it.
	source *orderedTraceSource
	// charge is what the query holds for the cursors until the next batch. It is nil when they are not charged.
	charge    *query.HeldCharge
	err       error
	cursorCh  <-chan scanCursorResult
	cursors   []*blockCursor
	snapshots []*snapshot
	traceBatch
}

type scanCursorResult struct {
	cursor *blockCursor
	err    error
}

// scanPartsInlineSync returns a cursor for each block of the traces of groupedIDs, which has the trace IDs for each of parts,
// and the number of primary blocks it read to find them.
func (t *trace) scanPartsInlineSync(ctx context.Context, parts []*part, groupedIDs [][]string, qo queryOptions) ([]*blockCursor, int, error) {
	if len(parts) == 0 {
		return nil, 0, nil
	}

	recordBlock, finishSpan := startAggregatedBlockScanSpan(ctx, groupedIDs, parts)

	var (
		spanErr        error
		spanBlockBytes uint64
		cursorCount    int
	)

	bma := generateBlockMetadataArray()
	defer releaseBlockMetadataArray(bma)

	tstIter := generateTstIter()
	defer releaseTstIter(tstIter)

	if finishSpan != nil {
		defer func() {
			finishSpan(cursorCount, spanBlockBytes, spanErr)
		}()
	}

	tstIter.init(bma, parts, groupedIDs)
	tstIter.clock = query.ScanClockFrom(ctx)
	if initErr := tstIter.Error(); initErr != nil {
		spanErr = fmt.Errorf("cannot init tstIter: %w", initErr)
		return nil, 0, spanErr
	}

	quota := t.pm.AvailableBytes()
	hit := 0
	cursors := make([]*blockCursor, 0)

	for tstIter.nextBlock() {
		if hit%checkDoneEvery == 0 {
			select {
			case <-ctx.Done():
				spanErr = pkgerrors.WithMessagef(ctx.Err(), "interrupt: scanned %d blocks, remained %d/%d parts to scan",
					cursorCount, len(tstIter.piPool)-tstIter.idx, len(tstIter.piPool))
				for _, cursor := range cursors {
					releaseBlockCursor(cursor)
				}
				return nil, 0, spanErr
			default:
			}
		}
		hit++

		// Create block cursor and get size before checking quota
		bc := generateBlockCursor()
		p := tstIter.piPool[tstIter.idx]
		bc.init(p.p, p.curBlock, qo)
		blockSize := bc.bm.uncompressedSpanSizeBytes

		// Check if adding this block would exceed quota. An incremental scan decodes the blocks little by little, so only a
		// block that does not fit alone is too much, and it fails the scan instead of cutting the result short.
		held := spanBlockBytes
		if qo.incremental {
			held = 0
		}
		if quota >= 0 && held+blockSize > uint64(quota) {
			releaseBlockCursor(bc)
			if cursorCount > 0 && !qo.incremental {
				// Have results, return them successfully by just closing channel
				return cursors, tstIter.primaryBlocks(), nil
			}
			for _, cursor := range cursors {
				releaseBlockCursor(cursor)
			}
			// No results, send error
			spanErr = fmt.Errorf("block scan quota exceeded: block size %d bytes, quota is %d bytes", blockSize, quota)
			return nil, 0, spanErr
		}

		// Quota OK, send cursor
		if recordBlock != nil {
			recordBlock(bc, blockSize)
		}
		spanBlockBytes += blockSize
		cursorCount++
		cursors = append(cursors, bc)
	}

	if iterErr := tstIter.Error(); iterErr != nil {
		spanErr = fmt.Errorf("cannot iterate tstIter: %w", iterErr)
		for _, cursor := range cursors {
			releaseBlockCursor(cursor)
		}
		return nil, 0, spanErr
	}
	return cursors, tstIter.primaryBlocks(), nil
}
