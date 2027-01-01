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

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// candidateBytes is what a buffered candidate needs: its entry, and the room a growing buffer has spare. Its ID is the copy
// that seenTraces owns and is charged for. That copy stays until the candidate is consumed and settled.
const candidateBytes = 64

var errTraceCandidatesClosed = errors.New("query trace index: the candidates are closed")

// selectedTrace is the index row that selected a trace.
type selectedTrace struct {
	id     string
	key    int64
	partID uint64
}

// traceCandidates pulls the traces of an ordered query from the secondary index, each once, in the order of their first
// index row. It reads no core data and reads the index only as far as its caller asks. The candidates it has read and the
// caller has not consumed are buffered and charged to the query, apart from what it needs to return each trace once.
//
// A failure is final: the candidates release what they hold and report it from then on. It is not safe for concurrent use.
type traceCandidates struct {
	cursor *sidx.QueryCursor
	seen   *seenTraces
	err    error
	// pending are the candidates that were read and not consumed yet, in the order of the index.
	pending []selectedTrace
	// charged is what the query holds for pending.
	charged uint64
	// exhausted is set once the index is not read any further.
	exhausted bool
}

// newTraceCandidates starts to pull candidates from the snapshots of the index. It takes over the references to them, which
// close releases. byTimestamp tells whether the key of the index is the timestamp of the spans (see seenTraces).
func newTraceCandidates(ctx context.Context, req sidx.QueryRequest, indexes []*sidx.Snapshot, byTimestamp bool,
	pm protector.Memory, l *logger.Logger,
) *traceCandidates {
	return &traceCandidates{
		cursor: sidx.NewQueryCursor(ctx, req, indexes, pm, l),
		seen:   newSeenTraces(sidxRequestDesc(req), byTimestamp),
	}
}

// peek returns the first n candidates that are not consumed, reading the index until it has them. It returns fewer only when
// the index has no more. The result is valid until the next call of consume or close.
func (c *traceCandidates) peek(ctx context.Context, n int) ([]selectedTrace, error) {
	if c.err != nil {
		return nil, c.err
	}
	if err := ctx.Err(); err != nil {
		return nil, c.fail(ctx, fmt.Errorf("query trace index: %w", err))
	}
	for len(c.pending) < n && !c.exhausted {
		if err := c.read(ctx); err != nil {
			return nil, c.fail(ctx, err)
		}
	}
	return c.pending[:min(n, len(c.pending))], nil
}

// read takes the next row of the index, and buffers its trace if the trace is new.
func (c *traceCandidates) read(ctx context.Context) error {
	// The cursor checks the context only when it reads a block.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("query trace index: %w", err)
	}
	row, ok, err := c.cursor.Next(ctx)
	if err != nil {
		return fmt.Errorf("query trace index: %w", err)
	}
	if !ok {
		c.finish() //nolint:contextcheck // reference counting cleanup does not require context.
		return nil
	}
	if len(row.Data) < 2 || idFormat(row.Data[0]) != idFormatV1 {
		return fmt.Errorf("query trace index: invalid trace ID %x", row.Data)
	}
	c.seen.advance(ctx, row.Key)
	// The row's buffer is reused, so only the copy that seen owns may be kept.
	borrowed := convert.BytesToString(row.Data[1:])
	added, err := c.seen.add(ctx, borrowed)
	if err != nil || !added {
		return err
	}
	if err = query.Charge(ctx, candidateBytes); err != nil {
		return err
	}
	c.charged += candidateBytes
	c.pending = append(c.pending, selectedTrace{id: c.seen.id(borrowed), key: row.Key, partID: row.PartID})
	return nil
}

// consume drops the first n buffered candidates and gives their charge back.
func (c *traceCandidates) consume(ctx context.Context, n int) {
	freed := candidateBytes * uint64(n)
	// What is left moves to an array of its own size. The old one holds more slots than the charge that stays pays for, and
	// the IDs that seen may forget.
	if n == len(c.pending) {
		c.pending = nil
	} else {
		c.pending = slices.Clone(c.pending[n:])
	}
	c.charged -= freed
	query.Refund(ctx, freed)
}

// settle learns from the blocks of consumed candidates when their last index row passes (see seenTraces).
func (c *traceCandidates) settle(cursors []*blockCursor) {
	c.seen.settle(cursors)
}

// finish stops reading the index and releases it. The buffered candidates stay.
func (c *traceCandidates) finish() {
	c.exhausted = true
	c.cursor.Close() //nolint:contextcheck // reference counting cleanup does not require context.
}

// drained reports that every candidate has been consumed.
func (c *traceCandidates) drained() bool {
	return c.err == nil && c.exhausted && len(c.pending) == 0
}

func (c *traceCandidates) fail(ctx context.Context, err error) error {
	c.err = err
	c.free(ctx)
	return err
}

// close releases everything the candidates hold. It can be called more than once.
func (c *traceCandidates) close(ctx context.Context) {
	if c.err == nil {
		c.err = errTraceCandidatesClosed
	}
	c.free(ctx)
}

func (c *traceCandidates) free(ctx context.Context) {
	c.finish() //nolint:contextcheck // reference counting cleanup does not require context.
	c.seen.release(ctx)
	query.Refund(ctx, c.charged)
	c.charged, c.pending = 0, nil
}
