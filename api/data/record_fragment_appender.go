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

package data

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// ErrRecordClosed reports an operation on a RecordAppender that already finished or was aborted.
var ErrRecordClosed = errors.New("record appender is closed")

// RecordAppender coalesces the encoded pieces of one record into bounded fragments, so many small fields share a
// message. Appended bytes are held until the buffer is full and more bytes arrive, or until Flush or Finish.
// A caller must therefore Flush before it waits on anything that may block, such as reading a large field from
// storage; AppendFrom does this by itself. Nothing flushes on a timer.
//
// emit has the contract described on WriteRecord. The buffers stay reserved through the query budget until Finish,
// Abort or the first error, any of which also frees the active record slot. The first error is sticky.
// A record that is aborted or fails after a fragment was emitted stays unfinished on the receiver, which rejects the
// stream. A RecordAppender is not safe for concurrent use.
type RecordAppender struct {
	err      error
	w        *FragmentWriter
	lease    query.BudgetLease
	emit     func(context.Context, RecordFragment) error
	buf      []byte
	reserved uint64
	offset   uint64
	id       uint64
	n        int
	limit    int
	kind     RecordKind
}

// BeginRecord reserves the buffers of one record and returns its appender. The caller must end it with Finish or
// Abort; deferring Abort right after BeginRecord covers every path.
func (w *FragmentWriter) BeginRecord(ctx context.Context, kind RecordKind, emit func(context.Context, RecordFragment) error) (*RecordAppender, error) {
	if !kind.Valid() {
		return nil, ErrFragmentUnknownKind
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n := w.active.Add(1); w.maxActive > 0 && n > int64(w.maxActive) {
		w.active.Add(-1)
		return nil, fmt.Errorf("%w: %d", ErrActiveRecordLimit, w.maxActive)
	}
	a := &RecordAppender{w: w, emit: emit, kind: kind}
	reserved := uint64(w.bufferBytes) + uint64(w.ceiling)
	if err := query.Charge(ctx, reserved); err != nil {
		w.active.Add(-1)
		return nil, fmt.Errorf("reserve fragment buffers: %w", err)
	}
	if lease, ok := query.BudgetLeaseFromContext(ctx); ok {
		a.lease, a.reserved = lease, reserved
	}
	a.buf = make([]byte, w.bufferBytes)
	if err := a.resetLimit(); err != nil {
		return nil, a.fail(err)
	}
	return a, nil
}

// Append copies p into the record, emitting each full fragment before buffering more. p may be reused on return.
func (a *RecordAppender) Append(ctx context.Context, p []byte) error {
	if err := a.check(ctx); err != nil {
		return err
	}
	for len(p) > 0 {
		if a.n == a.limit {
			if err := a.send(ctx, false); err != nil {
				return err
			}
		}
		copied := copy(a.buf[a.n:a.limit], p)
		a.n += copied
		p = p[copied:]
	}
	return nil
}

// Flush emits the buffered bytes as a nonfinal fragment. It emits nothing when the buffer is empty.
func (a *RecordAppender) Flush(ctx context.Context) error {
	if err := a.check(ctx); err != nil {
		return err
	}
	if a.n == 0 {
		return nil
	}
	return a.send(ctx, false)
}

// AppendFrom appends src up to io.EOF and leaves the record open. It flushes before every Read, because any Read may
// block: bytes appended earlier are delivered first and each read is delivered before the next one. Only the bytes of
// a read that also returns io.EOF stay buffered. Use Append for fields already in memory, which coalesces them.
// A blocking src must observe ctx itself.
func (a *RecordAppender) AppendFrom(ctx context.Context, src io.Reader) error {
	for empty := 0; ; {
		if err := a.Flush(ctx); err != nil {
			return err
		}
		n, last, err := a.read(ctx, src)
		if err != nil {
			return err
		}
		if last {
			return nil
		}
		if n > 0 {
			empty = 0
			continue
		}
		empty++
		if empty >= maxEmptyReads {
			return a.fail(io.ErrNoProgress)
		}
	}
}

// Finish emits the final fragment with any buffered bytes, possibly none, and releases the appender.
func (a *RecordAppender) Finish(ctx context.Context) error {
	if err := a.check(ctx); err != nil {
		return err
	}
	if err := a.send(ctx, true); err != nil {
		return err
	}
	a.close(ErrRecordClosed)
	return nil
}

// Abort drops the buffered bytes and releases the appender without ending the record. It is idempotent and does
// nothing after Finish.
func (a *RecordAppender) Abort() {
	a.close(ErrRecordClosed)
}

// check reports whether the appender can still be used, releasing it when ctx is done.
func (a *RecordAppender) check(ctx context.Context) error {
	if a.err != nil {
		return a.err
	}
	if err := ctx.Err(); err != nil {
		return a.fail(err)
	}
	return nil
}

// read performs one Read into the free part of the buffer and reports whether src is exhausted. The buffer must have
// free space, which holds after a Flush.
func (a *RecordAppender) read(ctx context.Context, src io.Reader) (int, bool, error) {
	if err := a.check(ctx); err != nil {
		return 0, false, err
	}
	free := a.buf[a.n:a.limit]
	n, readErr := src.Read(free)
	if n < 0 || n > len(free) {
		return 0, false, a.fail(fmt.Errorf("source returned invalid read count %d", n))
	}
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return 0, false, a.fail(fmt.Errorf("read record bytes: %w", readErr))
	}
	a.n += n
	return n, errors.Is(readErr, io.EOF), nil
}

// send emits the buffered bytes as one fragment.
func (a *RecordAppender) send(ctx context.Context, last bool) error {
	if uint64(a.n) > math.MaxUint64-a.offset {
		return a.fail(ErrFragmentOverflow)
	}
	end := a.offset + uint64(a.n)
	fragment := RecordFragment{Kind: a.kind, ByteOffset: a.offset, Data: a.buf[:a.n], IsLast: last}
	if last {
		fragment.TotalBytes = end
	}
	if err := a.w.emit(ctx, &a.id, fragment, a.emit); err != nil {
		return a.fail(err)
	}
	a.offset, a.n = end, 0
	if !last {
		if err := a.resetLimit(); err != nil {
			return a.fail(err)
		}
	}
	return nil
}

// resetLimit sizes the next fragment, whose capacity shrinks as the offset encoding grows.
func (a *RecordAppender) resetLimit() error {
	a.limit = min(a.w.bufferBytes, a.w.maxData(math.MaxUint64, a.offset))
	if a.limit <= 0 {
		return fmt.Errorf("%w: no data fits at offset %d", ErrFragmentCeilingTooSmall, a.offset)
	}
	return nil
}

func (a *RecordAppender) fail(err error) error {
	a.close(err)
	return err
}

// close records why the appender stopped and releases its slot, buffer and reservation exactly once.
func (a *RecordAppender) close(reason error) {
	if a.err != nil {
		return
	}
	a.err = reason
	a.buf, a.n = nil, 0
	if a.lease != nil {
		a.lease.Refund(a.reserved)
	}
	a.w.active.Add(-1)
}
