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
	"sync/atomic"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// maxEmptyReads bounds consecutive zero-byte, error-free source reads.
const maxEmptyReads = 100

// FragmentWriterConfig configures a FragmentWriter.
type FragmentWriterConfig struct {
	// Sizer sizes the complete outgoing message for an envelope. Nil means the envelope is the whole message.
	Sizer MessageSizer
	// MaxMessageBytes is the hard ceiling on a complete encoded outgoing message, before compression and
	// excluding the gRPC prefix.
	MaxMessageBytes int
	// MaxBufferBytes optionally caps the data bytes of one fragment below what the ceiling allows.
	MaxBufferBytes int
	// MaxActiveRecords optionally bounds concurrent WriteRecord calls; zero means no bound.
	MaxActiveRecords int
}

// FragmentWriter frames incrementally readable encoded records into bounded fragments for one outgoing stream.
// It is safe for concurrent use; emit calls are serialized, record IDs are assigned monotonically in emit order.
type FragmentWriter struct {
	sizer       MessageSizer
	emitGate    chan struct{}
	nextID      uint64
	active      atomic.Int64
	ceiling     int
	bufferBytes int
	maxActive   int
}

// NewFragmentWriter validates the configuration and returns a writer. It fails with ErrFragmentCeilingTooSmall
// when the ceiling cannot carry a nonempty data fragment under the largest possible envelope.
func NewFragmentWriter(cfg FragmentWriterConfig) (*FragmentWriter, error) {
	if cfg.MaxMessageBytes <= 0 {
		return nil, fmt.Errorf("message ceiling must be positive, got %d", cfg.MaxMessageBytes)
	}
	if cfg.MaxBufferBytes < 0 || cfg.MaxActiveRecords < 0 {
		return nil, errors.New("buffer and active record limits must not be negative")
	}
	sizer := cfg.Sizer
	if sizer == nil {
		sizer = func(n int) int { return n }
	}
	w := &FragmentWriter{
		ceiling:   cfg.MaxMessageBytes,
		sizer:     sizer,
		emitGate:  make(chan struct{}, 1),
		maxActive: cfg.MaxActiveRecords,
	}
	worst := RecordFragment{
		RecordID: math.MaxUint64, Kind: RecordKindMeasureDataPoint, ByteOffset: math.MaxUint64 - 1,
		Data: []byte{0}, IsLast: true, TotalBytes: math.MaxUint64,
	}
	if w.messageSize(worst) > w.ceiling {
		return nil, fmt.Errorf("%w: ceiling %d", ErrFragmentCeilingTooSmall, w.ceiling)
	}
	w.bufferBytes = w.maxData(1, 0)
	if cfg.MaxBufferBytes > 0 {
		w.bufferBytes = min(w.bufferBytes, cfg.MaxBufferBytes)
	}
	if w.bufferBytes <= 0 {
		return nil, fmt.Errorf("%w: ceiling %d", ErrFragmentCeilingTooSmall, w.ceiling)
	}
	return w, nil
}

// MessageSize returns the complete outgoing message size for the fragment.
func (w *FragmentWriter) MessageSize(f RecordFragment) int {
	return w.messageSize(f)
}

func (w *FragmentWriter) messageSize(f RecordFragment) int {
	return w.sizer(f.EncodedSize())
}

// maxData returns the largest data length whose message, as the last fragment, fits the ceiling. Sizing every
// fragment as a final one keeps the result valid whether or not the source ends here.
func (w *FragmentWriter) maxData(id, offset uint64) int {
	fits := func(n int) bool {
		f := RecordFragment{RecordID: id, Kind: RecordKindMeasureDataPoint, ByteOffset: offset, Data: make([]byte, 0), IsLast: true, TotalBytes: offset + uint64(n)}
		return w.sizer(f.EncodedSize()+sizeDataField(n)) <= w.ceiling
	}
	if !fits(1) {
		return 0
	}
	low, high := 1, w.ceiling
	for low < high {
		mid := low + (high-low+1)/2
		if fits(mid) {
			low = mid
		} else {
			high = mid - 1
		}
	}
	return low
}

func sizeDataField(n int) int {
	if n == 0 {
		return 0
	}
	size := 1 + n
	for l := n; ; l >>= 7 {
		size++
		if l < 0x80 {
			break
		}
	}
	return size
}

// WriteRecord reads the record bytes incrementally from src and passes each bounded fragment to emit. A fragment is
// emitted as soon as a read returns bytes, so a consumer sees a prefix before the remaining source bytes exist; the
// final, possibly empty, fragment is emitted when src reports io.EOF. emit must encode or copy the fragment before
// returning because Data aliases a reused buffer, and must send the message before returning to apply backpressure.
// The writer reserves its data buffer and the output copy through the query budget before allocating and releases
// them on every return path. A source that blocks must observe ctx itself; the writer checks ctx between operations.
func (w *FragmentWriter) WriteRecord(ctx context.Context, kind RecordKind, src io.Reader, emit func(context.Context, RecordFragment) error) error {
	if !kind.Valid() {
		return ErrFragmentUnknownKind
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if n := w.active.Add(1); w.maxActive > 0 && n > int64(w.maxActive) {
		w.active.Add(-1)
		return fmt.Errorf("%w: %d", ErrActiveRecordLimit, w.maxActive)
	}
	defer w.active.Add(-1)

	reserved := uint64(w.bufferBytes) + uint64(w.ceiling)
	if err := query.Charge(ctx, reserved); err != nil {
		return fmt.Errorf("reserve fragment buffers: %w", err)
	}
	defer query.Refund(ctx, reserved)

	buf := make([]byte, w.bufferBytes)
	var (
		offset uint64
		id     uint64
		empty  int
	)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		limit := min(w.bufferBytes, w.maxData(math.MaxUint64, offset))
		if limit <= 0 {
			return fmt.Errorf("%w: no data fits at offset %d", ErrFragmentCeilingTooSmall, offset)
		}
		n, readErr := src.Read(buf[:limit])
		if n < 0 || n > limit {
			return fmt.Errorf("source returned invalid read count %d", n)
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return fmt.Errorf("read record bytes: %w", readErr)
		}
		last := errors.Is(readErr, io.EOF)
		if n == 0 && !last {
			empty++
			if empty >= maxEmptyReads {
				return io.ErrNoProgress
			}
			continue
		}
		empty = 0
		if uint64(n) > math.MaxUint64-offset {
			return ErrFragmentOverflow
		}
		fragment := RecordFragment{Kind: kind, ByteOffset: offset, Data: buf[:n], IsLast: last}
		if last {
			fragment.TotalBytes = offset + uint64(n)
		}
		if err := w.emit(ctx, &id, fragment, emit); err != nil {
			return err
		}
		if last {
			return nil
		}
		offset += uint64(n)
	}
}

// emit serializes sends, assigning the record ID on the record's first fragment so IDs start monotonically.
func (w *FragmentWriter) emit(ctx context.Context, id *uint64, f RecordFragment, emit func(context.Context, RecordFragment) error) error {
	select {
	case w.emitGate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-w.emitGate }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if *id == 0 {
		w.nextID++
		*id = w.nextID
	}
	f.RecordID = *id
	if size := w.messageSize(f); size > w.ceiling {
		return fmt.Errorf("%w: message of %d bytes exceeds ceiling %d", ErrFragmentCeilingTooSmall, size, w.ceiling)
	}
	return emit(ctx, f)
}
