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

//go:build recordfragment

package data

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

// expectedByte is the independently specified deterministic payload byte at pos for a stream seed.
func expectedByte(seed byte, pos uint64) byte {
	return byte(pos*31+7) + seed*13
}

// patternSource generates size bytes incrementally and can hold the suffix behind a barrier.
type patternSource struct {
	release <-chan struct{}
	ctx     context.Context
	pos     uint64
	size    uint64
	blockAt uint64
	seed    byte
	blocked bool
}

func (s *patternSource) Read(p []byte) (int, error) {
	if s.pos >= s.size {
		return 0, io.EOF
	}
	if s.release != nil && !s.blocked && s.pos >= s.blockAt {
		select {
		case <-s.release:
			s.blocked = true
		case <-s.ctx.Done():
			return 0, s.ctx.Err()
		}
	}
	n := uint64(len(p))
	if remain := s.size - s.pos; n > remain {
		n = remain
	}
	if s.release != nil && !s.blocked && s.pos < s.blockAt && s.pos+n > s.blockAt {
		n = s.blockAt - s.pos
	}
	for i := uint64(0); i < n; i++ {
		p[i] = expectedByte(s.seed, s.pos+i)
	}
	s.pos += n
	return int(n), nil
}

// countingLease is an observable query budget lease.
type countingLease struct {
	mu    sync.Mutex
	used  uint64
	peak  uint64
	limit uint64
}

func (l *countingLease) Charge(n uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.limit > 0 && l.used+n > l.limit {
		return errors.New("budget exhausted")
	}
	l.used += n
	l.peak = max(l.peak, l.used)
	return nil
}

func (l *countingLease) Refund(n uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= min(n, l.used)
}

func (l *countingLease) Limit() uint64 { return l.limit }

func (l *countingLease) Used() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *countingLease) Owner() any { return l }

func (l *countingLease) Peak() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peak
}

func leaseContext(t *testing.T, limit uint64) (context.Context, *countingLease) {
	t.Helper()
	lease := &countingLease{limit: limit}
	return query.WithBudgetLease(t.Context(), lease), lease
}

// checksumSink is a bounded sink: it verifies each byte against the independent formula and keeps only counts.
type checksumSink struct {
	t       *testing.T
	records map[uint64]*sinkRecord
	ended   map[uint64]uint64
}

type sinkRecord struct {
	next uint64
	kind RecordKind
}

func newChecksumSink(t *testing.T) *checksumSink {
	return &checksumSink{t: t, records: map[uint64]*sinkRecord{}, ended: map[uint64]uint64{}}
}

func (s *checksumSink) WriteSegment(_ context.Context, id uint64, kind RecordKind, offset uint64, p []byte) error {
	rec := s.records[id]
	if rec == nil {
		rec = &sinkRecord{kind: kind}
		s.records[id] = rec
	}
	if offset != rec.next {
		s.t.Errorf("record %d segment at %d, want %d", id, offset, rec.next)
		return errors.New("non-contiguous segment")
	}
	for i, b := range p {
		if want := expectedByte(byte(kind), offset+uint64(i)); b != want {
			s.t.Errorf("record %d byte %d = %d, want %d", id, offset+uint64(i), b, want)
			return errors.New("unexpected byte")
		}
	}
	rec.next += uint64(len(p))
	return nil
}

func (s *checksumSink) EndRecord(_ context.Context, id uint64, _ RecordKind, total uint64) error {
	rec := s.records[id]
	if rec == nil {
		rec = &sinkRecord{}
	}
	if total != rec.next {
		s.t.Errorf("record %d total %d, want %d", id, total, rec.next)
	}
	s.ended[id] = total
	delete(s.records, id)
	return nil
}

func TestRecordFragmentEnvelopeFixtures(t *testing.T) {
	// Hand-written wire bytes: field 1 id, 2 kind, 3 offset, 4 data, 5 is_last, 6 total_bytes.
	first := []byte{0x08, 0x01, 0x10, 0x02, 0x22, 0x02, 'a', 'b'}
	last := []byte{0x08, 0x01, 0x10, 0x02, 0x18, 0x02, 0x22, 0x01, 'c', 0x28, 0x01, 0x30, 0x03}
	emptyLast := []byte{0x08, 0x07, 0x10, 0x04, 0x28, 0x01, 0x30, 0x00}
	cases := []struct {
		name  string
		bytes []byte
		frag  RecordFragment
	}{
		{"first", first, RecordFragment{RecordID: 1, Kind: RecordKindTraceSpan, Data: []byte("ab")}},
		{"last", last, RecordFragment{RecordID: 1, Kind: RecordKindTraceSpan, ByteOffset: 2, Data: []byte("c"), IsLast: true, TotalBytes: 3}},
		{"empty last", emptyLast, RecordFragment{RecordID: 7, Kind: RecordKindMeasureDataPoint, IsLast: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := tc.frag.AppendEncoded(nil)
			require.NoError(t, err)
			require.Equal(t, tc.bytes, encoded)
			require.Equal(t, len(tc.bytes), tc.frag.EncodedSize())
			decoded, err := UnmarshalRecordFragment(tc.bytes)
			require.NoError(t, err)
			require.Equal(t, tc.frag.RecordID, decoded.RecordID)
			require.Equal(t, tc.frag.Kind, decoded.Kind)
			require.Equal(t, tc.frag.ByteOffset, decoded.ByteOffset)
			require.Equal(t, tc.frag.IsLast, decoded.IsLast)
			require.Equal(t, tc.frag.TotalBytes, decoded.TotalBytes)
			require.Equal(t, string(tc.frag.Data), string(decoded.Data))
		})
	}

	malformed := map[string][]byte{
		"zero id":            {0x08, 0x00, 0x10, 0x02, 0x22, 0x01, 'a'},
		"missing id":         {0x10, 0x02, 0x22, 0x01, 'a'},
		"unknown kind":       {0x08, 0x01, 0x10, 0x09, 0x22, 0x01, 'a'},
		"unspecified kind":   {0x08, 0x01, 0x22, 0x01, 'a'},
		"duplicate field":    {0x08, 0x01, 0x08, 0x02, 0x10, 0x02, 0x22, 0x01, 'a'},
		"unknown field":      {0x08, 0x01, 0x10, 0x02, 0x38, 0x01, 0x22, 0x01, 'a'},
		"total on nonfinal":  {0x08, 0x01, 0x10, 0x02, 0x22, 0x01, 'a', 0x30, 0x01},
		"final without size": {0x08, 0x01, 0x10, 0x02, 0x22, 0x01, 'a', 0x28, 0x01},
		"truncated data":     {0x08, 0x01, 0x10, 0x02, 0x22, 0x05, 'a'},
		"wrong wire type":    {0x08, 0x01, 0x12, 0x01, 0x02, 0x22, 0x01, 'a'},
		"nonfinal empty":     {0x08, 0x01, 0x10, 0x02},
		"bad last value":     {0x08, 0x01, 0x10, 0x02, 0x28, 0x02, 0x30, 0x00},
	}
	for name, raw := range malformed {
		t.Run("malformed "+name, func(t *testing.T) {
			_, err := UnmarshalRecordFragment(raw)
			require.Error(t, err)
			require.ErrorIs(t, err, ErrInvalidFragment)
		})
	}
}

func TestRecordFragmentValidator(t *testing.T) {
	frag := func(id uint64, kind RecordKind, offset uint64, data string, last bool) RecordFragment {
		f := RecordFragment{RecordID: id, Kind: kind, ByteOffset: offset, Data: []byte(data), IsLast: last}
		if last {
			f.TotalBytes = offset + uint64(len(data))
		}
		return f
	}
	const span, elem = RecordKindTraceSpan, RecordKindStreamElement
	cases := []struct {
		wantErr error
		name    string
		frags   []RecordFragment
	}{
		{name: "valid single", frags: []RecordFragment{frag(1, span, 0, "ab", false), frag(1, span, 2, "c", true)}},
		{name: "valid empty record", frags: []RecordFragment{frag(1, span, 0, "", true)}},
		{name: "gap", frags: []RecordFragment{frag(1, span, 0, "ab", false), frag(1, span, 3, "c", true)}, wantErr: ErrFragmentGap},
		{name: "overlap", frags: []RecordFragment{frag(1, span, 0, "ab", false), frag(1, span, 1, "bc", true)}, wantErr: ErrFragmentOverlap},
		{name: "start not at zero", frags: []RecordFragment{frag(1, span, 4, "ab", false)}, wantErr: ErrFragmentGap},
		{name: "changed kind", frags: []RecordFragment{frag(1, span, 0, "ab", false), frag(1, elem, 2, "c", true)}, wantErr: ErrFragmentKindChanged},
		{name: "unknown kind", frags: []RecordFragment{frag(1, RecordKind(42), 0, "ab", false)}, wantErr: ErrFragmentUnknownKind},
		{name: "zero id", frags: []RecordFragment{frag(0, span, 0, "ab", false)}, wantErr: ErrInvalidFragment},
		{name: "nonfinal empty", frags: []RecordFragment{frag(1, span, 0, "", false)}, wantErr: ErrInvalidFragment},
		{name: "total mismatch", frags: []RecordFragment{
			frag(1, span, 0, "ab", false), {RecordID: 1, Kind: span, ByteOffset: 2, Data: []byte("c"), IsLast: true, TotalBytes: 4},
		}, wantErr: ErrFragmentTotalMismatch},
		{name: "duplicate final", frags: []RecordFragment{frag(1, span, 0, "ab", true), frag(1, span, 2, "c", true)}, wantErr: ErrRecordIDReused},
		{name: "bytes after completion", frags: []RecordFragment{frag(1, span, 0, "ab", true), frag(1, span, 2, "c", false)}, wantErr: ErrRecordIDReused},
		{name: "id reuse after complete", frags: []RecordFragment{frag(1, span, 0, "a", true), frag(1, span, 0, "a", false)}, wantErr: ErrRecordIDReused},
		{name: "id going backwards", frags: []RecordFragment{frag(5, span, 0, "a", true), frag(3, span, 0, "a", false)}, wantErr: ErrRecordIDReused},
		{name: "offset overflow on start", frags: []RecordFragment{frag(1, span, math.MaxUint64, "a", false)}, wantErr: ErrFragmentOverflow},
		{name: "offset near overflow mid record", frags: []RecordFragment{
			frag(1, span, 0, "a", false), frag(1, span, math.MaxUint64-1, "abcd", false),
		}, wantErr: ErrFragmentOverflow},
		{name: "oversized data", frags: []RecordFragment{frag(1, span, 0, "0123456789abcdef", false)}, wantErr: ErrInvalidFragment},
		{name: "unfinished at EOF", frags: []RecordFragment{frag(1, span, 0, "ab", false)}, wantErr: ErrUnfinishedRecord},
		{name: "interleaved within limit", frags: []RecordFragment{
			frag(1, span, 0, "ab", false), frag(2, elem, 0, "xy", false), frag(1, span, 2, "c", true), frag(2, elem, 2, "z", true),
		}},
		{name: "interleaved out of order completion", frags: []RecordFragment{
			frag(1, span, 0, "ab", false), frag(2, elem, 0, "xy", true), frag(1, span, 2, "c", true),
		}},
		{name: "active limit rejection", frags: []RecordFragment{
			frag(1, span, 0, "ab", false), frag(2, elem, 0, "xy", false), frag(3, span, 0, "q", false),
		}, wantErr: ErrActiveRecordLimit},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, lease := leaseContext(t, 0)
			v, err := NewFragmentValidator(ctx, FragmentValidatorConfig{MaxActiveRecords: 2, MaxDataBytes: 8})
			require.NoError(t, err)
			var gotErr error
			for _, f := range tc.frags {
				if _, gotErr = v.Accept(ctx, f); gotErr != nil {
					break
				}
			}
			if gotErr == nil {
				gotErr = v.Finish()
			}
			if tc.wantErr == nil {
				require.NoError(t, gotErr)
			} else {
				require.ErrorIs(t, gotErr, tc.wantErr)
				// A rejected stream is poisoned and has released its state.
				_, again := v.Accept(ctx, frag(99, span, 0, "a", true))
				require.Error(t, again)
				require.Zero(t, lease.Used())
			}
			v.Close()
			require.Zero(t, lease.Used())
			require.Zero(t, v.ActiveRecords())
		})
	}
}

func TestRecordFragmentValidatorBoundedState(t *testing.T) {
	ctx, lease := leaseContext(t, 0)
	v, err := NewFragmentValidator(ctx, FragmentValidatorConfig{MaxActiveRecords: 2, MaxDataBytes: 8})
	require.NoError(t, err)
	var peak uint64
	for id := uint64(1); id <= 10000; id++ {
		done, acceptErr := v.Accept(ctx, RecordFragment{RecordID: id, Kind: RecordKindControl, Data: []byte("a"), IsLast: true, TotalBytes: 1})
		require.NoError(t, acceptErr)
		require.True(t, done)
		peak = max(peak, lease.Used())
	}
	require.LessOrEqual(t, peak, uint64(2*activeRecordStateBytes))
	require.Zero(t, lease.Used())
	require.NoError(t, v.Finish())
}

func TestFragmentWriterRejectsTinyCeiling(t *testing.T) {
	_, err := NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: 12})
	require.ErrorIs(t, err, ErrFragmentCeilingTooSmall)
	_, err = NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: 0})
	require.Error(t, err)
	_, err = NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: 1 << 20, Sizer: EmbeddedMessageSizer(1, 1<<20)})
	require.ErrorIs(t, err, ErrFragmentCeilingTooSmall)
}

// encodedMessageSize is an independent size computation of a message wrapping the envelope in field 1.
func encodedMessageSize(envelope int) int {
	prefix := 1
	for n := envelope; n >= 0x80; n >>= 7 {
		prefix++
	}
	return 1 + prefix + envelope
}

func TestFragmentWriterFitsCeilingAcrossLengthPrefixGrowth(t *testing.T) {
	const size = 5000
	for ceiling := 60; ceiling <= 400; ceiling++ {
		ctx, lease := leaseContext(t, 0)
		w, err := NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: ceiling, Sizer: EmbeddedMessageSizer(1, 0)})
		require.NoError(t, err)
		sink := newChecksumSink(t)
		recv, err := NewFragmentReceiver(ctx, FragmentValidatorConfig{MaxActiveRecords: 1, MaxDataBytes: ceiling}, sink)
		require.NoError(t, err)
		src := &patternSource{seed: byte(RecordKindStreamElement), size: size, ctx: ctx}
		frames := 0
		err = w.WriteRecord(ctx, RecordKindStreamElement, src, func(ctx context.Context, f RecordFragment) error {
			encoded, encErr := f.AppendEncoded(nil)
			if encErr != nil {
				return encErr
			}
			if got := encodedMessageSize(len(encoded)); got > ceiling {
				t.Errorf("ceiling %d: message of %d bytes", ceiling, got)
			}
			if !f.IsLast && len(f.Data) == 0 {
				t.Errorf("ceiling %d: empty nonfinal fragment", ceiling)
			}
			frames++
			return recv.Receive(ctx, encoded)
		})
		require.NoError(t, err)
		require.NoError(t, recv.Finish())
		recv.Close()
		require.Equal(t, uint64(size), sink.ended[1])
		require.Greater(t, frames, size/ceiling)
		require.Zero(t, lease.Used())
	}
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

func TestFragmentWriterCancellationAndErrorsReleaseReservations(t *testing.T) {
	newWriter := func(t *testing.T) *FragmentWriter {
		w, err := NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: 1024, Sizer: EmbeddedMessageSizer(1, 0)})
		require.NoError(t, err)
		return w
	}
	noop := func(context.Context, RecordFragment) error { return nil }
	log := logger.GetLogger("fragment-test")

	t.Run("cancel while source blocked", func(t *testing.T) {
		ctx, lease := leaseContext(t, 0)
		cancelCtx, cancel := context.WithCancel(ctx)
		release := make(chan struct{})
		src := &patternSource{release: release, blockAt: 100, size: 4096, ctx: cancelCtx}
		emitted := make(chan struct{}, 8)
		errCh := make(chan error, 1)
		w := newWriter(t)
		task := run.Go(cancelCtx, "fragment-cancel-test", log, func(c context.Context) {
			errCh <- w.WriteRecord(c, RecordKindTraceSpan, src, func(context.Context, RecordFragment) error {
				emitted <- struct{}{}
				return nil
			})
		})
		<-emitted
		require.NotZero(t, lease.Used())
		cancel()
		require.ErrorIs(t, <-errCh, context.Canceled)
		task.Wait()
		require.Zero(t, lease.Used())
	})
	t.Run("cancel while sink blocked", func(t *testing.T) {
		ctx, lease := leaseContext(t, 0)
		cancelCtx, cancel := context.WithCancel(ctx)
		entered := make(chan struct{})
		errCh := make(chan error, 1)
		w := newWriter(t)
		task := run.Go(cancelCtx, "fragment-cancel-sink-test", log, func(c context.Context) {
			errCh <- w.WriteRecord(c, RecordKindTraceSpan, &patternSource{size: 4096, ctx: c}, func(c context.Context, _ RecordFragment) error {
				close(entered)
				<-c.Done()
				return c.Err()
			})
		})
		<-entered
		cancel()
		require.ErrorIs(t, <-errCh, context.Canceled)
		task.Wait()
		require.Zero(t, lease.Used())
	})
	t.Run("source error", func(t *testing.T) {
		ctx, lease := leaseContext(t, 0)
		boom := errors.New("boom")
		err := newWriter(t).WriteRecord(ctx, RecordKindTraceSpan, io.MultiReader(&patternSource{size: 10, ctx: ctx}, errReader{boom}), noop)
		require.ErrorIs(t, err, boom)
		require.Zero(t, lease.Used())
	})
	t.Run("emit error", func(t *testing.T) {
		ctx, lease := leaseContext(t, 0)
		boom := errors.New("send failed")
		err := newWriter(t).WriteRecord(ctx, RecordKindTraceSpan, &patternSource{size: 10, ctx: ctx},
			func(context.Context, RecordFragment) error { return boom })
		require.ErrorIs(t, err, boom)
		require.Zero(t, lease.Used())
	})
	t.Run("unknown kind", func(t *testing.T) {
		ctx, lease := leaseContext(t, 0)
		err := newWriter(t).WriteRecord(ctx, RecordKind(0), &patternSource{size: 10, ctx: ctx}, noop)
		require.ErrorIs(t, err, ErrFragmentUnknownKind)
		require.Zero(t, lease.Used())
	})
	t.Run("budget exhausted before allocation", func(t *testing.T) {
		ctx, lease := leaseContext(t, 512)
		err := newWriter(t).WriteRecord(ctx, RecordKindTraceSpan, &patternSource{size: 10, ctx: ctx}, noop)
		require.Error(t, err)
		require.Zero(t, lease.Used())
	})
}

func TestFragmentWriterInterleavedRecordsAndActiveLimit(t *testing.T) {
	ctx, lease := leaseContext(t, 0)
	w, err := NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: 512, Sizer: EmbeddedMessageSizer(1, 0), MaxActiveRecords: 2})
	require.NoError(t, err)
	sink := newChecksumSink(t)
	recv, err := NewFragmentReceiver(ctx, FragmentValidatorConfig{MaxActiveRecords: 2, MaxDataBytes: 512}, sink)
	require.NoError(t, err)
	emit := func(c context.Context, f RecordFragment) error {
		encoded, encErr := f.AppendEncoded(nil)
		if encErr != nil {
			return encErr
		}
		return recv.Receive(c, encoded)
	}
	release := make(chan struct{})
	kinds := []RecordKind{RecordKindTraceSpan, RecordKindStreamElement}
	errs := make(chan error, 2)
	started := make(chan struct{}, 2)
	var tasks []*run.Task
	for _, kind := range kinds {
		src := &patternSource{seed: byte(kind), size: 3000, release: release, blockAt: 1000, ctx: ctx}
		tasks = append(tasks, run.Go(ctx, "fragment-interleave-test", logger.GetLogger("fragment-test"), func(c context.Context) {
			errs <- w.WriteRecord(c, kind, src, func(c context.Context, f RecordFragment) error {
				if f.ByteOffset == 0 {
					started <- struct{}{}
				}
				return emit(c, f)
			})
		}))
	}
	<-started
	<-started
	// Both records are active and blocked behind the barrier; a third is rejected.
	err = w.WriteRecord(ctx, RecordKindControl, &patternSource{size: 10, ctx: ctx}, emit)
	require.ErrorIs(t, err, ErrActiveRecordLimit)
	close(release)
	require.NoError(t, <-errs)
	require.NoError(t, <-errs)
	for _, task := range tasks {
		task.Wait()
	}
	require.NoError(t, recv.Finish())
	recv.Close()
	require.Equal(t, map[uint64]uint64{1: 3000, 2: 3000}, sink.ended)
	require.Zero(t, lease.Used())
}

func TestFragmentWriterRetainedMemoryIsIndependentOfRecordSize(t *testing.T) {
	const ceiling = 64 << 10
	peakFor := func(size uint64) uint64 {
		ctx, lease := leaseContext(t, 0)
		w, err := NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: ceiling, Sizer: EmbeddedMessageSizer(1, 0), MaxActiveRecords: 2})
		require.NoError(t, err)
		sink := newChecksumSink(t)
		recv, err := NewFragmentReceiver(ctx, FragmentValidatorConfig{MaxActiveRecords: 2, MaxDataBytes: ceiling}, sink)
		require.NoError(t, err)
		emit := func(c context.Context, f RecordFragment) error {
			encoded, encErr := f.AppendEncoded(nil)
			if encErr != nil {
				return encErr
			}
			return recv.Receive(c, encoded)
		}
		errs := make(chan error, 2)
		var tasks []*run.Task
		for _, kind := range []RecordKind{RecordKindTraceSpan, RecordKindStreamElement} {
			src := &patternSource{seed: byte(kind), size: size, ctx: ctx}
			tasks = append(tasks, run.Go(ctx, "fragment-resource-test", logger.GetLogger("fragment-test"), func(c context.Context) {
				errs <- w.WriteRecord(c, kind, src, emit)
			}))
		}
		require.NoError(t, <-errs)
		require.NoError(t, <-errs)
		for _, task := range tasks {
			task.Wait()
		}
		require.NoError(t, recv.Finish())
		recv.Close()
		require.Equal(t, map[uint64]uint64{1: size, 2: size}, sink.ended)
		require.Zero(t, lease.Used())
		return lease.Peak()
	}
	small := peakFor(8 << 20)
	large := peakFor(32 << 20)
	require.Equal(t, small, large)
	// Two active records each own one data buffer plus one output copy, plus bounded validator state.
	require.LessOrEqual(t, large, uint64(2*2*ceiling+2*activeRecordStateBytes))
	require.NotZero(t, large)
}
