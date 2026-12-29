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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

const (
	tinyTags     = 50
	tinyTagBytes = 12
	tinyBytes    = tinyTags * tinyTagBytes
	largeTag     = 8 << 20
)

// patternBytes returns the deterministic bytes of [from, from+n) for a kind.
func patternBytes(kind RecordKind, from, n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = expectedByte(byte(kind), uint64(from+i))
	}
	return p
}

// receivingEmit encodes every fragment, checks its message size and feeds it to a verifying receiver.
func receivingEmit(t *testing.T, ctx context.Context, ceiling int) (func(context.Context, RecordFragment) error, *checksumSink, *FragmentReceiver) {
	t.Helper()
	sink := newChecksumSink(t)
	recv, err := NewFragmentReceiver(ctx, FragmentValidatorConfig{MaxActiveRecords: 1, MaxDataBytes: ceiling}, sink)
	require.NoError(t, err)
	return func(c context.Context, f RecordFragment) error {
		encoded, encErr := f.AppendEncoded(nil)
		if encErr != nil {
			return encErr
		}
		if got := encodedMessageSize(len(encoded)); got > ceiling {
			t.Errorf("message of %d bytes exceeds ceiling %d", got, ceiling)
		}
		return recv.Receive(c, encoded)
	}, sink, recv
}

func newAppenderWriter(t *testing.T, cfg FragmentWriterConfig) *FragmentWriter {
	t.Helper()
	cfg.Sizer = EmbeddedMessageSizer(1, 0)
	w, err := NewFragmentWriter(cfg)
	require.NoError(t, err)
	return w
}

func TestRecordAppenderCoalescesSmallFields(t *testing.T) {
	const ceiling = 256 << 10
	const kind = RecordKindNativeStreamElement
	ctx, lease := leaseContext(t, 0)
	emit, sink, recv := receivingEmit(t, ctx, ceiling)
	var sizes []int
	a, err := newAppenderWriter(t, FragmentWriterConfig{MaxMessageBytes: ceiling}).BeginRecord(ctx, kind,
		func(c context.Context, f RecordFragment) error {
			sizes = append(sizes, len(f.Data))
			return emit(c, f)
		})
	require.NoError(t, err)
	defer a.Abort()
	for i := range tinyTags {
		require.NoError(t, a.Append(ctx, patternBytes(kind, i*tinyTagBytes, tinyTagBytes)))
	}
	require.Empty(t, sizes)
	require.NoError(t, a.Append(ctx, patternBytes(kind, tinyBytes, largeTag)))
	require.NoError(t, a.Finish(ctx))

	// The tiny tags share the first fragment with the head of the large one, and only the last fragment is short.
	require.Len(t, sizes, (tinyBytes+largeTag+sizes[0]-1)/sizes[0])
	for _, size := range sizes[:len(sizes)-1] {
		require.Greater(t, size, ceiling-64)
	}
	require.NoError(t, recv.Finish())
	recv.Close()
	require.Equal(t, uint64(tinyBytes+largeTag), sink.ended[1])
	require.Zero(t, lease.Used())
}

func TestRecordAppenderDeliversBeforeBlockingInput(t *testing.T) {
	const ceiling = 256 << 10
	const kind = RecordKindNativeStreamElement
	ctx, lease := leaseContext(t, 0)
	emit, sink, recv := receivingEmit(t, ctx, ceiling)
	release := make(chan struct{})
	delivered := make(chan int, 1)
	var messages int
	a, err := newAppenderWriter(t, FragmentWriterConfig{MaxMessageBytes: ceiling}).BeginRecord(ctx, kind,
		func(c context.Context, f RecordFragment) error {
			messages++
			if messages == 1 {
				delivered <- len(f.Data)
			}
			return emit(c, f)
		})
	require.NoError(t, err)
	// The source is held behind the barrier before its first byte.
	src := &patternSource{seed: byte(kind), pos: tinyBytes, blockAt: tinyBytes, size: tinyBytes + largeTag, release: release, ctx: ctx}
	errCh := make(chan error, 1)
	task := run.Go(ctx, "fragment-coalesce-barrier-test", logger.GetLogger("fragment-test"), func(c context.Context) {
		defer a.Abort()
		for i := range tinyTags {
			if appendErr := a.Append(c, patternBytes(kind, i*tinyTagBytes, tinyTagBytes)); appendErr != nil {
				errCh <- appendErr
				return
			}
		}
		if appendErr := a.AppendFrom(c, src); appendErr != nil {
			errCh <- appendErr
			return
		}
		errCh <- a.Finish(c)
	})
	select {
	case first := <-delivered:
		require.Equal(t, tinyBytes, first)
	case err = <-errCh:
		t.Fatalf("writer ended before delivering the tiny tags: %v", err)
	}
	close(release)
	require.NoError(t, <-errCh)
	task.Wait()
	require.NoError(t, recv.Finish())
	recv.Close()
	require.Equal(t, uint64(tinyBytes+largeTag), sink.ended[1])
	require.Zero(t, lease.Used())
}

func TestRecordAppenderHonorsCaps(t *testing.T) {
	const kind = RecordKindTraceSpan
	for _, cfg := range []FragmentWriterConfig{
		{MaxMessageBytes: 48},
		{MaxMessageBytes: 135},
		{MaxMessageBytes: 1024, MaxBufferBytes: 7},
	} {
		ctx, lease := leaseContext(t, 0)
		emit, sink, recv := receivingEmit(t, ctx, cfg.MaxMessageBytes)
		a, err := newAppenderWriter(t, cfg).BeginRecord(ctx, kind, func(c context.Context, f RecordFragment) error {
			if cfg.MaxBufferBytes > 0 && len(f.Data) > cfg.MaxBufferBytes {
				t.Errorf("fragment of %d data bytes exceeds the buffer cap %d", len(f.Data), cfg.MaxBufferBytes)
			}
			return emit(c, f)
		})
		require.NoError(t, err)
		require.LessOrEqual(t, lease.Used(), uint64(2*cfg.MaxMessageBytes))
		offset := 0
		for offset < 40000 {
			n := offset%97 + 1
			require.NoError(t, a.Append(ctx, patternBytes(kind, offset, n)))
			offset += n
		}
		require.NoError(t, a.Flush(ctx))
		require.NoError(t, a.Flush(ctx))
		require.NoError(t, a.Finish(ctx))
		require.NoError(t, recv.Finish())
		recv.Close()
		require.Equal(t, uint64(offset), sink.ended[1])
		require.Zero(t, lease.Used())
	}
}

func TestRecordAppenderReleasesBudgetAndSlot(t *testing.T) {
	w := newAppenderWriter(t, FragmentWriterConfig{MaxMessageBytes: 1024, MaxActiveRecords: 1})
	noop := func(context.Context, RecordFragment) error { return nil }
	boom := errors.New("boom")

	ctx, lease := leaseContext(t, 0)
	a, err := w.BeginRecord(ctx, RecordKindControl, noop)
	require.NoError(t, err)
	require.NotZero(t, lease.Used())
	_, err = w.BeginRecord(ctx, RecordKindControl, noop)
	require.ErrorIs(t, err, ErrActiveRecordLimit)
	require.NoError(t, a.Finish(ctx))
	require.Zero(t, lease.Used())
	a.Abort()
	require.ErrorIs(t, a.Append(ctx, []byte("a")), ErrRecordClosed)
	require.ErrorIs(t, a.Finish(ctx), ErrRecordClosed)

	failures := map[string]func(context.Context, *RecordAppender) error{
		"abort": func(c context.Context, a *RecordAppender) error {
			a.Abort()
			return a.Flush(c)
		},
		"source error": func(c context.Context, a *RecordAppender) error { return a.AppendFrom(c, errReader{boom}) },
		"no progress":  func(c context.Context, a *RecordAppender) error { return a.AppendFrom(c, errReader{}) },
		"emit error": func(c context.Context, a *RecordAppender) error {
			if appendErr := a.Append(c, []byte("a")); appendErr != nil {
				return appendErr
			}
			return a.Finish(c)
		},
		"canceled": func(c context.Context, a *RecordAppender) error {
			canceled, cancel := context.WithCancel(c)
			cancel()
			return a.Append(canceled, []byte("a"))
		},
	}
	wants := map[string]error{
		"abort": ErrRecordClosed, "source error": boom, "no progress": io.ErrNoProgress, "emit error": boom, "canceled": context.Canceled,
	}
	for name, run := range failures {
		t.Run(name, func(t *testing.T) {
			failing, beginErr := w.BeginRecord(ctx, RecordKindControl, func(context.Context, RecordFragment) error { return boom })
			require.NoError(t, beginErr)
			require.ErrorIs(t, run(ctx, failing), wants[name])
			// Released at once, without waiting for Abort, and the error sticks.
			require.Zero(t, lease.Used())
			require.ErrorIs(t, failing.Flush(ctx), wants[name])
			failing.Abort()
			require.Zero(t, lease.Used())
		})
	}
	// Every path freed the only slot.
	last, err := w.BeginRecord(ctx, RecordKindControl, noop)
	require.NoError(t, err)
	last.Abort()

	small, smallLease := leaseContext(t, 512)
	_, err = w.BeginRecord(small, RecordKindControl, noop)
	require.Error(t, err)
	require.Zero(t, smallLease.Used())
}

func TestRecordAppenderBackpressureAndCancellation(t *testing.T) {
	ctx, lease := leaseContext(t, 0)
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	entered := make(chan struct{})
	var emits int
	a, err := newAppenderWriter(t, FragmentWriterConfig{MaxMessageBytes: 1024}).BeginRecord(cancelCtx, RecordKindTraceSpan,
		func(c context.Context, _ RecordFragment) error {
			emits++
			close(entered)
			<-c.Done()
			return c.Err()
		})
	require.NoError(t, err)
	errCh := make(chan error, 1)
	task := run.Go(cancelCtx, "fragment-backpressure-test", logger.GetLogger("fragment-test"), func(c context.Context) {
		defer a.Abort()
		errCh <- a.Append(c, make([]byte, 1<<20))
	})
	<-entered
	select {
	case err = <-errCh:
		t.Fatalf("append returned while the consumer was blocked: %v", err)
	default:
	}
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	task.Wait()
	require.Equal(t, 1, emits)
	require.Zero(t, lease.Used())
}

func TestRecordKinds(t *testing.T) {
	// The numeric values are on the wire.
	kinds := []RecordKind{
		RecordKindControl, RecordKindTraceSpan, RecordKindStreamElement, RecordKindMeasureDataPoint,
		RecordKindNativeTraceSpan, RecordKindNativeStreamElement, RecordKindNativeMeasureDataPoint,
		RecordKindNativeMeasurePartialAggregate, RecordKindNativeExecutionDiagnostics,
		RecordKindStreamHeader, RecordKindBydbQLStreamHeader, RecordKindStreamTrailer,
	}
	require.Len(t, kinds, int(recordKindEnd)-1)
	const ceiling = 64
	w := newAppenderWriter(t, FragmentWriterConfig{MaxMessageBytes: ceiling})
	for i, kind := range kinds {
		require.Equal(t, RecordKind(i+1), kind)
		require.True(t, kind.Valid())
		worst := RecordFragment{
			RecordID: math.MaxUint64, Kind: kind, ByteOffset: math.MaxUint64 - 1, Data: []byte{0}, IsLast: true, TotalBytes: math.MaxUint64,
		}
		encoded, err := worst.AppendEncoded(nil)
		require.NoError(t, err)
		require.Len(t, encoded, worst.EncodedSize())
		require.LessOrEqual(t, w.MessageSize(worst), ceiling)
		decoded, err := UnmarshalRecordFragment(encoded)
		require.NoError(t, err)
		require.Equal(t, kind, decoded.Kind)

		ctx, lease := leaseContext(t, 0)
		emit, sink, recv := receivingEmit(t, ctx, ceiling)
		require.NoError(t, w.WriteRecord(ctx, kind, &patternSource{seed: byte(kind), size: 1000, ctx: ctx}, emit))
		require.NoError(t, recv.Finish())
		recv.Close()
		require.Len(t, sink.ended, 1)
		require.Zero(t, lease.Used())
	}
	for _, kind := range []RecordKind{0, recordKindEnd, 127, 128, math.MaxUint32} {
		require.False(t, kind.Valid())
		_, err := RecordFragment{RecordID: 1, Kind: kind, Data: []byte("a")}.AppendEncoded(nil)
		require.ErrorIs(t, err, ErrFragmentUnknownKind)
		_, err = w.BeginRecord(t.Context(), kind, func(context.Context, RecordFragment) error { return nil })
		require.ErrorIs(t, err, ErrFragmentUnknownKind)
	}
}
