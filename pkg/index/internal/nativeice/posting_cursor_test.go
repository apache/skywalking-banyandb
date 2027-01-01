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

package nativeice

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	roaringpkg "github.com/RoaringBitmap/roaring"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

func postingCursorFixture(t *testing.T, bitmap *roaringpkg.Bitmap) (*TermPostingCursor, []byte) {
	t.Helper()
	data, err := bitmap.MarshalBinary()
	require.NoError(t, err)
	stored := &storedSegmentReader{file: &byteSegmentFile{data: data}, size: uint64(len(data)), footer: segmentFooter{documentCount: 1 << 32}}
	cursor := &TermPostingCursor{stored: stored, length: uint64(len(data))}
	require.NoError(t, cursor.readHeader(context.Background()))
	t.Cleanup(func() { require.NoError(t, cursor.Close()) })
	return cursor, data
}

func TestTermPostingCursorPortableContainers(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"array", "bitmap", "run-small", "run-offsets", "mixed", "empty", "many-headers"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			oracle := roaringpkg.New()
			switch kind {
			case "array":
				for i := uint32(0); i < 200000; i += 997 {
					oracle.Add(i)
					oracle.Add(i)
				}
			case "bitmap":
				for i := uint32(0); i < 200000; i += 2 {
					oracle.Add(i)
				}
			case "run-small":
				oracle.AddRange(5, 100000)
				oracle.RunOptimize()
			case "run-offsets":
				oracle.AddRange(5, 1000000)
				oracle.RunOptimize()
			case "mixed":
				oracle.AddRange(5, 50000)
				for i := uint32(65536); i < 131072; i += 2 {
					oracle.Add(i)
				}
				oracle.Add(200000)
				oracle.Add(262145)
				oracle.RunOptimize()
			case "many-headers":
				for i := uint32(0); i < 65536; i++ {
					oracle.Add(i << 16)
				}
			}
			cursor, _ := postingCursorFixture(t, oracle)
			ctx := context.Background()
			expected := oracle.Iterator()
			for expected.HasNext() {
				want := uint64(expected.Next())
				got, ok, err := cursor.Next(ctx)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, want, got)
				if want%997 == 0 {
					for _, probe := range []uint64{want, 0, 65536, 262145, 1 << 32} {
						found, containsErr := cursor.Contains(ctx, probe)
						require.NoError(t, containsErr)
						require.Equal(t, probe < 1<<32 && oracle.Contains(uint32(probe)), found)
					}
				}
			}
			_, ok, err := cursor.Next(ctx)
			require.NoError(t, err)
			require.False(t, ok)
			require.Less(t, cursor.RetainedBytes(), uint64(9000))
		})
	}
}

func TestTermPostingCursorReaderOracleAndReset(t *testing.T) {
	documents := make([]EncodeDocument, 2048)
	for i := range documents {
		documents[i] = EncodeDocument{Identifier: []byte(fmt.Sprintf("d-%d", i)), Fields: []EncodeField{
			{Name: "status", Value: []byte("common"), Index: true},
			{Name: "parity", Value: []byte(fmt.Sprint(i % 2)), Index: true},
		}}
	}
	documents[7].Fields = append(documents[7].Fields, EncodeField{Name: "rare", Value: []byte("hit"), Index: true})
	payload, err := EncodeSegment(Generation{Documents: documents})
	require.NoError(t, err)
	reader, err := OpenSegment(payload)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	var used int64
	ctx, scope := query.WithAllocationScope(context.Background(), func(n int64) error { used += n; return nil }, func(n int64) { used -= n })
	defer func() { require.NoError(t, scope.Close()) }()
	cursor, err := reader.NewTermPostingCursor(ctx, "status", []byte("common"))
	require.NoError(t, err)
	defer func() { require.NoError(t, cursor.Close()) }()
	var peak int64
	for repeat := 0; repeat < 10; repeat++ {
		for _, tc := range []struct{ field, term string }{{"status", "common"}, {"parity", "1"}, {"rare", "hit"}, {"status", "missing"}, {"missing", "none"}} {
			require.NoError(t, cursor.Reset(ctx, tc.field, []byte(tc.term)))
			oracle, found, oracleErr := reader.TermPostingBitmapContext(context.Background(), tc.field, []byte(tc.term))
			require.NoError(t, oracleErr)
			var actual []uint32
			for {
				document, ok, nextErr := cursor.Next(ctx)
				require.NoError(t, nextErr)
				if !ok {
					break
				}
				actual = append(actual, uint32(document))
			}
			if found {
				require.Equal(t, oracle.ToArray(), actual)
			} else {
				require.Empty(t, actual)
			}
		}
		if repeat == 0 {
			peak = used
		} else {
			require.Equal(t, peak, used, "Reset must not accumulate reservations")
		}
	}
	require.Less(t, used, int64(9000))
	// ResetReader must switch segments without allocating or reserving another word buffer.
	secondDocs := make([]EncodeDocument, 256)
	for i := range secondDocs {
		secondDocs[i] = EncodeDocument{Identifier: []byte(fmt.Sprintf("s-%d", i)), Fields: []EncodeField{
			{Name: "parity", Value: []byte(fmt.Sprint(i % 2)), Index: true},
		}}
	}
	secondPayload, err := EncodeSegment(Generation{Documents: secondDocs})
	require.NoError(t, err)
	secondReader, err := OpenSegment(secondPayload)
	require.NoError(t, err)
	defer func() { require.NoError(t, secondReader.Close()) }()
	require.NoError(t, cursor.ResetReader(ctx, secondReader, "parity", []byte("0")))
	var secondActual []uint32
	for {
		document, ok, nextErr := cursor.Next(ctx)
		require.NoError(t, nextErr)
		if !ok {
			break
		}
		secondActual = append(secondActual, uint32(document))
	}
	require.Len(t, secondActual, 128)
	require.Equal(t, peak, used, "ResetReader must reuse the existing word buffer and reservation")
	require.NoError(t, cursor.Close())
	require.NoError(t, scope.Close())
	require.Zero(t, used)
	_, _, err = cursor.Next(ctx)
	require.ErrorIs(t, err, ErrReaderClosed)
}

func TestTermPostingCursorAdmissionCancellationAndBarriers(t *testing.T) {
	bitmap := roaringpkg.New()
	bitmap.AddRange(0, 1<<22)
	bitmap.RunOptimize()
	cursor, _ := postingCursorFixture(t, bitmap)
	rejection := errors.New("no allowance")
	ctx, scope := query.WithAllocationScope(context.Background(), func(int64) error { return rejection }, func(int64) {})
	_, _, err := cursor.Next(ctx)
	require.ErrorIs(t, err, rejection)
	require.Nil(t, cursor.words)
	require.NoError(t, scope.Close())
	var loads []uint32
	barrier := errors.New("later container barrier")
	cursor.SetReadHookForTest(func(_ context.Context, index uint32) error {
		loads = append(loads, index)
		if index > 0 {
			return barrier
		}
		return nil
	})
	ctx = context.Background()
	for i := uint64(0); i < 64; i++ {
		document, ok, nextErr := cursor.Next(ctx)
		require.NoError(t, nextErr)
		require.True(t, ok)
		require.Equal(t, i, document)
	}
	require.Equal(t, []uint32{0}, loads, "first results must not touch later containers")
	_, err = cursor.Contains(ctx, 1<<16)
	require.ErrorIs(t, err, barrier)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = cursor.Next(canceled)
	require.ErrorIs(t, err, context.Canceled)
	_, err = cursor.Contains(canceled, 1)
	require.ErrorIs(t, err, context.Canceled)
	cursor.reader = &Reader{}
	require.NoError(t, cursor.reader.Close())
	_, _, err = cursor.Next(ctx)
	require.ErrorIs(t, err, ErrReaderClosed)
}

func TestTermPostingCursorCorruption(t *testing.T) {
	for _, kind := range []string{"offset", "array", "cardinality", "truncation", "key-order", "range"} {
		t.Run(kind, func(t *testing.T) {
			bitmap := roaringpkg.BitmapOf(1, 4, 65537, 65540)
			cursor, data := postingCursorFixture(t, bitmap)
			switch kind {
			case "offset":
				binary.LittleEndian.PutUint32(data[cursor.offsets:], uint32(cursor.length+1))
			case "array":
				binary.LittleEndian.PutUint16(data[cursor.dataStart+2:], 1)
			case "cardinality":
				binary.LittleEndian.PutUint16(data[cursor.descriptors+2:], 10)
			case "truncation":
				cursor.length--
			case "key-order":
				binary.LittleEndian.PutUint16(data[cursor.descriptors+4:], 0)
			case "range":
				cursor.stored.footer.documentCount = 2
			}
			var err error
			for i := 0; i < 5; i++ {
				_, ok, nextErr := cursor.Next(context.Background())
				if nextErr != nil {
					err = nextErr
					break
				}
				if !ok {
					break
				}
			}
			require.ErrorIs(t, err, ErrCorrupt)
		})
	}
}
