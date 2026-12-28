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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

type reverseCountingFile struct {
	segmentFile
	reads int
	bytes int
}

func (f *reverseCountingFile) ReadAt(dst []byte, offset int64) (int, error) {
	f.reads++
	f.bytes += len(dst)
	return f.segmentFile.ReadAt(dst, offset)
}

func reverseReaderFixture(t *testing.T, keys [][]byte, persisted bool) (*Reader, *reverseCountingFile) {
	t.Helper()
	documents := make([]EncodeDocument, len(keys))
	for index, key := range keys {
		documents[index] = EncodeDocument{Identifier: []byte(fmt.Sprint(index)), Fields: []EncodeField{
			{Name: "value", Value: key, Index: true},
		}}
	}
	payload, err := EncodeSegment(Generation{Documents: documents})
	require.NoError(t, err)
	reader, err := OpenSegment(payload)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	stored, err := reader.storedReader(0)
	require.NoError(t, err)
	counter := &reverseCountingFile{segmentFile: stored.file}
	if persisted {
		path := filepath.Join(t.TempDir(), "segment")
		require.NoError(t, os.WriteFile(path, payload, 0o600))
		file, _, fileErr := openSegmentFile(path, false)
		require.NoError(t, fileErr)
		t.Cleanup(func() { require.NoError(t, file.Close()) })
		counter.segmentFile = file
		stored.file = counter
	}
	return reader, counter
}

func TestReverseDictionaryMatchesForward(t *testing.T) {
	keys := [][]byte{{}, {0}, {0, 0}, {0, 255}, []byte("a"), []byte("aa"), []byte("ab"), []byte("b"), {255}, {255, 0}, {255, 255}}
	for _, persisted := range []bool{false, true} {
		t.Run(fmt.Sprint(persisted), func(t *testing.T) {
			reader, _ := reverseReaderFixture(t, keys, persisted)
			for _, start := range keys {
				for _, end := range keys {
					if len(end) > 0 && bytes.Compare(start, end) >= 0 {
						continue
					}
					ascending, err := reader.NewDictionaryTermIterator("value", nil, start, end)
					require.NoError(t, err)
					var expected [][]byte
					for {
						key, ok, nextErr := ascending.NextKey()
						require.NoError(t, nextErr)
						if !ok {
							break
						}
						expected = append(expected, key)
					}
					require.NoError(t, ascending.Close())
					descending, err := reader.NewReverseDictionaryTermIterator(context.Background(), "value", start, end)
					require.NoError(t, err)
					for index := len(expected) - 1; index >= 0; index-- {
						actual, ok, nextErr := descending.NextKey(context.Background())
						require.NoError(t, nextErr)
						require.True(t, ok, "range %x..%x missing %x", start, end, expected[index])
						require.True(t, bytes.Equal(expected[index], actual), "range %x..%x want %x got %x", start, end, expected[index], actual)
					}
					_, ok, nextErr := descending.NextKey(context.Background())
					require.NoError(t, nextErr)
					require.False(t, ok, "range %x..%x", start, end)
					require.NoError(t, descending.Close())
				}
			}
		})
	}
}

func TestReverseDictionaryBoundedFirstPage(t *testing.T) {
	for _, count := range []int{2000, 20000} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			keys := make([][]byte, count)
			for index := range keys {
				keys[index] = []byte(fmt.Sprintf("key-%08d-%016x", index, uint64(index)*7919))
			}
			reader, counter := reverseReaderFixture(t, keys, true)
			var used int64
			ctx, scope := query.WithAllocationScope(context.Background(), func(n int64) error { used += n; return nil }, func(n int64) { used -= n })
			defer func() { require.NoError(t, scope.Close()) }()
			end := keys[count/2]
			iterator, err := reader.NewReverseDictionaryTermIterator(ctx, "value", nil, end)
			require.NoError(t, err)
			for index := 0; index < 64; index++ {
				key, ok, nextErr := iterator.NextKey(ctx)
				require.NoError(t, nextErr)
				require.True(t, ok)
				require.Equal(t, keys[count/2-index-1], key)
			}
			t.Logf("%d keys: reads=%d retained=%d admitted=%d", count, counter.reads, iterator.RetainedBytes(), used)
			require.Less(t, counter.reads, 100, "first page must not rescan the earlier dictionary")
			require.Less(t, used, int64(180000), "retained path/window must not depend on key count")
			require.LessOrEqual(t, int64(iterator.RetainedBytes()), used, "admission must cover owned capacity")
			require.NoError(t, iterator.Close())
			require.NoError(t, scope.Close())
			require.Zero(t, used)
		})
	}
}

func TestReverseDictionaryAdmissionAndLifecycle(t *testing.T) {
	reader, _ := reverseReaderFixture(t, [][]byte{[]byte("a"), []byte("abc")}, false)
	failure := errors.New("allowance")
	ctx, scope := query.WithAllocationScope(context.Background(), func(int64) error { return failure }, func(int64) {})
	_, err := reader.NewReverseDictionaryTermIterator(ctx, "value", nil, nil)
	require.ErrorIs(t, err, failure)
	require.NoError(t, scope.Close())
	ctx = context.Background()
	iterator, err := reader.NewReverseDictionaryTermIterator(ctx, "value", nil, nil)
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = iterator.NextKey(canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, reader.Close())
	_, _, err = iterator.NextKey(ctx)
	require.ErrorIs(t, err, ErrReaderClosed)
	require.NoError(t, iterator.Close())
	require.NoError(t, iterator.Close())
}

func TestReverseDictionaryRejectsCorruptRoot(t *testing.T) {
	reader, _ := reverseReaderFixture(t, [][]byte{[]byte("abc")}, false)
	stored, err := reader.storedReader(0)
	require.NoError(t, err)
	base, length, found, err := stored.locateDictionary("value")
	require.NoError(t, err)
	require.True(t, found)
	data := stored.file.(*byteSegmentFile).data
	for index := base + length - 8; index < base+length; index++ {
		data[index] = 255
	}
	_, err = reader.NewReverseDictionaryTermIterator(context.Background(), "value", nil, nil)
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestReverseDictionaryEmptyRangesAndOwnedBounds(t *testing.T) {
	reader, _ := reverseReaderFixture(t, [][]byte{[]byte("a"), []byte("b"), []byte("c")}, false)
	ctx := context.Background()
	for _, bounds := range [][2]string{{"b", "b"}, {"c", "b"}, {"d", ""}} {
		iterator, err := reader.NewReverseDictionaryTermIterator(ctx, "value", []byte(bounds[0]), []byte(bounds[1]))
		require.NoError(t, err)
		_, ok, nextErr := iterator.NextKey(ctx)
		require.NoError(t, nextErr)
		require.False(t, ok)
		require.NoError(t, iterator.Close())
	}
	missing, err := reader.NewReverseDictionaryTermIterator(ctx, "missing", nil, nil)
	require.NoError(t, err)
	_, ok, err := missing.NextKey(ctx)
	require.NoError(t, err)
	require.False(t, ok)
	require.NoError(t, missing.Close())
	start, end := []byte("a"), []byte("c")
	iterator, err := reader.NewReverseDictionaryTermIterator(ctx, "value", start, end)
	require.NoError(t, err)
	start[0], end[0] = 'z', 'a'
	key, ok, err := iterator.NextKey(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "b", string(key))
	require.NoError(t, iterator.Close())
}

func TestOrderedDictionaryAscendingBounds(t *testing.T) {
	keys := [][]byte{{}, {0, 0}, {0, 255}, []byte("aa"), []byte("ab"), []byte("ba"), {255, 0}, {255, 255}}
	for value := 0; value < 256; value++ {
		keys = append(keys, []byte{byte(value)})
	}
	sort.Slice(keys, func(a, b int) bool { return bytes.Compare(keys[a], keys[b]) < 0 })
	bounds := [][]byte{nil, {0}, {0, 255}, []byte("a"), []byte("aa"), []byte("ab"), []byte("b"), {255}, {255, 255}, {255, 255, 255}}
	for _, persisted := range []bool{false, true} {
		reader, _ := reverseReaderFixture(t, keys, persisted)
		for _, start := range bounds {
			for _, end := range bounds {
				iterator, err := reader.NewOrderedDictionaryTermIterator(context.Background(), "value", start, end, false)
				require.NoError(t, err)
				for _, expected := range keys {
					if bytes.Compare(expected, start) < 0 || (len(end) > 0 && bytes.Compare(expected, end) >= 0) {
						continue
					}
					key, ok, nextErr := iterator.NextKey(context.Background())
					require.NoError(t, nextErr)
					require.True(t, ok, "range %x..%x missing %x", start, end, expected)
					require.True(t, bytes.Equal(expected, key), "range %x..%x want %x got %x", start, end, expected, key)
				}
				_, ok, nextErr := iterator.NextKey(context.Background())
				require.NoError(t, nextErr)
				require.False(t, ok, "range %x..%x", start, end)
				require.NoError(t, iterator.Close())
			}
		}
	}
}

func TestOrderedDictionaryAscendingBoundedFirstPage(t *testing.T) {
	for _, count := range []int{2000, 20000} {
		keys := make([][]byte, count)
		for index := range keys {
			keys[index] = []byte(fmt.Sprintf("key-%08d-%016x", index, uint64(index)*7919))
		}
		reader, counter := reverseReaderFixture(t, keys, true)
		var used int64
		ctx, scope := query.WithAllocationScope(context.Background(), func(n int64) error { used += n; return nil }, func(n int64) { used -= n })
		iterator, err := reader.NewOrderedDictionaryTermIterator(ctx, "value", keys[count/2], nil, false)
		require.NoError(t, err)
		for index := 0; index < 64; index++ {
			key, ok, nextErr := iterator.NextKey(ctx)
			require.NoError(t, nextErr)
			require.True(t, ok)
			require.Equal(t, keys[count/2+index], key)
		}
		t.Logf("%d keys: reads=%d retained=%d admitted=%d", count, counter.reads, iterator.RetainedBytes(), used)
		require.Less(t, counter.reads, 100)
		require.Less(t, used, int64(180000))
		require.LessOrEqual(t, int64(iterator.RetainedBytes()), used)
		require.NoError(t, iterator.Close())
		require.NoError(t, scope.Close())
		require.Zero(t, used)
	}
}
