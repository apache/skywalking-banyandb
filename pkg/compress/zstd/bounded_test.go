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

package zstd

import (
	"bytes"
	"math/rand"
	"runtime"
	"testing"

	nativezstd "github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func TestDecompressBoundedKnownSizeAllocatesActualFrame(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 300)
	decoded, err := DecompressBounded(Compress(nil, data, 1), 32<<20)
	require.NoError(t, err)
	require.Equal(t, data, decoded)
	require.Less(t, cap(decoded), 1024)
	_, err = DecompressBounded(Compress(nil, data, 1), 100)
	require.ErrorIs(t, err, ErrDecompressionLimit)
}

func TestDecompressBoundedSmallFrameTightLimit(t *testing.T) {
	// Inputs <= 1024 B (zstd.MinWindowSize) are encoded with SingleSegment=false (and
	// < 256 B also omit FrameContentSize), advertising the encoder's window (256 KiB or
	// 8 MiB); tight limits below that window must still decode when the payload fits.
	defaultWinWriter, err := nativezstd.NewWriter(nil, nativezstd.WithEncoderCRC(false),
		nativezstd.WithEncoderLevel(nativezstd.EncoderLevelFromZstd(1)))
	require.NoError(t, err)
	defer defaultWinWriter.Close()

	pattern := bytes.Repeat([]byte("0123456789abcdef"), 64)
	for _, size := range []int{128, 255, 300, 1024} {
		for _, data := range [][]byte{bytes.Repeat([]byte("p"), size), pattern[:size]} {
			for _, compressed := range [][]byte{Compress(nil, data, 1), defaultWinWriter.EncodeAll(data, nil)} {
				var header nativezstd.Header
				require.NoError(t, header.Decode(compressed))
				require.Greater(t, header.WindowSize, uint64(size))

				decoded, decErr := DecompressBounded(compressed, size)
				require.NoError(t, decErr)
				require.Equal(t, data, decoded)
				require.Equal(t, size, cap(decoded))

				if !header.HasFCS {
					shrunk, shrunkErr := DecompressBounded(compressed, 4096)
					require.NoError(t, shrunkErr)
					require.Equal(t, data, shrunk)
					require.Less(t, cap(shrunk), 1024)
				}

				_, decErr = DecompressBounded(compressed, size-1)
				require.ErrorIs(t, decErr, ErrDecompressionLimit)
			}
		}
	}

	// Unknown-FCS streaming frame whose declared window (256 KiB) exceeds the limit (4096 B).
	var streamBuf bytes.Buffer
	streamWriter, err := nativezstd.NewWriter(&streamBuf, nativezstd.WithEncoderConcurrency(1),
		nativezstd.WithWindowSize(smallBlockSize))
	require.NoError(t, err)
	small := bytes.Repeat([]byte("abcd1234"), 20)
	_, err = streamWriter.Write(small)
	require.NoError(t, err)
	require.NoError(t, streamWriter.Flush())
	require.NoError(t, streamWriter.Close())
	var streamHeader nativezstd.Header
	require.NoError(t, streamHeader.Decode(streamBuf.Bytes()))
	require.False(t, streamHeader.HasFCS)
	require.Greater(t, streamHeader.WindowSize, uint64(4096))
	decoded, err := DecompressBounded(streamBuf.Bytes(), 4096)
	require.NoError(t, err)
	require.Equal(t, small, decoded)
	require.Equal(t, len(small), cap(decoded))
	_, err = DecompressBounded(streamBuf.Bytes(), len(small)-1)
	require.ErrorIs(t, err, ErrDecompressionLimit)
}

func TestDecompressBoundedUnknownFrameSize(t *testing.T) {
	var output bytes.Buffer
	writer, err := nativezstd.NewWriter(&output, nativezstd.WithEncoderConcurrency(1), nativezstd.WithWindowSize(1024))
	require.NoError(t, err)
	data := bytes.Repeat([]byte("x"), 2000)
	_, err = writer.Write(data)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	var header nativezstd.Header
	require.NoError(t, header.Decode(output.Bytes()))
	require.False(t, header.HasFCS)
	decoded, err := DecompressBounded(output.Bytes(), 3000)
	require.NoError(t, err)
	require.Equal(t, data, decoded)
	_, err = DecompressBounded(output.Bytes(), 1500)
	require.ErrorIs(t, err, ErrDecompressionLimit)
}

// The window of the encoder does not show in the output, so what is on disk and on the wire stays the same.
func TestCompressGivesTheOutputOfTheDefaultWindow(t *testing.T) {
	random := rand.New(rand.NewSource(1)) //nolint:gosec // a reproducible sequence
	for _, level := range []int{1, 3} {
		reference, err := nativezstd.NewWriter(nil, nativezstd.WithEncoderCRC(false), nativezstd.WithEncoderLevel(nativezstd.EncoderLevelFromZstd(level)))
		require.NoError(t, err)
		for _, size := range []int{0, 1, 1000, 1 << 16, 1<<17 - 1, 1 << 17, 1<<17 + 1, 200000, smallBlockSize - 1, smallBlockSize, smallBlockSize + 1, 1 << 20} {
			for _, letters := range []int{2, 20, 256} {
				data := make([]byte, size)
				for i := range data {
					if i > 5000 && random.Intn(10) > 0 {
						// Long matches far back.
						data[i] = data[i-1-5000+random.Intn(2)]
						continue
					}
					data[i] = byte(random.Intn(letters))
				}
				require.True(t, bytes.Equal(reference.EncodeAll(data, nil), Compress(nil, data, level)), "level %d, %d bytes", level, size)
			}
		}
	}
}

// Compressing a primary block, which is a little more than 128 KiB, leaves no large buffer behind.
func TestCompressKeepsLittleMemory(t *testing.T) {
	av.Store(make(map[encoderKey]*nativezstd.Encoder))
	heap := func() uint64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return stats.HeapAlloc
	}
	data := bytes.Repeat([]byte("0123456789abcdef"), (1<<17)/16+1)
	// This creates the encoders with their tables.
	Compress(nil, data[:1], 1)
	before := heap()
	Compress(nil, data, 1)
	after := heap()
	require.Less(t, int64(after)-int64(before), int64(2<<20))
}
