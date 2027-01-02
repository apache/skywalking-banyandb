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

// Package zstd provides ZSTD compression and decompression.
package zstd

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"

	"github.com/apache/skywalking-banyandb/pkg/logger"
)

var (
	decoder *zstd.Decoder

	mu sync.Mutex

	av atomic.Value
)

func init() {
	r := make(map[encoderKey]*zstd.Encoder)
	av.Store(r)

	var err error
	decoder, err = zstd.NewReader(nil)
	if err != nil {
		logger.Panicf("failed to create ZSTD reader: %v", err)
	}
}

// Decompress decompresses the src into dst.
func Decompress(dst, src []byte) ([]byte, error) {
	return decoder.DecodeAll(src, dst)
}

// smallBlockSize is the largest input that is compressed with a small window. Once an encoder has seen an input of more than
// one zstd block, which is 64 KiB at the fastest level, it keeps a buffer of twice its window, 8 MiB or more with the default
// one, for as long as the process runs. There is an encoder for each CPU, and the primary blocks of the parts are only a
// little larger than 64 and 128 KiB. A window that covers the input gives the same output.
const smallBlockSize = 256 << 10

type encoderKey struct {
	level int
	small bool
}

// Compress compresses the src into dst.
func Compress(dst, src []byte, compressionLevel int) []byte {
	e := getEncoder(encoderKey{level: compressionLevel, small: len(src) <= smallBlockSize})
	return e.EncodeAll(src, dst)
}

func getEncoder(key encoderKey) *zstd.Encoder {
	r := av.Load().(map[encoderKey]*zstd.Encoder)
	e := r[key]
	if e != nil {
		return e
	}

	mu.Lock()
	r1 := av.Load().(map[encoderKey]*zstd.Encoder)
	if e = r1[key]; e == nil {
		e = newEncoder(key)
		r2 := make(map[encoderKey]*zstd.Encoder)
		for k, v := range r1 {
			r2[k] = v
		}
		r2[key] = e
		av.Store(r2)
	}
	mu.Unlock()

	return e
}

func newEncoder(key encoderKey) *zstd.Encoder {
	opts := []zstd.EOption{
		zstd.WithEncoderCRC(false), // Disable CRC for performance reasons.
		zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(key.level)),
	}
	if key.small {
		opts = append(opts, zstd.WithWindowSize(smallBlockSize), zstd.WithLowerEncoderMem(true))
	}
	e, err := zstd.NewWriter(nil, opts...)
	if err != nil {
		logger.Panicf("failed to create ZSTD writer: %v", err)
	}
	return e
}

// ErrDecompressionLimit identifies data whose decoded size exceeds a caller's budget.
var ErrDecompressionLimit = errors.New("decoded zstd block exceeds budget")

// DecompressBounded decompresses src while limiting the decoded bytes to limit.
// The returned buffer is independently owned. A nonpositive limit is invalid.
func DecompressBounded(src []byte, limit int) ([]byte, error) {
	if limit <= 0 {
		return nil, ErrDecompressionLimit
	}
	var header zstd.Header
	if err := header.Decode(src); err != nil {
		return nil, err
	}
	if header.HasFCS && header.FrameContentSize > uint64(limit) {
		return nil, ErrDecompressionLimit
	}
	if !header.HasFCS && header.WindowSize <= uint64(limit) {
		bounded, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(uint64(max(limit, 1024))))
		if err != nil {
			return nil, err
		}
		defer bounded.Close()
		if err = bounded.Reset(bytes.NewReader(src)); err != nil {
			return nil, err
		}
		decoded, readErr := io.ReadAll(io.LimitReader(bounded, int64(limit)+1))
		if len(decoded) > limit || errors.Is(readErr, zstd.ErrDecoderSizeExceeded) || errors.Is(readErr, zstd.ErrWindowSizeExceeded) {
			return nil, ErrDecompressionLimit
		}
		return decoded, readErr
	}
	if header.HasFCS {
		// A decoder of its own would allocate its buffers for every block, on top of the bytes the caller asked for.
		decoded, err := DecompressCapped(make([]byte, 0, header.FrameContentSize), src)
		if err != nil {
			return nil, err
		}
		return decoded, nil
	}
	// EncodeAll omits SingleSegment for inputs <= 1024 B (and omits FrameContentSize
	// below 256 B), so small frames advertise the encoder's window (256 KiB or 8 MiB)
	// even though DecodeAll writes directly into dst without a window buffer.
	// WithDecodeAllCapLimit enforces cap(dst) (<= limit) without clamping maxWindowSize.
	bounded, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		return nil, err
	}
	defer bounded.Close()
	decoded, err := bounded.DecodeAll(src, make([]byte, 0, limit))
	if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return nil, ErrDecompressionLimit
	}
	if err != nil {
		return nil, err
	}
	if cap(decoded) > len(decoded) && cap(decoded) > 1024 {
		decoded = append(make([]byte, 0, len(decoded)), decoded...)
	}
	return decoded, nil
}

// DecompressCapped appends the decoded src to dst within the capacity dst has. It never grows dst: src that does not fit,
// counting every frame it holds, fails with ErrDecompressionLimit.
func DecompressCapped(dst, src []byte) ([]byte, error) {
	d, err := cappedDecoder()
	if err != nil {
		return nil, err
	}
	decoded, err := d.DecodeAll(src, dst)
	if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return nil, ErrDecompressionLimit
	}
	return decoded, err
}

var cappedDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil, zstd.WithDecodeAllCapLimit(true))
})

// FrameContentSize returns the decoded size that the zstd frame at the start of src declares. It reports false when the
// frame does not declare one.
func FrameContentSize(src []byte) (uint64, bool, error) {
	var header zstd.Header
	if err := header.Decode(src); err != nil {
		return 0, false, err
	}
	return header.FrameContentSize, header.HasFCS, nil
}
