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

package encoding_test

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
)

// A decoder with a reservation asks for the exact payload of each block before it decompresses it, whether the block is stored
// plain, as a small frame that declares no size, or as a larger frame.
func TestBytesBlockDecoderReservesThePayload(t *testing.T) {
	for _, size := range []int{0, 1, 100, 200, 2_000, 100_000} {
		t.Run(fmt.Sprintf("%d bytes", size), func(t *testing.T) {
			values := [][]byte{bytes.Repeat([]byte("x"), size), nil, {}}
			src := encoding.EncodeBytesBlock(nil, values)
			var reserved []int
			decoder := &encoding.BytesBlockDecoder{}
			decoder.SetMaxBytes(1 << 20)
			decoder.SetReserve(func(payload int) error {
				reserved = append(reserved, payload)
				return nil
			})
			// A second block goes after the first one in the same backing.
			for range 2 {
				decoded, err := decoder.Decode(nil, src, uint64(len(values)))
				require.NoError(t, err)
				require.Equal(t, values, decoded)
			}
			require.Equal(t, []int{size, size}, reserved)
		})
	}
}

func TestBytesBlockDecoderReservationFailures(t *testing.T) {
	values := [][]byte{bytes.Repeat([]byte("x"), 2_000)}
	src := encoding.EncodeBytesBlock(nil, values)
	refusal := errors.New("refused")

	t.Run("refused reservation", func(t *testing.T) {
		decoder := &encoding.BytesBlockDecoder{}
		decoder.SetReserve(func(int) error { return refusal })
		_, err := decoder.Decode(nil, src, 1)
		require.ErrorIs(t, err, refusal)
		require.Zero(t, decoder.DecodedLen())
		_, _, err = decoder.DecodeWithTail(nil, src, 1)
		require.ErrorIs(t, err, refusal)
		require.Zero(t, decoder.DecodedLen())
	})

	t.Run("over the bound of the decoder", func(t *testing.T) {
		asked := false
		decoder := &encoding.BytesBlockDecoder{}
		decoder.SetMaxBytes(1_000)
		decoder.SetReserve(func(int) error {
			asked = true
			return nil
		})
		_, err := decoder.Decode(nil, src, 1)
		require.ErrorIs(t, err, zstd.ErrDecompressionLimit)
		require.False(t, asked, "what the bound refuses is not reserved")
	})

	t.Run("dictionary", func(t *testing.T) {
		dict := encoding.NewDictionary()
		require.True(t, dict.Add(values[0]))
		require.True(t, dict.Add(values[0]))
		encoded := dict.Encode(nil)
		var reserved []int
		decoder := &encoding.BytesBlockDecoder{}
		decoder.SetReserve(func(payload int) error {
			reserved = append(reserved, payload)
			return nil
		})
		decoded, err := encoding.NewDictionary().DecodeWith(decoder, nil, encoded, 2)
		require.NoError(t, err)
		require.Equal(t, [][]byte{values[0], values[0]}, decoded)
		require.Equal(t, []int{len(values[0])}, reserved, "a value is held once, however many rows have it")
		decoder.SetReserve(func(int) error { return refusal })
		_, err = encoding.NewDictionary().DecodeWith(decoder, nil, encoded, 2)
		require.ErrorIs(t, err, refusal)
	})
}

// What was reserved bounds the decompression, also under a decoder bound that is far larger: a block whose lengths say less
// than its payload holds fails, and expands no further than they say.
func TestBytesBlockDecoderBoundsThePayloadByTheReservation(t *testing.T) {
	const declared = 10
	// The lengths are offset by one.
	table := encoding.EncodeUint64Block(nil, []uint64{declared + 1})
	plain := append(append([]byte(nil), table...), 0, 100)
	plain = append(plain, bytes.Repeat([]byte("x"), 100)...)
	compressed := zstd.Compress(nil, make([]byte, 8<<20), 1)
	expanding := append(append([]byte(nil), table...), 1)
	expanding = encoding.VarUint64ToBytes(expanding, uint64(len(compressed)))
	expanding = append(expanding, compressed...)
	for _, tc := range []struct {
		name  string
		block []byte
	}{{name: "plain", block: plain}, {name: "compressed", block: expanding}} {
		decodes := map[string]func(decoder *encoding.BytesBlockDecoder) error{
			"Decode": func(decoder *encoding.BytesBlockDecoder) error {
				_, err := decoder.Decode(nil, tc.block, 1)
				return err
			},
			"DecodeWithTail": func(decoder *encoding.BytesBlockDecoder) error {
				_, _, err := decoder.DecodeWithTail(nil, tc.block, 1)
				return err
			},
			"dictionary": func(decoder *encoding.BytesBlockDecoder) error {
				src := append(encoding.VarUint64ToBytes(nil, 1), tc.block...)
				_, err := encoding.NewDictionary().DecodeWith(decoder, nil, src, 1)
				return err
			},
		}
		for name, decode := range decodes {
			t.Run(tc.name+" "+name, func(t *testing.T) {
				var reserved []int
				decoder := &encoding.BytesBlockDecoder{}
				decoder.SetMaxBytes(64 << 20)
				decoder.SetReserve(func(payload int) error {
					reserved = append(reserved, payload)
					return nil
				})
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				err := decode(decoder)
				runtime.ReadMemStats(&after)
				require.ErrorIs(t, err, zstd.ErrDecompressionLimit)
				require.Equal(t, []int{declared}, reserved)
				require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "the payload was expanded past what was reserved")
			})
		}
	}
}
