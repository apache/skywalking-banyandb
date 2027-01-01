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
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/encoding"
)

func TestDecodeBytes(t *testing.T) {
	src := [][]byte{
		[]byte("Hello, "),
		[]byte("world!"),
	}
	encoded := make([]byte, 0)
	for _, d := range src {
		encoded = encoding.EncodeBytes(encoded, d)
	}
	var decoded []byte
	var err error
	for i := range src {
		encoded, decoded, err = encoding.DecodeBytes(encoded)
		require.Nil(t, err)
		assert.Equal(t, src[i], decoded)
	}
}

func TestEncodeBlockAndDecode(t *testing.T) {
	slices := [][]byte{
		[]byte("Hello, "),
		[]byte("world!"),
		[]byte("Testing bytes"),
	}

	encoded := encoding.EncodeBytesBlock(nil, slices)
	require.NotNil(t, encoded)
	blockDecoder := &encoding.BytesBlockDecoder{}
	decoded, err := blockDecoder.Decode(nil, encoded, uint64(len(slices)))
	require.Nil(t, err)
	for i, slice := range slices {
		assert.Equal(t, slice, decoded[i])
	}
}

func TestEncodeBytesBlockEdgeCases(t *testing.T) {
	tests := []struct {
		name     string
		input    [][]byte
		expected [][]byte
	}{
		{
			name:     "nil slice",
			input:    [][]byte{nil},
			expected: [][]byte{nil},
		},
		{
			name:     "empty slice",
			input:    [][]byte{{}},
			expected: [][]byte{{}},
		},
		{
			name:     "single byte",
			input:    [][]byte{[]byte("a")},
			expected: [][]byte{[]byte("a")},
		},
		{
			name:     "mixed nil and empty",
			input:    [][]byte{nil, {}, nil},
			expected: [][]byte{nil, {}, nil},
		},
		{
			name:     "mixed empty and content",
			input:    [][]byte{{}, []byte("hello"), {}},
			expected: [][]byte{{}, []byte("hello"), {}},
		},
		{
			name:     "all nil",
			input:    [][]byte{nil, nil, nil},
			expected: [][]byte{nil, nil, nil},
		},
		{
			name:     "all empty",
			input:    [][]byte{{}, {}, {}},
			expected: [][]byte{{}, {}, {}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded := encoding.EncodeBytesBlock(nil, tt.input)
			require.NotNil(t, encoded)

			blockDecoder := &encoding.BytesBlockDecoder{}
			decoded, err := blockDecoder.Decode(nil, encoded, uint64(len(tt.input)))
			require.Nil(t, err)
			require.Len(t, decoded, len(tt.expected))

			for i, expected := range tt.expected {
				if expected == nil {
					assert.Nil(t, decoded[i], "index %d should be nil", i)
				} else {
					assert.NotNil(t, decoded[i], "index %d should not be nil", i)
					assert.Equal(t, expected, decoded[i], "index %d should match expected", i)
				}
			}
		})
	}
}

func TestEncodeBytesBlockRoundTripConsistency(t *testing.T) {
	testCases := [][][]byte{
		// Basic cases
		{nil},
		{[]byte{}},
		{[]byte("a")},
		{[]byte("hello world")},

		// Mixed scenarios
		{nil, []byte{}, []byte("a")},
		{[]byte{}, nil, []byte("hello")},
		{nil, []byte{}, nil, []byte("test"), []byte{}},

		// Edge cases with different lengths
		{[]byte(""), []byte("x"), []byte("xx"), []byte("xxx")},
		{nil, nil, []byte{}, []byte{}, []byte("a"), []byte("ab")},

		// Large content
		{[]byte("this is a longer string for testing purposes")},
		{nil, []byte("mixed with nil and empty"), []byte{}, []byte("another string")},
	}

	for i, original := range testCases {
		t.Run(fmt.Sprintf("round_trip_%d", i), func(t *testing.T) {
			// Encode
			encoded := encoding.EncodeBytesBlock(nil, original)
			require.NotNil(t, encoded)

			// Decode
			blockDecoder := &encoding.BytesBlockDecoder{}
			decoded, err := blockDecoder.Decode(nil, encoded, uint64(len(original)))
			require.Nil(t, err)
			require.Len(t, decoded, len(original))

			// Verify round-trip consistency
			for j, orig := range original {
				if orig == nil {
					assert.Nil(t, decoded[j], "position %d: nil should remain nil", j)
				} else {
					assert.NotNil(t, decoded[j], "position %d: non-nil should remain non-nil", j)
					assert.Equal(t, orig, decoded[j], "position %d: content should match", j)
				}
			}

			// Test that we can encode the decoded result again and get the same encoded bytes
			reEncoded := encoding.EncodeBytesBlock(nil, decoded)
			assert.Equal(t, encoded, reEncoded, "re-encoding decoded result should produce identical bytes")
		})
	}
}

func TestEncodeBytesBlockNilEmptyStringDistinction(t *testing.T) {
	t.Run("nil vs empty string distinction", func(t *testing.T) {
		// Test that nil and empty string produce different encoded results
		nilSlice := [][]byte{nil}
		emptySlice := [][]byte{{}}

		nilEncoded := encoding.EncodeBytesBlock(nil, nilSlice)
		emptyEncoded := encoding.EncodeBytesBlock(nil, emptySlice)

		// They should be different (nil uses 0, empty uses 1)
		assert.NotEqual(t, nilEncoded, emptyEncoded)

		// Decode and verify they decode to different results
		blockDecoder := &encoding.BytesBlockDecoder{}

		nilDecoded, err := blockDecoder.Decode(nil, nilEncoded, 1)
		require.Nil(t, err)
		assert.Len(t, nilDecoded, 1)
		assert.Nil(t, nilDecoded[0])

		blockDecoder.Reset()
		emptyDecoded, err := blockDecoder.Decode(nil, emptyEncoded, 1)
		require.Nil(t, err)
		assert.Len(t, emptyDecoded, 1)
		assert.NotNil(t, emptyDecoded[0])
		assert.Equal(t, []byte{}, emptyDecoded[0])
	})
}

func TestBytesBlockDecoderBacking(t *testing.T) {
	values := [][]byte{[]byte("Hello, "), []byte("world!")}
	encoded := encoding.EncodeBytesBlock(nil, values)

	var decoder encoding.BytesBlockDecoder
	require.Zero(t, decoder.BackingCap(), "a new decoder has no backing")

	adopted := make([]byte, 5, 64)
	decoder.AdoptBacking(adopted)
	require.Equal(t, 64, decoder.BackingCap(), "an empty decoder adopts the array")
	decoded, err := decoder.Decode(nil, encoded, uint64(len(values)))
	require.NoError(t, err)
	require.Equal(t, values, decoded)
	require.Equal(t, "Hello, world!", string(adopted[:len("Hello, world!")]),
		"the decoder decodes into the adopted array from its start")

	decoder.AdoptBacking(make([]byte, 0, 128))
	require.Equal(t, 64, decoder.BackingCap(), "a decoder with a backing ignores another")

	detached := decoder.DetachBacking()
	require.Empty(t, detached)
	require.Equal(t, 64, cap(detached), "the detached array is the whole backing")
	require.Zero(t, decoder.BackingCap(), "the decoder is left without a backing")
	require.Equal(t, values, decoded, "values decoded earlier stay valid")
	require.Zero(t, cap(decoder.DetachBacking()), "a second detach returns nothing")

	again, err := decoder.Decode(nil, encoded, uint64(len(values)))
	require.NoError(t, err)
	require.Equal(t, values, again)
	require.Equal(t, values, decoded, "a decode after the detach does not write into the detached array")
}

func TestDecodeBytesMalformedVarint(t *testing.T) {
	malformedCases := []struct {
		name string
		src  []byte
	}{
		{
			name: "nil input",
			src:  nil,
		},
		{
			name: "empty input",
			src:  []byte{},
		},
		{
			name: "truncated 1-byte varint",
			src:  []byte{0x80},
		},
		{
			name: "truncated 2-byte varint",
			src:  []byte{0x80, 0x80},
		},
		{
			name: "truncated 9-byte varint",
			src:  bytes.Repeat([]byte{0x80}, 9),
		},
		{
			name: "overflowing 10-byte varint",
			src:  []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02},
		},
		{
			name: "overflowing 11-byte varint",
			src:  append(bytes.Repeat([]byte{0x80}, 10), 0x01),
		},
	}

	for _, tc := range malformedCases {
		t.Run(tc.name, func(t *testing.T) {
			tail, val, err := encoding.DecodeBytes(tc.src)
			require.Error(t, err)
			assert.Nil(t, tail)
			assert.Nil(t, val)
		})
	}

	t.Run("valid empty and non-empty round-trips", func(t *testing.T) {
		for _, emptyInput := range [][]byte{nil, {}} {
			encoded := encoding.EncodeBytes(nil, emptyInput)
			require.Equal(t, []byte{0x00}, encoded)
			tail, val, err := encoding.DecodeBytes(encoded)
			require.NoError(t, err)
			assert.Empty(t, tail)
			assert.Empty(t, val)
		}

		encoded := append(encoding.EncodeBytes(nil, []byte("abc")), 0x42)
		tail, val, err := encoding.DecodeBytes(encoded)
		require.NoError(t, err)
		assert.Equal(t, []byte("abc"), val)
		assert.Equal(t, []byte{0x42}, tail)

		var maxLen [binary.MaxVarintLen64]byte
		n := binary.PutUvarint(maxLen[:], math.MaxUint64)
		_, _, err = encoding.DecodeBytes(maxLen[:n])
		require.ErrorContains(t, err, fmt.Sprintf("src is too short for reading string with size %d; len(src)=0", uint64(math.MaxUint64)))
	})
}

func TestDecompressBlockZSTDMalformedVarintAndPlainShortError(t *testing.T) {
	malformedZSTDCases := []struct {
		name      string
		zstdBlock []byte
	}{
		{
			name:      "empty varint",
			zstdBlock: []byte{1},
		},
		{
			name:      "truncated 1-byte varint",
			zstdBlock: []byte{1, 0x80},
		},
		{
			name:      "truncated 2-byte varint",
			zstdBlock: []byte{1, 0x80, 0x80},
		},
		{
			name:      "overflowing 10-byte varint",
			zstdBlock: []byte{1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02},
		},
		{
			name:      "overflowing 11-byte varint",
			zstdBlock: append(append([]byte{1}, bytes.Repeat([]byte{0x80}, 10)...), 0x01),
		},
	}

	// Valid empty uint64 lengths block (compressTypePlain=0, blockLen=1, uintBlockType8=0) for 0 items.
	emptyLengthsBlock := []byte{0, 1, 0}

	for _, tc := range malformedZSTDCases {
		t.Run(tc.name, func(t *testing.T) {
			block := append(append([]byte(nil), emptyLengthsBlock...), tc.zstdBlock...)

			decoder := &encoding.BytesBlockDecoder{}
			_, _, err := decoder.DecodeWithTail(nil, block, 0)
			require.Error(t, err)
			require.ErrorContains(t, err, "cannot decode compressed block size")

			decoder.Reset()
			_, err = decoder.Decode(nil, block, 0)
			require.Error(t, err)
			require.ErrorContains(t, err, "cannot decode compressed block size")

			bounded := &encoding.BytesBlockDecoder{}
			bounded.SetMaxBytes(1024)
			_, _, err = bounded.DecodeWithTail(nil, block, 0)
			require.Error(t, err)
			require.ErrorContains(t, err, "cannot decode compressed block size")

			_, _, err = encoding.DecodeUint64Block(nil, tc.zstdBlock, 0)
			require.Error(t, err)
			require.ErrorContains(t, err, "cannot decode compressed block size")
		})
	}

	t.Run("valid zstd block round-trip", func(t *testing.T) {
		values := [][]byte{
			bytes.Repeat([]byte("a"), 200),
			bytes.Repeat([]byte("b"), 200),
		}
		encoded := encoding.EncodeBytesBlock(nil, values)

		decoder := &encoding.BytesBlockDecoder{}
		got, err := decoder.Decode(nil, encoded, uint64(len(values)))
		require.NoError(t, err)
		assert.Equal(t, values, got)

		decoder.Reset()
		withTail := append(append([]byte(nil), encoded...), 0x7f)
		got, tail, err := decoder.DecodeWithTail(nil, withTail, uint64(len(values)))
		require.NoError(t, err)
		assert.Equal(t, values, got)
		assert.Equal(t, []byte{0x7f}, tail)
	})

	t.Run("plain block short error uses decimal length", func(t *testing.T) {
		// compressTypePlain=0, blockLen=10, only 3 bytes remain (binary "11", decimal "3").
		shortPlain := []byte{0, 10, 1, 2, 3}

		_, _, err := encoding.DecodeUint64Block(nil, shortPlain, 1)
		require.Error(t, err)
		require.ErrorContains(t, err, "cannot read plain block with the size 10 bytes from 3 bytes")
		assert.NotContains(t, err.Error(), "from 11 bytes")

		decoder := &encoding.BytesBlockDecoder{}
		_, err = decoder.Decode(nil, shortPlain, 1)
		require.Error(t, err)
		require.ErrorContains(t, err, "cannot read plain block with the size 10 bytes from 3 bytes")
		assert.NotContains(t, err.Error(), "from 11 bytes")
	})
}

func TestDecodeUint64BlockOverflowAndBoundaryLengths(t *testing.T) {
	makePlainUintBlock := func(blockType byte, payload []byte) []byte {
		block := make([]byte, 0, 3+len(payload))
		block = append(block, 0, byte(1+len(payload)), blockType)
		return append(block, payload...)
	}

	t.Run("rejects multiplication overflow counts", func(t *testing.T) {
		overflowCases := []struct {
			name       string
			payload    []byte
			itemsCount uint64
			blockType  byte
		}{
			{
				name:       "uint16 wrap to zero",
				blockType:  1,
				itemsCount: uint64(1) << 63,
			},
			{
				name:       "uint16 wrap to one item",
				blockType:  1,
				payload:    []byte{0x00, 0x01},
				itemsCount: (uint64(1) << 63) + 1,
			},
			{
				name:       "uint32 wrap to zero",
				blockType:  2,
				itemsCount: uint64(1) << 62,
			},
			{
				name:       "uint32 wrap to one item",
				blockType:  2,
				payload:    []byte{0x00, 0x00, 0x00, 0x01},
				itemsCount: (uint64(1) << 62) + 1,
			},
			{
				name:       "uint64 wrap to zero",
				blockType:  3,
				itemsCount: uint64(1) << 61,
			},
			{
				name:       "uint64 wrap to one item",
				blockType:  3,
				payload:    []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01},
				itemsCount: (uint64(1) << 61) + 1,
			},
			{
				name:       "uint16 max uint64",
				blockType:  1,
				itemsCount: math.MaxUint64,
			},
			{
				name:       "uint32 max uint64",
				blockType:  2,
				itemsCount: math.MaxUint64,
			},
			{
				name:       "uint64 max uint64",
				blockType:  3,
				itemsCount: math.MaxUint64,
			},
		}

		for _, tc := range overflowCases {
			t.Run(tc.name, func(t *testing.T) {
				uintBlock := makePlainUintBlock(tc.blockType, tc.payload)
				_, _, err := encoding.DecodeUint64Block(nil, uintBlock, tc.itemsCount)
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "want 0 bytes")

				// Full BytesBlockDecoder payload: lengths block + empty plain data block.
				fullBlock := append(append([]byte(nil), uintBlock...), 0, 0)
				decoder := &encoding.BytesBlockDecoder{}
				_, err = decoder.Decode(nil, fullBlock, tc.itemsCount)
				require.Error(t, err)

				decoder.Reset()
				_, _, err = decoder.DecodeWithTail(nil, fullBlock, tc.itemsCount)
				require.Error(t, err)
			})
		}
	})

	t.Run("exact boundary lengths for all widths", func(t *testing.T) {
		widths := []struct {
			name      string
			width     int
			blockType byte
		}{
			{name: "1-byte", blockType: 0, width: 1},
			{name: "2-byte", blockType: 1, width: 2},
			{name: "4-byte", blockType: 2, width: 4},
			{name: "8-byte", blockType: 3, width: 8},
		}

		for _, w := range widths {
			t.Run(w.name, func(t *testing.T) {
				// 0 items: 0 bytes succeeds; 1 byte and width bytes fail.
				got, tail, err := encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, nil), 0)
				require.NoError(t, err)
				assert.Empty(t, got)
				assert.Empty(t, tail)

				_, _, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, make([]byte, 1)), 0)
				require.Error(t, err)
				_, _, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, make([]byte, w.width)), 0)
				require.Error(t, err)

				// 1 item: width-1 fails, exact width succeeds, width+1 fails.
				_, _, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, make([]byte, w.width-1)), 1)
				require.Error(t, err)

				oneItem := make([]byte, w.width)
				oneItem[w.width-1] = 42
				got, tail, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, oneItem), 1)
				require.NoError(t, err)
				assert.Equal(t, []uint64{42}, got)
				assert.Empty(t, tail)

				_, _, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, make([]byte, w.width+1)), 1)
				require.Error(t, err)

				// 2 items: 2*width-1 fails, exact 2*width succeeds, 2*width+1 fails.
				_, _, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, make([]byte, 2*w.width-1)), 2)
				require.Error(t, err)

				twoItems := make([]byte, 2*w.width)
				twoItems[w.width-1] = 7
				twoItems[2*w.width-1] = 9
				got, tail, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, twoItems), 2)
				require.NoError(t, err)
				assert.Equal(t, []uint64{7, 9}, got)
				assert.Empty(t, tail)

				_, _, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, make([]byte, 2*w.width+1)), 2)
				require.Error(t, err)

				// Largest non-overflowing itemsCount fails with accurate byte expectation.
				maxNoOverflow := math.MaxUint64 / uint64(w.width)
				_, _, err = encoding.DecodeUint64Block(nil, makePlainUintBlock(w.blockType, nil), maxNoOverflow)
				require.Error(t, err)
				require.ErrorContains(t, err, fmt.Sprintf("want %d bytes", uint64(w.width)*maxNoOverflow))
			})
		}
	})

	t.Run("encode and decode round-trip across all widths", func(t *testing.T) {
		roundTripCases := [][]uint64{
			{},
			{0, 1, 255},
			{0, 256, math.MaxUint16},
			{0, 1 << 16, math.MaxUint32},
			{0, 1 << 32, math.MaxUint64},
		}
		for _, want := range roundTripCases {
			encoded := encoding.EncodeUint64Block(nil, want)
			got, tail, err := encoding.DecodeUint64Block(nil, encoded, uint64(len(want)))
			require.NoError(t, err)
			assert.Empty(t, tail)
			if len(want) == 0 {
				assert.Empty(t, got)
			} else {
				assert.Equal(t, want, got)
			}
		}
	})
}

func TestBytesBlockSurplus(t *testing.T) {
	long := bytes.Repeat([]byte("abc"), 100)
	for name, strs := range map[string][][]byte{
		"no string": {}, "nil and empty": {nil, {}}, "plain": {[]byte("a"), []byte("bc")}, "compressed": {long, nil, long},
	} {
		for _, surplus := range [][]byte{nil, {1}, long} {
			t.Run(fmt.Sprintf("%s/surplus=%d", name, len(surplus)), func(t *testing.T) {
				data := encoding.EncodeBytesBlockWithSurplus([]byte("dst"), strs, surplus)[3:]
				if len(surplus) == 0 {
					assert.Equal(t, encoding.EncodeBytesBlock(nil, strs), data)
				}
				decoder := &encoding.BytesBlockDecoder{}
				got, gotSurplus, err := decoder.DecodeWithSurplus([][]byte{}, data, uint64(len(strs)))
				require.NoError(t, err)
				assert.Equal(t, strs, got)
				assert.Equal(t, string(surplus), string(gotSurplus))
				got, err = decoder.Decode([][]byte{}, data, uint64(len(strs)))
				require.NoError(t, err, "a reader that doesn't know of the surplus")
				assert.Equal(t, strs, got)
			})
		}
	}
}
