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

package encoding

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncodeAndDecodeRLE(t *testing.T) {
	arr := []uint32{1, 1, 2, 2, 3, 2, 2, 2, 1, 2, 1}
	encoded := make([]uint32, 0)
	encoded = encodeRLE(encoded, arr)
	require.Equal(t, []uint32{1, 2, 2, 2, 3, 1, 2, 3, 1, 1, 2, 1, 1, 1}, encoded)
	decoded := make([]uint32, 0)
	decoded = decodeRLE(decoded, encoded)
	require.Equal(t, arr, decoded)
}

func TestEncodeAndDecodeBitPacking(t *testing.T) {
	arr := []uint32{1, 2, 2, 2, 3, 1, 2, 3, 1, 1, 2, 1, 1, 1}
	encoded := encodeBitPacking(arr)
	decoded := make([]uint32, 0)
	decoded, err := decodeBitPacking(decoded, encoded)
	require.NoError(t, err)
	require.Equal(t, arr, decoded)
}

func TestEncodeAndDecodeDictionary(t *testing.T) {
	dict := NewDictionary()
	values := [][]byte{
		[]byte("skywalking"),
		[]byte("banyandb"),
		[]byte("hello"),
		[]byte("world"),
		[]byte("hello"),
	}
	for _, value := range values {
		dict.Add(value)
	}

	encoded := dict.Encode(nil)
	decoded := make([][]byte, 0)
	dict.Reset()
	decoded, err := dict.Decode(decoded, encoded, 5)
	require.NoError(t, err)

	expectedValues := [][]byte{[]byte("skywalking"), []byte("banyandb"), []byte("hello"), []byte("world")}
	require.Equal(t, expectedValues, dict.values)
	expectedIndices := []uint32{0, 1, 2, 3, 2}
	require.Equal(t, expectedIndices, dict.indices)
	require.Equal(t, values, decoded)
}

func TestEncodeAndDecodeDictionaryEdgeCases(t *testing.T) {
	tests := []struct {
		name     string
		input    [][]byte
		expected [][]byte
	}{
		{
			name:     "nil_slice",
			input:    [][]byte{nil},
			expected: [][]byte{nil},
		},
		{
			name:     "empty_slice",
			input:    [][]byte{{}},
			expected: [][]byte{{}},
		},
		{
			name:     "single_byte",
			input:    [][]byte{[]byte("a")},
			expected: [][]byte{[]byte("a")},
		},
		{
			name:     "mixed_nil_and_empty",
			input:    [][]byte{nil, {}},
			expected: [][]byte{nil, {}},
		},
		{
			name:     "mixed_empty_and_content",
			input:    [][]byte{{}, []byte("hello")},
			expected: [][]byte{{}, []byte("hello")},
		},
		{
			name:     "all_nil",
			input:    [][]byte{nil, nil, nil},
			expected: [][]byte{nil, nil, nil},
		},
		{
			name:     "all_empty",
			input:    [][]byte{{}, {}, {}},
			expected: [][]byte{{}, {}, {}},
		},
		{
			name:     "nil_empty_and_content",
			input:    [][]byte{nil, {}, []byte("test"), nil, []byte("value")},
			expected: [][]byte{nil, {}, []byte("test"), nil, []byte("value")},
		},
		{
			name:     "duplicate_empty_strings",
			input:    [][]byte{{}, []byte("a"), {}, []byte("a")},
			expected: [][]byte{{}, []byte("a"), {}, []byte("a")},
		},
		{
			name:     "duplicate_nil_values",
			input:    [][]byte{nil, []byte("b"), nil, []byte("b")},
			expected: [][]byte{nil, []byte("b"), nil, []byte("b")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dict := NewDictionary()
			for _, value := range tt.input {
				dict.Add(value)
			}

			encoded := dict.Encode(nil)
			require.NotNil(t, encoded)

			decodedDict := NewDictionary()
			decoded, err := decodedDict.Decode(nil, encoded, uint64(len(tt.input)))
			require.NoError(t, err)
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

func TestEncodeAndDecodeDictionaryRoundTripConsistency(t *testing.T) {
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
		{[]byte{}, []byte("x"), []byte("xx"), []byte("xxx")},
		{nil, nil, []byte{}, []byte{}, []byte("a"), []byte("ab")},

		// Large content
		{[]byte("this is a longer string for testing purposes")},
		{nil, []byte("mixed with nil and empty"), []byte{}, []byte("another string")},

		// Duplicate values (dictionary compression)
		{[]byte("hello"), []byte("world"), []byte("hello"), []byte("world")},
		{nil, []byte("test"), nil, []byte("test")},
		{[]byte{}, []byte("value"), []byte{}, []byte("value")},
	}

	for i, original := range testCases {
		t.Run(fmt.Sprintf("round_trip_%d", i), func(t *testing.T) {
			// Encode
			dict := NewDictionary()
			for _, value := range original {
				dict.Add(value)
			}
			encoded := dict.Encode(nil)
			require.NotNil(t, encoded)

			// Decode
			decodedDict := NewDictionary()
			decoded, err := decodedDict.Decode(nil, encoded, uint64(len(original)))
			require.NoError(t, err)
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
			reEncodedDict := NewDictionary()
			for _, value := range decoded {
				reEncodedDict.Add(value)
			}
			reEncoded := reEncodedDict.Encode(nil)
			assert.Equal(t, encoded, reEncoded, "re-encoding decoded result should produce identical bytes")
		})
	}
}

func TestEncodeAndDecodeDictionaryNilEmptyStringDistinction(t *testing.T) {
	t.Run("nil vs empty string distinction", func(t *testing.T) {
		// Test that nil and empty string produce different encoded results
		nilDict := NewDictionary()
		nilDict.Add(nil)
		nilEncoded := nilDict.Encode(nil)

		emptyDict := NewDictionary()
		emptyDict.Add([]byte{})
		emptyEncoded := emptyDict.Encode(nil)

		// They should be different (nil uses 0, empty uses 1)
		assert.NotEqual(t, nilEncoded, emptyEncoded)

		// Decode and verify they decode to different results
		nilDecodedDict := NewDictionary()
		nilDecoded, err := nilDecodedDict.Decode(nil, nilEncoded, 1)
		require.NoError(t, err)
		assert.Len(t, nilDecoded, 1)
		assert.Nil(t, nilDecoded[0])

		emptyDecodedDict := NewDictionary()
		emptyDecoded, err := emptyDecodedDict.Decode(nil, emptyEncoded, 1)
		require.NoError(t, err)
		assert.Len(t, emptyDecoded, 1)
		assert.NotNil(t, emptyDecoded[0])
		assert.Equal(t, []byte{}, emptyDecoded[0])
	})

	t.Run("mixed nil and empty in same dictionary", func(t *testing.T) {
		values := [][]byte{nil, {}, []byte("test"), nil, {}}
		dict := NewDictionary()
		for _, value := range values {
			dict.Add(value)
		}

		encoded := dict.Encode(nil)
		require.NotNil(t, encoded)

		decodedDict := NewDictionary()
		decoded, err := decodedDict.Decode(nil, encoded, uint64(len(values)))
		require.NoError(t, err)
		require.Len(t, decoded, len(values))

		// Verify nil values remain nil
		assert.Nil(t, decoded[0], "first value should be nil")
		assert.Nil(t, decoded[3], "fourth value should be nil")

		// Verify empty strings remain non-nil empty
		assert.NotNil(t, decoded[1], "second value should not be nil")
		assert.Equal(t, []byte{}, decoded[1], "second value should be empty string")
		assert.NotNil(t, decoded[4], "fifth value should not be nil")
		assert.Equal(t, []byte{}, decoded[4], "fifth value should be empty string")

		// Verify content values
		assert.Equal(t, []byte("test"), decoded[2], "third value should be 'test'")
	})
}

func TestBitPackingValidationAndBounds(t *testing.T) {
	t.Run("rejects_zero_width", func(t *testing.T) {
		// 5-byte payload declaring 100000 items with bitsWidth=0.
		payload := []byte{0x00, 0x01, 0x86, 0xa0, 0x00}
		_, err := decodeBitPacking(nil, payload)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid bit-packing width: 0")

		// Bounded decoder with bitsWidth=0 and length within budget.
		boundedPayload := []byte{0x00, 0x00, 0x00, 0x10, 0x00}
		_, err = decodeBitPackingLimit(nil, boundedPayload, 16)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid bit-packing width: 0")
	})

	t.Run("rejects_zero_width_max_uint32_length", func(t *testing.T) {
		// 5-byte payload declaring math.MaxUint32 items with bitsWidth=0 must fail without allocation.
		payload := []byte{0xff, 0xff, 0xff, 0xff, 0x00}
		_, err := decodeBitPacking(nil, payload)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid bit-packing width: 0")
	})

	t.Run("rejects_width_greater_than_32", func(t *testing.T) {
		cases := []struct {
			name    string
			payload []byte
			width   uint64
		}{
			{
				name:    "width_33",
				payload: []byte{0x00, 0x00, 0x00, 0x01, 33, 0x01, 0x23, 0x45, 0x67, 0x89},
				width:   33,
			},
			{
				name:    "width_40",
				payload: []byte{0x00, 0x00, 0x00, 0x01, 40, 0x12, 0x34, 0x56, 0x78, 0x9a},
				width:   40,
			},
			{
				name:    "width_255",
				payload: append([]byte{0x00, 0x00, 0x00, 0x01, 255}, make([]byte, 32)...),
				width:   255,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := decodeBitPacking(nil, tc.payload)
				require.Error(t, err)
				assert.Contains(t, err.Error(), fmt.Sprintf("invalid bit-packing width: %d", tc.width))
			})
		}
	})

	t.Run("accepts_valid_boundary_widths", func(t *testing.T) {
		cases := []struct {
			name   string
			values []uint32
		}{
			{
				name:   "width_1_all_zero",
				values: []uint32{0, 0, 0, 0},
			},
			{
				name:   "width_1_binary",
				values: []uint32{0, 1, 1, 0, 1},
			},
			{
				name:   "width_32_max_uint32",
				values: []uint32{0, 1, 0x80000000, math.MaxUint32},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				encoded := encodeBitPacking(tc.values)
				decoded, err := decodeBitPacking(nil, encoded)
				require.NoError(t, err)
				require.Equal(t, tc.values, decoded)
			})
		}
	})

	t.Run("dictionary_rejects_corrupt_bit_packing_width", func(t *testing.T) {
		header := VarUint64ToBytes(nil, 1)
		header = EncodeBytesBlock(header, [][]byte{[]byte("a")})

		// Corrupt bitsWidth=0 payload.
		zeroWidth := append(append([]byte(nil), header...), 0x00, 0x00, 0x00, 0x02, 0x00)
		_, err := NewDictionary().Decode(nil, zeroWidth, 1)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid bit-packing width: 0")

		_, err = NewDictionary().DecodeWithLimit(nil, zeroWidth, 1, 1024)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid bit-packing width: 0")

		// Corrupt bitsWidth=33 payload encoding (1<<32, (1<<32)|1), which would silently truncate to (0, 1).
		wideWidth := append(append([]byte(nil), header...),
			0x00, 0x00, 0x00, 0x02, 33,
			0x80, 0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00, 0x40,
		)
		_, err = NewDictionary().Decode(nil, wideWidth, 1)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid bit-packing width: 33")
	})
}

func TestDictionaryDecodeEmptyCountValidation(t *testing.T) {
	emptyEncoded := NewDictionary().Encode(nil)

	t.Run("empty_dictionary_with_zero_items_succeeds", func(t *testing.T) {
		dict := NewDictionary()
		decoded, err := dict.Decode(nil, emptyEncoded, 0)
		require.NoError(t, err)
		assert.Empty(t, decoded)
		assert.Equal(t, 0, dict.DecodedBytes())

		decoded, err = dict.DecodeWithLimit(nil, nil, 0, 1024)
		require.NoError(t, err)
		assert.Empty(t, decoded)
	})

	t.Run("empty_or_zero_count_with_nonzero_items_fails", func(t *testing.T) {
		inputs := []struct {
			name string
			src  []byte
		}{
			{name: "encoded_empty_dictionary", src: emptyEncoded},
			{name: "nil_payload", src: nil},
			{name: "single_zero_byte", src: []byte{0x00}},
			{name: "truncated_varint", src: []byte{0x80}},
		}
		for _, tc := range inputs {
			t.Run(tc.name, func(t *testing.T) {
				_, err := NewDictionary().Decode(nil, tc.src, 5)
				require.Error(t, err)
				assert.Contains(t, err.Error(), "dictionary has no unique values")

				_, err = NewDictionary().DecodeWithLimit(nil, tc.src, 5, 1024)
				require.Error(t, err)
				assert.Contains(t, err.Error(), "dictionary has no unique values")
			})
		}
	})
}

func TestDictionaryReuseWithoutReset(t *testing.T) {
	firstValues := [][]byte{[]byte("alpha"), []byte("beta"), []byte("alpha")}
	firstDict := NewDictionary()
	for _, v := range firstValues {
		require.True(t, firstDict.Add(v))
	}
	firstEncoded := firstDict.Encode(nil)

	secondValues := [][]byte{[]byte("gamma"), []byte("delta"), []byte("delta"), []byte("gamma")}
	secondDict := NewDictionary()
	for _, v := range secondValues {
		require.True(t, secondDict.Add(v))
	}
	secondEncoded := secondDict.Encode(nil)

	reused := NewDictionary()
	gotFirst, err := reused.Decode(nil, firstEncoded, uint64(len(firstValues)))
	require.NoError(t, err)
	require.Equal(t, firstValues, gotFirst)

	gotSecond, err := reused.Decode(nil, secondEncoded, uint64(len(secondValues)))
	require.NoError(t, err)
	require.Equal(t, secondValues, gotSecond)
	assert.Equal(t, len("gamma")+len("delta"), reused.DecodedBytes())

	// Reuse again with DecodeWithLimit and then an empty dictionary decode without Reset.
	gotFirstLimited, err := reused.DecodeWithLimit(nil, firstEncoded, uint64(len(firstValues)), 1024)
	require.NoError(t, err)
	require.Equal(t, firstValues, gotFirstLimited)

	// Re-encoding after Decode without Reset must not include stale d.tmp data.
	reEncoded := reused.Encode(nil)
	roundTrip, err := NewDictionary().Decode(nil, reEncoded, uint64(len(firstValues)))
	require.NoError(t, err)
	require.Equal(t, firstValues, roundTrip)

	// Decoding an empty dictionary clears previous DecodedBytes state.
	emptyOut, err := reused.Decode(nil, NewDictionary().Encode(nil), 0)
	require.NoError(t, err)
	assert.Empty(t, emptyOut)
	assert.Equal(t, 0, reused.DecodedBytes())
}

func TestDictionaryDecodeWithLimitItemsCountOverflow(t *testing.T) {
	payload := VarUint64ToBytes(nil, 1)
	payload = EncodeBytesBlock(payload, [][]byte{[]byte("a")})
	// Two RLE pairs (4 uint32s) totaling 2 rows: (index=0, run=1), (index=0, run=1).
	payload = append(payload, encodeBitPacking([]uint32{0, 1, 0, 1})...)

	// itemsCount = (1<<63)+1 would wrap itemsCount*2 to 2 if unguarded,
	// triggering a spurious row-budget failure instead of an item-count mismatch.
	for _, overflowCount := range []uint64{uint64(1) << 63, (uint64(1) << 63) + 1} {
		_, err := NewDictionary().DecodeWithLimit(nil, payload, overflowCount, 1024)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "dictionary index count exceeds row budget")
		assert.Contains(t, err.Error(), "unexpected item counts")
	}
}

func TestDecodeDictionaryValuesRejectsExcessUniqueValues(t *testing.T) {
	excessValues := make([][]byte, maxUniqueValues+1)
	for i := range excessValues {
		excessValues[i] = []byte(fmt.Sprintf("v-%03d", i))
	}
	oversized := VarUint64ToBytes(nil, uint64(len(excessValues)))
	oversized = EncodeBytesBlock(oversized, excessValues)
	_, err := DecodeDictionaryValues(oversized)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dictionary has too many unique values")

	// Exact maxUniqueValues boundary remains valid.
	dict := NewDictionary()
	expected := make([][]byte, maxUniqueValues)
	for i := range expected {
		expected[i] = []byte(fmt.Sprintf("v-%03d", i))
		require.True(t, dict.Add(expected[i]))
	}
	decoded, err := DecodeDictionaryValues(dict.Encode(nil))
	require.NoError(t, err)
	require.Equal(t, expected, decoded)
}

func TestDictionaryDecodeWithLimitZeroRowsKeepsBudget(t *testing.T) {
	header := VarUint64ToBytes(nil, 1)
	header = EncodeBytesBlock(header, [][]byte{[]byte("a")})

	// 8,388,608 packed 1-bit zeros (1 MiB) with itemsCount=0 and limit>0 must be rejected before allocation.
	oversized := append(append([]byte(nil), header...), 0x00, 0x80, 0x00, 0x00, 0x01)
	oversized = append(oversized, make([]byte, 1<<20)...)
	_, err := NewDictionary().DecodeWithLimit(nil, oversized, 0, 1024)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dictionary index count exceeds row budget")

	// A legitimate empty packed run list (length=0) with itemsCount=0 and limit>0 still succeeds.
	emptyRuns := append(append([]byte(nil), header...), 0x00, 0x00, 0x00, 0x00)
	got, err := NewDictionary().DecodeWithLimit(nil, emptyRuns, 0, 1024)
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestRunBudgetAndValidateRuns(t *testing.T) {
	assert.Equal(t, uint64(1), runBudget(0))
	assert.Equal(t, uint64(2), runBudget(1))
	assert.Equal(t, uint64(math.MaxUint64-1), runBudget(math.MaxUint64/2))
	assert.Equal(t, uint64(math.MaxUint64), runBudget(math.MaxUint64/2+1))
	assert.Equal(t, uint64(math.MaxUint64), runBudget(math.MaxUint64))

	require.NoError(t, validateRuns([]uint32{0, 2, 1, 3}, 5, 2))
	require.ErrorContains(t, validateRuns([]uint32{0}, 1, 1), "incomplete pair")
	require.ErrorContains(t, validateRuns([]uint32{2, 1}, 1, 2), "exceeds declared rows or values")
	require.ErrorContains(t, validateRuns([]uint32{0, 2, 0, 2}, 3, 1), "exceeds declared rows or values")
}

type parameter struct {
	count       int
	cardinality int
}

var pList = [3]parameter{
	{count: 1000, cardinality: 100},
	{count: 10000, cardinality: 100},
	{count: 100000, cardinality: 100},
}

func BenchmarkEncodeDictionary(b *testing.B) {
	b.ReportAllocs()
	for _, p := range pList {
		b.Run(fmt.Sprintf("size=%d_cardinality=%d", p.count, p.cardinality), func(b *testing.B) {
			values, rawSize := generateData(p.count, p.cardinality)
			dict := NewDictionary()
			for _, value := range values {
				dict.Add(value)
			}

			encoded := make([]byte, 0)
			encoded = dict.Encode(encoded)
			compressedSize := len(encoded)
			compressRatio := float64(rawSize) / float64(compressedSize)

			b.ResetTimer()
			b.ReportMetric(compressRatio, "compress_ratio")
			for i := 0; i < b.N; i++ {
				dict.Encode(encoded[:0])
			}
		})
	}
}

func BenchmarkDecodeDictionary(b *testing.B) {
	b.ReportAllocs()
	for _, p := range pList {
		b.Run(fmt.Sprintf("size=%d_cardinality=%d", p.count, p.cardinality), func(b *testing.B) {
			values, _ := generateData(p.count, p.cardinality)
			dict := NewDictionary()
			for _, value := range values {
				dict.Add(value)
			}
			encoded := make([]byte, 0)
			encoded = dict.Encode(encoded)

			b.ResetTimer()
			decoded := NewDictionary()
			for i := 0; i < b.N; i++ {
				decoded.Reset()
				_, err := decoded.Decode(values[:0], encoded, uint64(p.count))
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func generateData(count int, cardinality int) ([][]byte, int) {
	values := make([][]byte, 0)
	size := 0
	for i := 0; i < count; i++ {
		values = append(values, []byte(fmt.Sprintf("value_%d", i%cardinality)))
		size += len(values[i])
	}
	return values, size
}
