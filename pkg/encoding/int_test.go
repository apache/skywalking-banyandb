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
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/encoding"
)

func TestUint16ToBytes(t *testing.T) {
	testCases := []struct {
		name string
		v    uint16
	}{
		{
			name: "Zero",
			v:    0,
		},
		{
			name: "PositiveSmall",
			v:    12345,
		},
		{
			name: "PositiveLarge",
			v:    54321,
		},
		{
			name: "MaxUint16",
			v:    65535,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dst := make([]byte, 0)
			encoded := encoding.Uint16ToBytes(dst, tc.v)

			// Check that the encoded bytes can be decoded back to the original uint16
			decoded := encoding.BytesToUint16(encoded)
			require.Equal(t, tc.v, decoded, "Decoded uint16 should be equal to the original uint16")
		})
	}
}

func TestUint32ToBytes(t *testing.T) {
	testCases := []struct {
		name string
		v    uint32
	}{
		{
			name: "Zero",
			v:    0,
		},
		{
			name: "PositiveSmall",
			v:    123456789,
		},
		{
			name: "PositiveLarge",
			v:    987654321,
		},
		{
			name: "MaxUint32",
			v:    4294967295,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dst := make([]byte, 0)
			encoded := encoding.Uint32ToBytes(dst, tc.v)

			// Check that the encoded bytes can be decoded back to the original uint32
			decoded := encoding.BytesToUint32(encoded)
			require.Equal(t, tc.v, decoded, "Decoded uint32 should be equal to the original uint32")
		})
	}
}

func TestUint64ToBytes(t *testing.T) {
	testCases := []struct {
		name string
		v    uint64
	}{
		{
			name: "Zero",
			v:    0,
		},
		{
			name: "PositiveSmall",
			v:    1234567890123456789,
		},
		{
			name: "PositiveLarge",
			v:    9876543210987654321,
		},
		{
			name: "MaxUint64",
			v:    18446744073709551615,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dst := make([]byte, 0)
			encoded := encoding.Uint64ToBytes(dst, tc.v)

			// Check that the encoded bytes can be decoded back to the original uint64
			decoded := encoding.BytesToUint64(encoded)
			require.Equal(t, tc.v, decoded, "Decoded uint64 should be equal to the original uint64")
		})
	}
}

func TestInt64ToBytes(t *testing.T) {
	testCases := []struct {
		name string
		v    int64
	}{
		{
			name: "Zero",
			v:    0,
		},
		{
			name: "Positive",
			v:    1234567890,
		},
		{
			name: "Negative",
			v:    -1234567890,
		},
		{
			name: "MaxInt64",
			v:    9223372036854775807,
		},
		{
			name: "MinInt64",
			v:    -9223372036854775808,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dst := make([]byte, 0)
			encoded := encoding.Int64ToBytes(dst, tc.v)

			// Check that the encoded bytes can be decoded back to the original int64
			decoded := encoding.BytesToInt64(encoded)
			require.Equal(t, tc.v, decoded, "Decoded int64 should be equal to the original int64")
		})
	}
}

func TestBytesToVarInt64List(t *testing.T) {
	testCases := []struct {
		name string
		v    []int64
	}{
		{
			name: "Zero",
			v:    []int64{0},
		},
		{
			name: "Positive",
			v:    []int64{1234567890},
		},
		{
			name: "Negative",
			v:    []int64{-1234567890},
		},
		{
			name: "MultipleValues",
			v:    []int64{0, 1234567890, -1234567890, 9223372036854775807, -9223372036854775808},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dst := make([]byte, 0)
			dst = encoding.VarInt64ListToBytes(dst, tc.v)

			decoded := make([]int64, len(tc.v))
			dst, err := encoding.BytesToVarInt64List(decoded, dst)
			require.NoError(t, err, "BytesToVarInt64s should not return an error")
			require.Len(t, dst, 0, "BytesToVarInt64s should consume all bytes")
			require.Equal(t, tc.v, decoded, "Decoded int64s should be equal to the original int64s")
		})
	}
}

func TestVarintListTenthByte(t *testing.T) {
	// Put the ten-byte value between two other values to check that the
	// length limit starts at each value and the next value is left unread.
	src := binary.AppendUvarint([]byte{2}, math.MaxUint64)
	src = append(src, 42)
	for last := range 256 {
		src[binary.MaxVarintLen64] = byte(last)
		want, n := binary.Uvarint(src[1:])
		var unsigned [2]uint64
		var signed [2]int64
		utail, uerr := encoding.BytesToVarUint64s(unsigned[:], src)
		itail, ierr := encoding.BytesToVarInt64List(signed[:], src)
		if n < 0 {
			require.Error(t, uerr, "unsigned, tenth byte %#x", last)
			require.Error(t, ierr, "signed, tenth byte %#x", last)
			continue
		}
		require.NoError(t, uerr)
		require.NoError(t, ierr)
		wantSigned, _ := binary.Varint(src[1:])
		require.Equal(t, [2]uint64{2, want}, unsigned)
		require.Equal(t, [2]int64{1, wantSigned}, signed)
		require.Equal(t, []byte{42}, utail)
		require.Equal(t, []byte{42}, itail)
	}
}

func TestBytesToVarUint64List(t *testing.T) {
	testCases := []struct {
		name string
		v    []uint64
	}{
		{
			name: "Zero",
			v:    []uint64{0},
		},
		{
			name: "PositiveSmall",
			v:    []uint64{1234567890123456789},
		},
		{
			name: "PositiveLarge",
			v:    []uint64{9876543210987654321},
		},
		{
			name: "MaxUint64",
			v:    []uint64{18446744073709551615},
		},
		{
			name: "MultipleValues",
			v:    []uint64{0, 1234567890123456789, 9876543210987654321, 18446744073709551615},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dst := make([]byte, 0)
			dst = encoding.VarUint64sToBytes(dst, tc.v)

			decoded := make([]uint64, len(tc.v))
			dst, err := encoding.BytesToVarUint64s(decoded, dst)
			require.NoError(t, err, "BytesToVarUint64s should not return an error")
			require.Len(t, dst, 0, "BytesToVarUint64s should consume all bytes")
			require.Equal(t, tc.v, decoded, "Decoded uint64s should be equal to the original uint64s")
		})
	}
}
