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
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestXOR(t *testing.T) {
	var buf bytes.Buffer
	bitWriter := NewWriter()
	bitWriter.Reset(&buf)
	e := NewXOREncoder(bitWriter)
	e.Write(uint64(76))
	e.Write(uint64(50))
	e.Write(uint64(50))
	e.Write(uint64(999999999))
	e.Write(uint64(100))

	bitWriter.Flush()
	data := buf.Bytes()

	reader := NewReader(bytes.NewReader(data))
	d := NewXORDecoder(reader)
	a := assert.New(t)
	verify(d, a, uint64(76))
	verify(d, a, uint64(50))
	verify(d, a, uint64(50))
	verify(d, a, uint64(999999999))
	verify(d, a, uint64(100))
}

func verify(d *XORDecoder, a *assert.Assertions, except uint64) {
	a.True(d.Next())
	if d.Err() != nil && !errors.Is(d.Err(), io.EOF) {
		a.Fail("error: %v", d.Err())
	}
	a.Equal(except, d.Value())
}

func TestXORBoundaryAndCompression(t *testing.T) {
	values := []uint64{
		0,
		1,
		1,
		2,
		3,
		1 << 63,
		math.MaxUint64,
		math.MaxUint64 - 1,
		0,
		0x00ff00ff00ff00ff,
		0x00ff00ff00ff00fe,
	}

	var buf bytes.Buffer
	bw := NewWriter()
	bw.Reset(&buf)
	enc := NewXOREncoder(bw)
	for _, v := range values {
		enc.Write(v)
	}
	bw.Flush()

	require.Less(t, buf.Len(), len(values)*8, "gorilla XOR encoder must actually compress deltas")

	dec := NewXORDecoder(NewReader(bytes.NewReader(buf.Bytes())))
	for i, want := range values {
		require.True(t, dec.Next(), "index %d", i)
		require.NoError(t, dec.Err(), "index %d", i)
		require.Equal(t, want, dec.Value(), "index %d", i)
	}
}

func TestXORDecoderCorruptedBlockBounds(t *testing.T) {
	cases := []struct {
		name     string
		leading  uint64
		rawBlock uint64 // decoded blockSize = rawBlock + 1
	}{
		{name: "leading_50_block_30_underflows", leading: 50, rawBlock: 29},
		{name: "leading_63_block_2_underflows", leading: 63, rawBlock: 1},
		{name: "leading_63_block_64_max_underflow", leading: 63, rawBlock: 63},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			bw := NewWriter()
			bw.Reset(&buf)
			bw.WriteBits(42, 64)                       // first value
			bw.WriteBits(ctrlBitsContainMeaningful, 2) // ctrl = 11
			bw.WriteBits(tc.leading, 6)
			bw.WriteBits(tc.rawBlock, 6)
			bw.WriteBits(0xdeadbeef, 32) // trailing payload bits
			bw.Flush()

			dec := NewXORDecoder(NewReader(bytes.NewReader(buf.Bytes())))
			require.True(t, dec.Next())
			require.Equal(t, uint64(42), dec.Value())

			require.False(t, dec.Next(), "corrupted block must fail instead of underflowing uint64")
			require.ErrorContains(t, dec.Err(), "corrupted xor block")
		})
	}
}

func TestXORDecoderResetClearsError(t *testing.T) {
	var bad bytes.Buffer
	bw := NewWriter()
	bw.Reset(&bad)
	bw.WriteBits(7, 64)
	bw.WriteBits(ctrlBitsContainMeaningful, 2)
	bw.WriteBits(50, 6)
	bw.WriteBits(29, 6)
	bw.Flush()

	dec := NewXORDecoder(NewReader(bytes.NewReader(bad.Bytes())))
	require.True(t, dec.Next())
	require.False(t, dec.Next())
	require.Error(t, dec.Err())

	var good bytes.Buffer
	bw.Reset(&good)
	enc := NewXOREncoder(bw)
	enc.Write(100)
	enc.Write(105)
	bw.Flush()

	dec.br = NewReader(bytes.NewReader(good.Bytes()))
	dec.Reset()
	require.NoError(t, dec.Err())
	require.True(t, dec.Next())
	require.Equal(t, uint64(100), dec.Value())
	require.True(t, dec.Next())
	require.Equal(t, uint64(105), dec.Value())
	require.NoError(t, dec.Err())
}

func FuzzXORRoundTrip(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, raw []byte) {
		count := len(raw) / 8
		if count == 0 {
			return
		}
		vals := make([]uint64, count)
		for i := range count {
			vals[i] = binary.BigEndian.Uint64(raw[i*8 : (i+1)*8])
		}

		var buf bytes.Buffer
		bw := NewWriter()
		bw.Reset(&buf)
		enc := NewXOREncoder(bw)
		for _, v := range vals {
			enc.Write(v)
		}
		bw.Flush()

		dec := NewXORDecoder(NewReader(bytes.NewReader(buf.Bytes())))
		for i, want := range vals {
			require.True(t, dec.Next(), "index %d", i)
			require.NoError(t, dec.Err(), "index %d", i)
			require.Equal(t, want, dec.Value(), "index %d", i)
		}
	})
}

func FuzzXORDecoderMalformed(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff})

	f.Fuzz(func(t *testing.T, raw []byte) {
		dec := NewXORDecoder(NewReader(bytes.NewReader(raw)))
		maxSteps := len(raw)*8 + 16
		for range maxSteps {
			if !dec.Next() {
				break
			}
			if dec.leading+dec.trailing > 64 {
				t.Fatalf("invariant violated: leading=%d trailing=%d", dec.leading, dec.trailing)
			}
		}
	})
}
