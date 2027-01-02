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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	pkgbytes "github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

// A column that is stored as a dictionary is decoded through the reservation of the decoder, and takes its distinct values
// from the decoder's bound once.
func TestDecodeTagValuesReservesADictionary(t *testing.T) {
	first, second := bytes.Repeat([]byte("a"), 3000), bytes.Repeat([]byte("b"), 2000)
	values := [][]byte{first, second, first, first, second}
	encoded := &pkgbytes.Buffer{}
	encodeType, err := EncodeTagValues(encoded, values, pbv1.ValueTypeStr)
	require.NoError(t, err)
	require.Equal(t, encoding.EncodeTypeDictionary, encodeType)
	input := func() *pkgbytes.Buffer { return &pkgbytes.Buffer{Buf: bytes.Clone(encoded.Buf)} }

	t.Run("reserved and taken from the bound", func(t *testing.T) {
		var reserved []int
		decoder := &encoding.BytesBlockDecoder{}
		decoder.SetMaxBytes(1 << 20)
		decoder.SetReserve(func(payload int) error {
			reserved = append(reserved, payload)
			return nil
		})
		decoded, err := DecodeTagValues(nil, decoder, input(), pbv1.ValueTypeStr, len(values))
		require.NoError(t, err)
		require.Equal(t, values, decoded)
		require.Equal(t, []int{len(first) + len(second)}, reserved)
		require.Equal(t, 1<<20-len(first)-len(second), decoder.MaxBytes())
	})

	t.Run("refused", func(t *testing.T) {
		decoder := &encoding.BytesBlockDecoder{}
		decoder.SetReserve(func(int) error { return errors.New("no room for the dictionary") })
		// The decode of a column panics on what stops it, as the readers of a block expect.
		defer func() {
			require.Contains(t, recover(), "no room for the dictionary")
		}()
		_, err := DecodeTagValues(nil, decoder, input(), pbv1.ValueTypeStr, len(values))
		require.Fail(t, "the refused reservation did not stop the decode", "%v", err)
	})
}
