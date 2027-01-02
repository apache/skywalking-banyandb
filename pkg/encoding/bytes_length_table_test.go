// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package encoding_test

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
)

// The length table of a block has an entry for each item, so a table that expands beyond that is refused before it is
// decompressed.
func TestBlockDecodersBoundTheLengthTableByTheItemCount(t *testing.T) {
	// A table of 16 MiB of one-byte lengths, in a block that is said to have one item.
	compressed := zstd.Compress(nil, make([]byte, 1+16<<20), 1)
	block := []byte{1}
	block = encoding.VarUint64ToBytes(block, uint64(len(compressed)))
	block = append(block, compressed...)
	block = append(block, 0, 0)
	newDecoder := func() *encoding.BytesBlockDecoder {
		decoder := &encoding.BytesBlockDecoder{}
		decoder.SetMaxBytes(64 << 20)
		return decoder
	}
	for name, decode := range map[string]func() error{
		"Decode": func() error {
			_, err := newDecoder().Decode(nil, block, 1)
			return err
		},
		"DecodeWithTail": func() error {
			_, _, err := newDecoder().DecodeWithTail(nil, block, 1)
			return err
		},
		"Dictionary": func() error {
			src := append(encoding.VarUint64ToBytes(nil, 1), block...)
			_, err := encoding.NewDictionary().DecodeWith(newDecoder(), nil, src, 1)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			err := decode()
			runtime.ReadMemStats(&after)
			require.Error(t, err)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "the length table was decompressed before it was refused")
		})
	}
}
