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

package v1

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

func TestFieldFlagEncodingMethodCompatibility(t *testing.T) {
	tests := []struct {
		name     string
		json     string
		flags    []byte
		encoding int32
	}{
		{
			name:     "legacy Gorilla",
			json:     `{"encodingMethod":"ENCODING_METHOD_GORILLA","compressionMethod":"COMPRESSION_METHOD_ZSTD"}`,
			flags:    []byte{0x11, 0x80, 0x00, 0x00, 0x00, 0x3b, 0x9a, 0xca, 0x00},
			encoding: 1,
		},
		{
			name:  "automatic encoding",
			json:  `{"compressionMethod":"COMPRESSION_METHOD_ZSTD"}`,
			flags: []byte{0x01, 0x80, 0x00, 0x00, 0x00, 0x3b, 0x9a, 0xca, 0x00},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var field databasev1.FieldSpec
			require.NoError(t, protojson.Unmarshal([]byte(tt.json), &field))
			require.Equal(t, tt.flags, EncoderFieldFlag(&field, time.Second))
			restored, interval, decodeErr := DecodeFieldFlag(tt.flags)
			require.NoError(t, decodeErr)
			require.Equal(t, time.Second, interval)
			require.Equal(t, databasev1.CompressionMethod_COMPRESSION_METHOD_ZSTD, restored.GetCompressionMethod())
			encodingField := restored.ProtoReflect().Descriptor().Fields().ByName("encoding_method")
			require.Equal(t, tt.encoding, int32(restored.ProtoReflect().Get(encodingField).Enum()))
			require.Equal(t, tt.flags, EncoderFieldFlag(restored, interval))
		})
	}
}
