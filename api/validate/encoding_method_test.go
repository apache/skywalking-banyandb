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

package validate

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

func TestFieldSpecEncodingMethodCompatibility(t *testing.T) {
	tests := []struct {
		name     string
		json     string
		wire     []byte
		encoding int32
	}{
		{
			name:     "legacy Gorilla",
			json:     `{"name":"value","fieldType":"FIELD_TYPE_INT","encodingMethod":"ENCODING_METHOD_GORILLA","compressionMethod":"COMPRESSION_METHOD_ZSTD"}`,
			wire:     []byte{0x0a, 0x05, 'v', 'a', 'l', 'u', 'e', 0x10, 0x02, 0x18, 0x01, 0x20, 0x01},
			encoding: 1,
		},
		{
			name: "automatic encoding",
			json: `{"name":"value","fieldType":"FIELD_TYPE_INT","compressionMethod":"COMPRESSION_METHOD_ZSTD"}`,
			wire: []byte{0x0a, 0x05, 'v', 'a', 'l', 'u', 'e', 0x10, 0x02, 0x20, 0x01},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var fromJSON, fromWire databasev1.FieldSpec
			require.NoError(t, protojson.Unmarshal([]byte(tt.json), &fromJSON))
			require.NoError(t, proto.Unmarshal(tt.wire, &fromWire))
			require.NoError(t, fromJSON.Validate())
			require.NoError(t, fromWire.Validate())
			require.True(t, proto.Equal(&fromJSON, &fromWire))
			encodingField := fromJSON.ProtoReflect().Descriptor().Fields().ByName("encoding_method")
			require.Equal(t, tt.encoding, int32(fromJSON.ProtoReflect().Get(encodingField).Enum()))

			encodedWire, marshalErr := proto.Marshal(&fromJSON)
			require.NoError(t, marshalErr)
			require.Equal(t, tt.wire, encodedWire)
			encodedJSON, jsonErr := protojson.Marshal(&fromWire)
			require.NoError(t, jsonErr)
			require.JSONEq(t, tt.json, string(encodedJSON))
		})
	}
}
