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

package property

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/api/validate"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
)

func TestMeasureEncodingMethodPropertyCompatibility(t *testing.T) {
	tests := []struct {
		name   string
		source string
	}{
		{
			name: "legacy Gorilla",
			source: `{
    "metadata":{"name":"cpu","group":"metrics"},
    "tagFamilies":[{"name":"default","tags":[{"name":"service","type":"TAG_TYPE_STRING"}]}],
    "entity":{"tagNames":["service"]},
    "fields":[{"name":"value","fieldType":"FIELD_TYPE_INT","encodingMethod":"ENCODING_METHOD_GORILLA","compressionMethod":"COMPRESSION_METHOD_ZSTD"}]
   }`,
		},
		{
			name: "automatic encoding",
			source: `{
    "metadata":{"name":"cpu","group":"metrics"},
    "tagFamilies":[{"name":"default","tags":[{"name":"service","type":"TAG_TYPE_STRING"}]}],
    "entity":{"tagNames":["service"]},
    "fields":[{"name":"value","fieldType":"FIELD_TYPE_INT","compressionMethod":"COMPRESSION_METHOD_ZSTD"}]
   }`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var original databasev1.Measure
			require.NoError(t, protojson.Unmarshal([]byte(tt.source), &original))
			require.NoError(t, original.Validate())
			require.NoError(t, validate.Measure(&original))
			stored, conversionErr := SchemaToProperty(schema.KindMeasure, &original)
			require.NoError(t, conversionErr)
			require.JSONEq(t, tt.source, ParseTags(stored.GetTags()).Source)

			// Existing metadata contains JSON written before the field was deprecated.
			for _, tag := range stored.GetTags() {
				if tag.GetKey() == TagKeySource {
					tag.GetValue().GetStr().Value = tt.source
				}
			}
			loaded, loadErr := ToSchema(schema.KindMeasure, stored)
			require.NoError(t, loadErr)
			restored, ok := loaded.Spec.(*databasev1.Measure)
			require.True(t, ok)
			require.True(t, proto.Equal(&original, restored))
			require.NoError(t, restored.Validate())
			require.NoError(t, validate.Measure(restored))
			rewritten, rewriteErr := SchemaToProperty(schema.KindMeasure, restored)
			require.NoError(t, rewriteErr)
			require.JSONEq(t, tt.source, ParseTags(rewritten.GetTags()).Source)
		})
	}
}
