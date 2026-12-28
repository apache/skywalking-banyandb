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

package trace

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/encoding"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestSpanStreamRowBytesCoverExpandedArrayTags prices a string-array cell of 65536 empty elements, which converts into 65536
// Go strings of at least a 16-byte header each, and requires the reservation to cover that expansion.
func TestSpanStreamRowBytesCoverExpandedArrayTags(t *testing.T) {
	const elements = 65536
	var encoded []byte
	for i := 0; i < elements; i++ {
		encoded = encoding.MarshalVarArray(encoded, nil)
	}
	s := &spanStream{
		opts:    model.TraceSpanQueryOptions{ExcludeSpan: true, Tags: []string{"arr"}},
		decoded: &block{spanIDs: []string{"s"}},
	}
	column := &tag{name: "arr", valueType: pbv1.ValueTypeStrArr, values: [][]byte{encoded}}
	require.GreaterOrEqual(t, s.rowBytes(0, []*tag{column}), uint64(elements*16))
}
