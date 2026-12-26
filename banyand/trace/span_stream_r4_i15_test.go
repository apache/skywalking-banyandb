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
	"unsafe"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestSpanStreamRowBytesCoverCellObjectsPointerAndColumnHeader prices a one-byte string cell of a single-row batch. Converting
// it allocates a TagValue, its oneof wrapper and a Str, the column slice holds a pointer to the value, and the batch holds the
// slice header of the column in its outer Columns slice, which a one-row batch cannot share with other rows.
func TestSpanStreamRowBytesCoverCellObjectsPointerAndColumnHeader(t *testing.T) {
	s := &spanStream{
		opts:    model.TraceSpanQueryOptions{ExcludeSpan: true, Tags: []string{"svc"}},
		decoded: &block{spanIDs: []string{"s"}},
	}
	column := &tag{name: "svc", valueType: pbv1.ValueTypeStr, values: [][]byte{[]byte("x")}}
	withoutCell := s.rowBytes(0, nil)
	withCell := s.rowBytes(0, []*tag{column})
	objects := uint64(unsafe.Sizeof(modelv1.TagValue{}) + unsafe.Sizeof(modelv1.TagValue_Str{}) + unsafe.Sizeof(modelv1.Str{}))
	pointer := uint64(unsafe.Sizeof((*modelv1.TagValue)(nil)))
	columnHeader := uint64(unsafe.Sizeof([]*modelv1.TagValue(nil)))
	require.GreaterOrEqual(t, withCell-withoutCell, objects+pointer+columnHeader+1)
}
