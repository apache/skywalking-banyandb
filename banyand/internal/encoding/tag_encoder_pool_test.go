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
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/pool"
)

func TestNumericScratchBorrowDropsOversizedBacking(t *testing.T) {
	t.Run("integer", func(t *testing.T) {
		previous := int64SlicePool
		int64SlicePool = &pool.Synced[*[]int64]{}
		int64SlicePool.New = func() any { values := make([]int64, 1<<16); return &values }
		defer func() { int64SlicePool = previous }()
		values := generateInt64Slice(3000)
		require.Len(t, *values, 3000)
		require.LessOrEqual(t, cap(*values), 3000, "a prior large query's scratch must fit this decode's reservation")
		releaseInt64Slice(values)
	})
	t.Run("float", func(t *testing.T) {
		previous := float64SlicePool
		float64SlicePool = &pool.Synced[*[]float64]{}
		float64SlicePool.New = func() any { values := make([]float64, 1<<16); return &values }
		defer func() { float64SlicePool = previous }()
		values := generateFloat64Slice(3000)
		require.Len(t, *values, 3000)
		require.LessOrEqual(t, cap(*values), 3000, "a prior large query's scratch must fit this decode's reservation")
		releaseFloat64Slice(values)
	})
}

func TestReleasedDictionaryClearsBorrowedPayload(t *testing.T) {
	dictionary := generateDictionary()
	payload := make([]byte, 1<<20)
	payload[0] = 42
	require.True(t, dictionary.Add(payload))
	releaseDictionary(dictionary)
	// The dictionary is defined in pkg/encoding; inspect its backing references
	// without exposing a production API just for the cross-package pool contract.
	values := reflect.ValueOf(dictionary).Elem().FieldByName("values")
	backing := values.Slice(0, values.Cap())
	for i := 0; i < backing.Len(); i++ {
		require.True(t, backing.Index(i).IsNil(), "released dictionary retains payload at slot%d", i)
	}
	require.Equal(t, byte(42), payload[0], "release must clear references, not caller-owned bytes")
}
