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

package sidx

import (
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

// A snapshot retains its descriptor and its array of part references at the capacity of the array, not its length.
func TestSnapshotRetainedBytesFollowsTheCapacity(t *testing.T) {
	const pointerBytes = uint64(unsafe.Sizeof(uintptr(0)))
	retained := func(length, capacity int) uint64 {
		return (&Snapshot{parts: make([]*partWrapper, length, capacity)}).RetainedBytes()
	}
	descriptor := uint64(unsafe.Sizeof(Snapshot{}))
	require.Equal(t, descriptor, retained(0, 0))
	require.Equal(t, descriptor+64*pointerBytes, retained(0, 64), "spare capacity is retained")
	require.Equal(t, descriptor+64*pointerBytes, retained(64, 64))
}
