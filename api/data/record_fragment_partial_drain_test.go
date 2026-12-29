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

package data

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// TestFragmentValidatorPartialDrainKeepsStorageReserved checks the R2 contract when all but one record complete: the
// grown backing storage of the active record state is either still covered by the reservation or has been released.
func TestFragmentValidatorPartialDrainKeepsStorageReserved(t *testing.T) {
	const records = 1 << 20
	const slack = 4 << 20
	lease := &reservationLease{}
	ctx := query.WithBudgetLease(t.Context(), lease)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	v, err := NewFragmentValidator(ctx, FragmentValidatorConfig{MaxActiveRecords: records, MaxDataBytes: 8})
	require.NoError(t, err)
	data := []byte{1}
	for id := uint64(1); id <= records; id++ {
		_, err = v.Accept(ctx, RecordFragment{RecordID: id, Kind: RecordKindControl, Data: data})
		require.NoError(t, err)
	}
	// Complete every record except the last one.
	for id := uint64(1); id < records; id++ {
		done, acceptErr := v.Accept(ctx, RecordFragment{RecordID: id, Kind: RecordKindControl, ByteOffset: 1, Data: data, IsLast: true, TotalBytes: 2})
		require.NoError(t, acceptErr)
		require.True(t, done)
	}
	require.Equal(t, 1, v.ActiveRecords())

	runtime.GC()
	runtime.ReadMemStats(&after)
	retained := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	reserved := int64(lease.Used())
	require.LessOrEqual(t, retained, reserved+int64(slack),
		"validator retains %d bytes of heap but only %d bytes remain reserved", retained, reserved)
	runtime.KeepAlive(v)
	v.Close()
	require.Zero(t, lease.Used())
}
