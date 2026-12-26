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

// TestFragmentValidatorCompletionReleasesOrReservesStorage checks the R2 contract on the completion path: once every
// reservation has been returned to the budget, the validator must not keep the grown backing storage of its active
// record state. Either the storage stays reserved (lease still charged) or it is released.
func TestFragmentValidatorCompletionReleasesOrReservesStorage(t *testing.T) {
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
	require.Equal(t, records, v.ActiveRecords())
	for id := uint64(1); id <= records; id++ {
		done, acceptErr := v.Accept(ctx, RecordFragment{RecordID: id, Kind: RecordKindControl, ByteOffset: 1, Data: data, IsLast: true, TotalBytes: 2})
		require.NoError(t, acceptErr)
		require.True(t, done)
	}
	require.NoError(t, v.Finish())
	require.Zero(t, v.ActiveRecords())

	runtime.GC()
	runtime.ReadMemStats(&after)
	retained := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if lease.Used() == 0 {
		require.LessOrEqual(t, retained, int64(slack),
			"all reservations were refunded but the validator still retains %d bytes of backing storage", retained)
	}
	runtime.KeepAlive(v)
	v.Close()
	require.Zero(t, lease.Used())
}
