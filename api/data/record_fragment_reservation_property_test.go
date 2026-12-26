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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// TestFragmentValidatorReservationInvariantAcrossOperations drives many pseudo-random start, complete and close
// sequences and checks the rule on every step: the reservation always covers the active records, never shrinks while a
// record is active, and returns to zero exactly when no record is active or the validator is closed.
func TestFragmentValidatorReservationInvariantAcrossOperations(t *testing.T) {
	for seed := uint64(1); seed <= 40; seed++ {
		lease := &reservationLease{}
		ctx := query.WithBudgetLease(t.Context(), lease)
		const maxActive = 64
		v, err := NewFragmentValidator(ctx, FragmentValidatorConfig{MaxActiveRecords: maxActive, MaxDataBytes: 8})
		require.NoError(t, err)
		state := seed * 0x9E3779B97F4A7C15
		next := func(n uint64) uint64 {
			state = state*6364136223846793005 + 1442695040888963407
			return (state >> 33) % n
		}
		var open []uint64
		var nextID uint64 = 1
		prev := uint64(0)
		for step := 0; step < 2000; step++ {
			switch {
			case len(open) < maxActive && (len(open) == 0 || next(100) < 55):
				_, acceptErr := v.Accept(ctx, RecordFragment{RecordID: nextID, Kind: RecordKindControl, Data: []byte{1}})
				require.NoError(t, acceptErr)
				open = append(open, nextID)
				nextID++
			default:
				i := int(next(uint64(len(open))))
				id := open[i]
				open = append(open[:i], open[i+1:]...)
				done, acceptErr := v.Accept(ctx, RecordFragment{RecordID: id, Kind: RecordKindControl, ByteOffset: 1, Data: []byte{1}, IsLast: true, TotalBytes: 2})
				require.NoError(t, acceptErr)
				require.True(t, done)
			}
			used := lease.Used()
			require.Equal(t, len(open), v.ActiveRecords())
			require.GreaterOrEqual(t, used, uint64(len(open))*activeRecordStateBytes, "seed %d step %d", seed, step)
			if len(open) == 0 {
				require.Zero(t, used, "seed %d step %d", seed, step)
			} else if prev != 0 && len(open) > 0 {
				// While records stay active the reservation only grows; completions never refund storage.
				require.GreaterOrEqual(t, used, prev, "seed %d step %d", seed, step)
			}
			prev = used
			if len(open) == 0 {
				prev = 0
			}
		}
		v.Close()
		require.Zero(t, lease.Used())
	}
}
