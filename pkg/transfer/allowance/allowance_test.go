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

package allowance

import (
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAllowance(t *testing.T) {
	a := New("the plan", 10)
	require.NoError(t, a.Take(4))
	require.NoError(t, a.Take(6), "exactly the limit fits")
	require.NoError(t, a.Take(0))

	var exceeded *ExceededError
	require.ErrorAs(t, a.Take(1), &exceeded)
	require.EqualError(t, exceeded, "the plan: over the limit of 10 bytes; use a narrower time range")
	require.Equal(t, uint64(10), a.Used())

	a.Give(6)
	require.Error(t, a.Take(7))
	require.Equal(t, uint64(4), a.Used(), "what does not fit takes nothing")
	require.Error(t, a.Take(math.MaxUint64), "no overflow")
	require.NoError(t, a.Take(6))
	a.Give(100)
	require.Zero(t, a.Used())
}

func TestAllowance_NilAllowsEverything(t *testing.T) {
	var a *Allowance
	require.NoError(t, a.Take(math.MaxUint64))
	a.Give(1)
	require.Zero(t, a.Used())
}

func TestAllowance_ConcurrentTakesNeverPassTheLimit(t *testing.T) {
	a := New("x", 100)
	var wg sync.WaitGroup
	var mu sync.Mutex
	taken := 0
	for range 50 {
		wg.Add(1)
		//panicdiag:allow-rawgo test goroutine
		go func() {
			defer wg.Done()
			if a.Take(3) == nil {
				mu.Lock()
				taken++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	require.Equal(t, 33, taken)
	require.Equal(t, uint64(99), a.Used())
}
