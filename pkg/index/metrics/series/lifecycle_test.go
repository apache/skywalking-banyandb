// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package series

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLastOwnerRemovesTheSeriesAndSilencesEveryBinding(t *testing.T) {
	life := NewLifecycle()
	first, second := life.Bind("a"), life.Bind("a")
	removed := 0
	remove := func([]string) { removed++ }

	first.Release(remove)
	require.Zero(t, removed, "a sibling still owns the series")
	applied := false
	second.Apply(func() { applied = true })
	require.True(t, applied)

	second.Release(remove)
	require.Equal(t, 1, removed)
	second.Apply(func() { t.Fatal("a released label set must stay silent") })
	first.Apply(func() { t.Fatal("an earlier binding must be silenced too") })

	// Releasing again, or after a delete, removes nothing.
	second.Release(remove)
	require.Equal(t, 1, removed)
}

func TestReopenedLabelSetIsLiveAgainWhileOldBindingsStayInert(t *testing.T) {
	life := NewLifecycle()
	old := life.Bind("a")
	old.Release(func([]string) {})
	reopened := life.Bind("a")
	applied := false
	reopened.Apply(func() { applied = true })
	require.True(t, applied)
	old.Apply(func() { t.Fatal("a binding from before the delete must stay inert") })
}

func TestDeleteSilencesObservers(t *testing.T) {
	life := NewLifecycle()
	observer := life.Observe("a")
	applied := false
	observer.Apply(func() { applied = true })
	require.True(t, applied)
	life.Delete([]string{"a"}, func([]string) {})
	observer.Apply(func() { t.Fatal("delete must silence observers") })
}

func TestConcurrentApplyAndRelease(_ *testing.T) {
	life := NewLifecycle()
	binding := life.Bind("a")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				binding.Apply(func() {})
			}
		}()
	}
	binding.Release(func([]string) {})
	wg.Wait()
}
