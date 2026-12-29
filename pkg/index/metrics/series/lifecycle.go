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

// Package series owns the lifecycle of exported metric series that several
// owners may share: which recorders are still allowed to write, and when the
// last owner of a label set removes it.
//
// It carries no instruments, so any engine (the native index owners, the trace
// secondary index) can report through its own typed recorder and still get the
// same close, reopen and late-callback behavior.
package series

import (
	"strings"
	"sync"
)

// Lifecycle tracks, per label set, an epoch and the number of open owners.
type Lifecycle struct {
	epochs map[string]uint64
	owners map[string]int
	mu     sync.RWMutex
}

// NewLifecycle creates an empty Lifecycle.
func NewLifecycle() *Lifecycle {
	return &Lifecycle{epochs: make(map[string]uint64), owners: make(map[string]int)}
}

// Binding is one recorder's handle on a label set. Its writes stop being
// applied once the label set is deleted, so a late event cannot recreate a
// series or drive a shared gauge negative.
type Binding struct {
	life   *Lifecycle
	key    string
	labels []string
	epoch  uint64
}

func key(labelValues []string) string { return strings.Join(labelValues, "\x00") }

// Bind registers an owner of labelValues. The last owner to Release removes
// the series.
func (l *Lifecycle) Bind(labelValues ...string) *Binding {
	b := &Binding{life: l, key: key(labelValues), labels: append([]string(nil), labelValues...)}
	l.mu.Lock()
	b.epoch = l.epochs[b.key]
	l.owners[b.key]++
	l.mu.Unlock()
	return b
}

// Observe returns a Binding that does not own the label set: it is silenced by
// a delete but never keeps the series alive or removes it.
func (l *Lifecycle) Observe(labelValues ...string) *Binding {
	b := &Binding{life: l, key: key(labelValues), labels: append([]string(nil), labelValues...)}
	l.mu.RLock()
	b.epoch = l.epochs[b.key]
	l.mu.RUnlock()
	return b
}

// Labels returns the label values the binding writes to. Callers must not modify them.
func (b *Binding) Labels() []string { return b.labels }

// Apply runs update unless the label set was deleted since Bind. The read lock
// is held while update runs, so a delete cannot interleave with it.
func (b *Binding) Apply(update func()) {
	b.life.mu.RLock()
	defer b.life.mu.RUnlock()
	if b.life.epochs[b.key] != b.epoch {
		return
	}
	update()
}

// Release gives up one ownership. The last owner of the label set calls remove
// with its values and silences every earlier binding. Releasing a binding whose
// label set was already deleted does nothing.
func (b *Binding) Release(remove func(labelValues []string)) {
	b.life.mu.Lock()
	defer b.life.mu.Unlock()
	if b.life.epochs[b.key] != b.epoch {
		return
	}
	b.life.owners[b.key]--
	if b.life.owners[b.key] <= 0 {
		b.life.deleteLocked(b.key, b.labels, remove)
	}
}

// Delete removes a label set regardless of its owners and silences every
// binding made before.
func (l *Lifecycle) Delete(labelValues []string, remove func(labelValues []string)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.deleteLocked(key(labelValues), labelValues, remove)
}

func (l *Lifecycle) deleteLocked(k string, labelValues []string, remove func([]string)) {
	l.epochs[k]++
	delete(l.owners, k)
	remove(labelValues)
}
