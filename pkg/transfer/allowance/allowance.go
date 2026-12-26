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

// Package allowance bounds what a transfer keeps, in memory or on disk, of data whose size the
// other side decides.
package allowance

import (
	"fmt"
	"sync"
)

// Allowance is a number of bytes that is asked before something is kept or written, so that the
// limit holds at every moment and not only once everything has arrived. A nil Allowance allows
// everything. It is safe for concurrent use.
type Allowance struct {
	what  string
	limit uint64
	used  uint64
	mu    sync.Mutex
}

// New returns an allowance of limit bytes for what, which names it in the error.
func New(what string, limit uint64) *Allowance {
	return &Allowance{what: what, limit: limit}
}

// Take takes n bytes. When they do not fit it takes nothing and returns an ExceededError.
func (a *Allowance) Take(n uint64) error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if n > a.limit-a.used {
		return &ExceededError{What: a.what, Limit: a.limit}
	}
	a.used += n
	return nil
}

// Give gives back n bytes taken before, of something that is no longer kept.
func (a *Allowance) Give(n uint64) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.used -= min(n, a.used)
}

// Used is how many bytes are taken now.
func (a *Allowance) Used() uint64 {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.used
}

// ExceededError says that an allowance is used up.
type ExceededError struct {
	What  string
	Limit uint64
}

func (e *ExceededError) Error() string {
	return fmt.Sprintf("%s: over the limit of %d bytes; use a narrower time range", e.What, e.Limit)
}
