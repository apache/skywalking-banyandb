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

package query

import (
	"context"
	"sync"
	"time"
)

type scanClockKey struct{}

// ScanClock measures the time a streamed scan works, leaving out the time it waits for its
// consumer. The timeouts of WithScanTimeout under its context stand still while it is paused.
type ScanClock struct {
	timeouts map[*scanTimeout]struct{}
	mu       sync.Mutex
	paused   bool
	expired  bool
}

type scanTimeout struct {
	started   time.Time
	timer     *time.Timer
	remaining time.Duration
}

// WithScanClock returns a context whose scan timeouts follow the returned clock.
func WithScanClock(ctx context.Context) (context.Context, *ScanClock) {
	clock := &ScanClock{timeouts: make(map[*scanTimeout]struct{})}
	return context.WithValue(ctx, scanClockKey{}, clock), clock
}

// WithScanTimeout bounds a scan. Without a clock in ctx it is context.WithTimeout. With one, only
// the time the clock runs counts, the context is canceled on expiry, and Expired tells why.
func WithScanTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	clock, ok := ctx.Value(scanClockKey{}).(*ScanClock)
	if !ok {
		return context.WithTimeout(ctx, timeout)
	}
	scanCtx, cancel := context.WithCancel(ctx)
	st := &scanTimeout{remaining: timeout, started: time.Now()}
	clock.mu.Lock()
	defer clock.mu.Unlock()
	st.timer = time.AfterFunc(timeout, func() {
		clock.mu.Lock()
		_, active := clock.timeouts[st]
		expired := active && !clock.paused
		if expired {
			clock.expired = true
		}
		clock.mu.Unlock()
		if expired {
			cancel()
		}
	})
	clock.timeouts[st] = struct{}{}
	if clock.paused {
		st.timer.Stop()
	}
	return scanCtx, func() {
		clock.mu.Lock()
		st.timer.Stop()
		delete(clock.timeouts, st)
		clock.mu.Unlock()
		cancel()
	}
}

// Pause stops the clock while the scan waits for its consumer.
func (c *ScanClock) Pause() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.paused {
		return
	}
	c.paused = true
	for st := range c.timeouts {
		st.timer.Stop()
		st.remaining = max(st.remaining-time.Since(st.started), 0)
	}
}

// Resume restarts the clock.
func (c *ScanClock) Resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.paused {
		return
	}
	c.paused = false
	for st := range c.timeouts {
		st.started = time.Now()
		st.timer.Reset(st.remaining)
	}
}

// Expired reports whether a scan ran out of its time.
func (c *ScanClock) Expired() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.expired
}
