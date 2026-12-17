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

// ScanTimeout is how long a scan may take when its caller collects the whole result. A scan with a clock, whose result is
// streamed, may take as long as it advances, and this is how long it may stand still.
const ScanTimeout = 20 * time.Second

type scanClockKey struct{}

// ScanClock tells a scan that still advances from a stuck one. The scan reports every block it has read with Progress, also
// when the block has no row for the query. The time the scan waits for its consumer, between Pause and Resume, does not
// count.
type ScanClock struct {
	timeouts map[*scanTimeout]struct{}
	mu       sync.Mutex
	paused   bool
	expired  bool
}

type scanTimeout struct {
	// since is when the scan advanced last, moved by the time it was paused.
	since time.Time
	timer *time.Timer
	// idle is how long the scan had stood still when it was paused.
	idle  time.Duration
	limit time.Duration
}

// WithScanClock returns a context whose scan timeouts follow the returned clock.
func WithScanClock(ctx context.Context) (context.Context, *ScanClock) {
	clock := &ScanClock{timeouts: make(map[*scanTimeout]struct{})}
	return context.WithValue(ctx, scanClockKey{}, clock), clock
}

// ScanClockFrom returns the clock of ctx, or nil. All methods that a scan calls work on a nil clock.
func ScanClockFrom(ctx context.Context) *ScanClock {
	clock, _ := ctx.Value(scanClockKey{}).(*ScanClock)
	return clock
}

// WithScanTimeout bounds a scan. Without a clock in ctx it is context.WithTimeout. With one, the context is canceled once the
// scan has made no progress for that time, and Expired tells why.
func WithScanTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	clock := ScanClockFrom(ctx)
	if clock == nil {
		return context.WithTimeout(ctx, timeout)
	}
	scanCtx, cancel := context.WithCancel(ctx)
	st := &scanTimeout{limit: timeout, since: time.Now()}
	clock.mu.Lock()
	defer clock.mu.Unlock()
	st.timer = time.AfterFunc(timeout, func() {
		if clock.expire(st) {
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

// expire reports whether the scan of st has stood still for its whole limit. Otherwise it sets the timer again.
func (c *ScanClock) expire(st *scanTimeout) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, active := c.timeouts[st]; !active || c.paused {
		return false
	}
	if idle := time.Since(st.since); idle < st.limit {
		st.timer.Reset(st.limit - idle)
		return false
	}
	c.expired = true
	return true
}

// Progress reports that the scan has read something.
func (c *ScanClock) Progress() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for st := range c.timeouts {
		st.since, st.idle = now, 0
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
		st.idle = min(time.Since(st.since), st.limit)
	}
}

// Resume restarts the clock. Waiting for the consumer is no progress.
func (c *ScanClock) Resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.paused {
		return
	}
	c.paused = false
	for st := range c.timeouts {
		st.since = time.Now().Add(-st.idle)
		st.timer.Reset(st.limit - st.idle)
	}
}

// Expired reports whether a scan stood still for too long.
func (c *ScanClock) Expired() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.expired
}
