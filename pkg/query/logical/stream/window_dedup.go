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

package stream

import (
	"context"
	"encoding/hex"
	"fmt"

	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

const (
	streamDedupExactEntryBytes  uint64 = 24
	streamDedupU64EntryBytes    uint64 = 48
	streamDedupStrBaseBytes     uint64 = 64
	streamDedupExactLimit              = 256
	streamDedupChargeStep       uint64 = 4096
	streamDedupCompactThreshold        = 64
	hexUint64Len                uint64 = 16
)

type windowDedupU64Entry struct {
	id uint64
	ts int64
}

type windowDedupStrEntry struct {
	id string
	ts int64
}

// StreamWindowDedup deduplicates monotonically ordered stream element IDs within
// an inclusive timestamp-distance window.
type StreamWindowDedup struct {
	u64Seen     map[uint64]struct{}
	strSeen     map[string]struct{}
	u64Queue    []windowDedupU64Entry
	strQueue    []windowDedupStrEntry
	maxDistNS   uint64
	activeBytes uint64
	charged     uint64
	lastTS      int64
	u64Head     int
	strHead     int
	hasLast     bool
	desc        bool
	useStrings  bool
}

// NewStreamWindowDedup returns a timestamp-window deduplicator for monotonically
// ordered rows in ASC (desc=false) or DESC (desc=true) direction.
func NewStreamWindowDedup(maxDistNS uint64, desc bool) *StreamWindowDedup {
	return &StreamWindowDedup{
		u64Seen:   make(map[uint64]struct{}),
		maxDistNS: maxDistNS,
		desc:      desc,
	}
}

// SeenUint64 reports whether id at ts should be retained. Duplicate hits inside the
// active window return false without refreshing the first retained timestamp.
func (d *StreamWindowDedup) SeenUint64(ctx context.Context, id uint64, ts int64) (bool, error) {
	if d.useStrings {
		return d.SeenString(ctx, hex.EncodeToString(convert.Uint64ToBytes(id)), ts)
	}
	if err := d.checkOrder(ts); err != nil {
		return false, err
	}
	d.evictU64(ts)
	if _, dup := d.u64Seen[id]; dup {
		d.reconcileRefund(ctx, len(d.u64Seen))
		return false, nil
	}
	nextBytes := d.activeBytes + streamDedupU64EntryBytes
	if err := d.reconcileBudget(ctx, len(d.u64Seen)+1, nextBytes, len(d.u64Seen)); err != nil {
		return false, err
	}
	d.activeBytes = nextBytes
	d.u64Seen[id] = struct{}{}
	d.u64Queue = append(d.u64Queue, windowDedupU64Entry{id: id, ts: ts})
	return true, nil
}

// SeenString reports whether string id at ts should be retained. If the deduplicator
// previously tracked uint64 IDs, active entries are upgraded losslessly to hex strings.
func (d *StreamWindowDedup) SeenString(ctx context.Context, id string, ts int64) (bool, error) {
	if err := d.checkOrder(ts); err != nil {
		return false, err
	}
	if !d.useStrings {
		if err := d.upgradeToStrings(ctx, ts); err != nil {
			return false, err
		}
	}
	for d.strHead < len(d.strQueue) {
		head := d.strQueue[d.strHead]
		if !d.expired(head.ts, ts) {
			break
		}
		delete(d.strSeen, head.id)
		d.activeBytes -= strDedupEntryBytes(head.id)
		d.strQueue[d.strHead] = windowDedupStrEntry{}
		d.strHead++
	}
	d.compactStr()
	if _, dup := d.strSeen[id]; dup {
		d.reconcileRefund(ctx, len(d.strSeen))
		return false, nil
	}
	nextBytes := d.activeBytes + strDedupEntryBytes(id)
	if err := d.reconcileBudget(ctx, len(d.strSeen)+1, nextBytes, len(d.strSeen)); err != nil {
		return false, err
	}
	d.activeBytes = nextBytes
	d.strSeen[id] = struct{}{}
	d.strQueue = append(d.strQueue, windowDedupStrEntry{id: id, ts: ts})
	return true, nil
}

// Close refunds all remaining budget charges and clears retained state.
func (d *StreamWindowDedup) Close(ctx context.Context) {
	if d == nil {
		return
	}
	query.Refund(ctx, d.charged)
	d.charged = 0
	d.activeBytes = 0
	d.lastTS = 0
	d.hasLast = false
	d.u64Seen = nil
	d.u64Queue = nil
	d.u64Head = 0
	d.strSeen = nil
	d.strQueue = nil
	d.strHead = 0
}

func (d *StreamWindowDedup) checkOrder(ts int64) error {
	if d.hasLast && ((d.desc && ts > d.lastTS) || (!d.desc && ts < d.lastTS)) {
		return fmt.Errorf("stream_deduplication_window requires monotonic timestamps: prev=%d cur=%d desc=%v", d.lastTS, ts, d.desc)
	}
	d.lastTS = ts
	d.hasLast = true
	return nil
}

func (d *StreamWindowDedup) evictU64(curTS int64) {
	for d.u64Head < len(d.u64Queue) {
		head := d.u64Queue[d.u64Head]
		if !d.expired(head.ts, curTS) {
			break
		}
		delete(d.u64Seen, head.id)
		d.activeBytes -= streamDedupU64EntryBytes
		d.u64Head++
	}
	d.compactU64()
}

func (d *StreamWindowDedup) expired(headTS, curTS int64) bool {
	if d.desc {
		return headTS > curTS && uint64(headTS)-uint64(curTS) > d.maxDistNS
	}
	return curTS > headTS && uint64(curTS)-uint64(headTS) > d.maxDistNS
}

func (d *StreamWindowDedup) upgradeToStrings(ctx context.Context, ts int64) error {
	d.evictU64(ts)
	live := d.u64Queue[d.u64Head:]
	if len(live) == 0 {
		d.reconcileRefund(ctx, 0)
		d.useStrings = true
		d.u64Seen = nil
		d.u64Queue = nil
		d.u64Head = 0
		d.strSeen = make(map[string]struct{})
		return nil
	}
	newBytes := uint64(len(live)) * (streamDedupStrBaseBytes + hexUint64Len)
	if err := d.reconcileBudget(ctx, len(live), newBytes, len(live)); err != nil {
		return err
	}
	strSeen := make(map[string]struct{}, len(live))
	strQueue := make([]windowDedupStrEntry, len(live))
	for i, e := range live {
		s := hex.EncodeToString(convert.Uint64ToBytes(e.id))
		strSeen[s] = struct{}{}
		strQueue[i] = windowDedupStrEntry{id: s, ts: e.ts}
	}
	d.useStrings = true
	d.u64Seen = nil
	d.u64Queue = nil
	d.u64Head = 0
	d.strSeen = strSeen
	d.strQueue = strQueue
	d.strHead = 0
	d.activeBytes = newBytes
	return nil
}

func (d *StreamWindowDedup) reconcileRefund(ctx context.Context, liveCount int) {
	target := targetWindowDedupBytes(liveCount, d.activeBytes)
	if target < d.charged {
		query.Refund(ctx, d.charged-target)
		d.charged = target
	}
}

func (d *StreamWindowDedup) reconcileBudget(ctx context.Context, nextCount int, nextBytes uint64, curCount int) error {
	target := targetWindowDedupBytes(nextCount, nextBytes)
	if target > d.charged {
		if err := query.Charge(ctx, target-d.charged); err != nil {
			d.reconcileRefund(ctx, curCount)
			return err
		}
		d.charged = target
		return nil
	}
	if target < d.charged {
		query.Refund(ctx, d.charged-target)
		d.charged = target
	}
	return nil
}

func (d *StreamWindowDedup) compactU64() {
	if d.u64Head == len(d.u64Queue) {
		d.u64Queue = d.u64Queue[:0]
		d.u64Head = 0
		return
	}
	if d.u64Head >= streamDedupCompactThreshold && d.u64Head*2 >= len(d.u64Queue) {
		remaining := copy(d.u64Queue, d.u64Queue[d.u64Head:])
		d.u64Queue = d.u64Queue[:remaining]
		d.u64Head = 0
	}
}

func (d *StreamWindowDedup) compactStr() {
	if d.strHead == len(d.strQueue) {
		d.strQueue = d.strQueue[:0]
		d.strHead = 0
		return
	}
	if d.strHead >= streamDedupCompactThreshold && d.strHead*2 >= len(d.strQueue) {
		remaining := copy(d.strQueue, d.strQueue[d.strHead:])
		clear(d.strQueue[remaining:])
		d.strQueue = d.strQueue[:remaining]
		d.strHead = 0
	}
}

func strDedupEntryBytes(id string) uint64 {
	return streamDedupStrBaseBytes + uint64(len(id))
}

func targetWindowDedupBytes(entries int, activeBytes uint64) uint64 {
	if entries <= 0 || activeBytes == 0 {
		return 0
	}
	if entries <= streamDedupExactLimit {
		return activeBytes
	}
	return ((activeBytes + streamDedupChargeStep - 1) / streamDedupChargeStep) * streamDedupChargeStep
}

type exactStreamDedup struct {
	u64Seen     map[uint64]struct{}
	strSeen     map[string]struct{}
	activeBytes uint64
	charged     uint64
	useStrings  bool
}

func newExactStreamDedup() *exactStreamDedup {
	return &exactStreamDedup{u64Seen: make(map[uint64]struct{})}
}

func (d *exactStreamDedup) SeenUint64(ctx context.Context, id uint64) (bool, error) {
	if d.useStrings {
		return d.SeenString(ctx, hex.EncodeToString(convert.Uint64ToBytes(id)))
	}
	if _, dup := d.u64Seen[id]; dup {
		return false, nil
	}
	nextBytes := d.activeBytes + streamDedupExactEntryBytes
	target := targetWindowDedupBytes(len(d.u64Seen)+1, nextBytes)
	if target > d.charged {
		if err := query.Charge(ctx, target-d.charged); err != nil {
			return false, err
		}
		d.charged = target
	}
	d.activeBytes = nextBytes
	d.u64Seen[id] = struct{}{}
	return true, nil
}

func (d *exactStreamDedup) SeenString(ctx context.Context, id string) (bool, error) {
	if !d.useStrings {
		if err := d.upgradeToStrings(ctx); err != nil {
			return false, err
		}
	}
	if _, dup := d.strSeen[id]; dup {
		return false, nil
	}
	nextBytes := d.activeBytes + streamDedupExactEntryBytes + uint64(len(id))
	target := targetWindowDedupBytes(len(d.strSeen)+1, nextBytes)
	if target > d.charged {
		if err := query.Charge(ctx, target-d.charged); err != nil {
			return false, err
		}
		d.charged = target
	}
	d.activeBytes = nextBytes
	d.strSeen[id] = struct{}{}
	return true, nil
}

func (d *exactStreamDedup) upgradeToStrings(ctx context.Context) error {
	if len(d.u64Seen) == 0 {
		d.useStrings = true
		d.u64Seen = nil
		d.strSeen = make(map[string]struct{})
		return nil
	}
	newBytes := uint64(len(d.u64Seen)) * (streamDedupExactEntryBytes + hexUint64Len)
	target := targetWindowDedupBytes(len(d.u64Seen), newBytes)
	if target > d.charged {
		if err := query.Charge(ctx, target-d.charged); err != nil {
			return err
		}
		d.charged = target
	} else if target < d.charged {
		query.Refund(ctx, d.charged-target)
		d.charged = target
	}
	strSeen := make(map[string]struct{}, len(d.u64Seen))
	for id := range d.u64Seen {
		strSeen[hex.EncodeToString(convert.Uint64ToBytes(id))] = struct{}{}
	}
	d.useStrings = true
	d.u64Seen = nil
	d.strSeen = strSeen
	d.activeBytes = newBytes
	return nil
}

func (d *exactStreamDedup) Close(ctx context.Context) {
	if d == nil {
		return
	}
	query.Refund(ctx, d.charged)
	d.charged = 0
	d.activeBytes = 0
	d.u64Seen = nil
	d.strSeen = nil
}
