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

package streaming

import (
	"cmp"
	"container/heap"
	"context"
	"math"
	"slices"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru"
	"github.com/pkg/errors"

	"github.com/apache/skywalking-banyandb/pkg/flow"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

type triggerResult bool

const (
	fire triggerResult = true
	cont               = false
)

var (
	_ flow.Operator       = (*tumblingTimeWindows)(nil)
	_ flow.WindowAssigner = (*tumblingTimeWindows)(nil)
	_ flow.Window         = (*timeWindow)(nil)

	defaultCacheSize = 2
)

// maxFlushCooldown is the longest pause between two flushes. Shorter windows have a shorter one.
const maxFlushCooldown = time.Second

func (f *streamingFlow) Window(w flow.WindowAssigner) flow.WindowedFlow {
	switch v := w.(type) {
	case *tumblingTimeWindows:
		v.errorHandler = f.drainErr
		v.l = f.l
		f.ops = append(f.ops, v)
	default:
		f.drainErr(errors.New("window type is not supported"))
	}

	return &windowedFlow{
		f:  f,
		wa: w,
		l:  f.l,
	}
}

func (s *windowedFlow) AllowedMaxWindows(windowCnt int) flow.WindowedFlow {
	switch v := s.wa.(type) {
	case *tumblingTimeWindows:
		v.windowCount = windowCnt
	default:
		s.f.drainErr(errors.New("windowCnt is not supported"))
	}
	return s
}

type tumblingTimeWindows struct {
	l                  *logger.Logger
	snapshots          *lru.Cache
	timerHeap          *flow.DedupPriorityQueue
	aggregationFactory flow.AggregationOpFactory
	in                 chan flow.StreamRecord
	out                chan flow.StreamRecord
	errorHandler       func(error)
	// cooldown fires when the next flush is allowed. It is nil when there is nothing to wait for.
	cooldown <-chan time.Time
	// results are the snapshots the downstream has not taken yet: at most windowCount of evicted windows and as many
	// of the last flush. Elements are still accepted meanwhile, so that a slow downstream does not hold up the upstream.
	results []flow.StreamRecord
	flow.ComponentState
	windowCount      int
	currentWatermark int64
	// newestWindow is the start of the newest window in the cache.
	newestWindow  int64
	lastFlushTime int64
	flushInterval int64
	windowSize    int64
	flushCooldown time.Duration
	// awaitedResults counts the results to be taken before the next flush: those of the last flush and the ones before.
	awaitedResults int
	timerMu        sync.Mutex
	// evictedUpTo is the start of the newest window that has been evicted, if hasEvicted.
	evictedUpTo int64
	// reopenings counts the windows that were possibly opened before.
	reopenings uint64
	hasEvicted bool
	// flushRequested tells that at least one window is pending.
	flushRequested bool
}

// windowState is the value of a window in the cache.
type windowState struct {
	aggregation flow.AggregationOp
	// reopening is not 0 if the window was possibly opened before, see flow.StreamRecord.
	reopening uint64
	// pending is set when a trigger requests to flush the window. The pending windows are flushed together, at
	// most once per flushCooldown: elements of several windows can arrive mixed, and then nearly each is a trigger.
	pending bool
}

func (s *tumblingTimeWindows) In() chan<- flow.StreamRecord {
	return s.in
}

func (s *tumblingTimeWindows) Out() <-chan flow.StreamRecord {
	return s.out
}

func (s *tumblingTimeWindows) Setup(_ context.Context) (err error) {
	if s.snapshots == nil {
		if s.windowCount <= 0 {
			s.windowCount = defaultCacheSize
		}
		s.snapshots, err = lru.NewWithEvict(s.windowCount, func(key interface{}, value interface{}) {
			// only a new window waits for the downstream, if windows are evicted faster than it takes them.
			for len(s.results) >= s.windowCount {
				s.sendResult()
			}
			flushed := s.flushSnapshot(key.(timeWindow), value.(*windowState))
			s.evictedUpTo, s.hasEvicted = max(s.evictedUpTo, key.(timeWindow).start), true
			if s.l != nil {
				if e := s.l.Debug(); e.Enabled() {
					e.Stringer("window", key.(timeWindow)).Bool("flushed", flushed).Msg("evict window on lru cache is full")
				}
			}
		})
		if err != nil {
			return err
		}
	}
	// start processing
	s.Add(1)
	go s.receive()

	return
}

func (s *tumblingTimeWindows) flushSnapshot(w timeWindow, state *windowState) bool {
	if !state.aggregation.Dirty() {
		return false
	}
	s.results = append(s.results, flow.NewStreamRecord(state.aggregation.Snapshot(), w.start).WithReopening(state.reopening))
	return true
}

// sendResult hands the oldest result over to the downstream and blocks until it is taken.
func (s *tumblingTimeWindows) sendResult() {
	s.out <- s.results[0]
	s.dropSentResult()
}

func (s *tumblingTimeWindows) dropSentResult() {
	s.results[0] = flow.StreamRecord{}
	s.results = s.results[1:]
	s.awaitedResults = max(0, s.awaitedResults-1)
}

func (s *tumblingTimeWindows) requestFlush(state *windowState) {
	state.pending = true
	s.flushRequested = true
}

// requestFlushOfDueWindows requests to flush the windows the watermark has passed.
func (s *tumblingTimeWindows) requestFlushOfDueWindows() {
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	for {
		if lookAhead, ok := s.timerHeap.Peek().(*internalTimer); ok {
			if lookAhead.w.MaxTimestamp() <= s.currentWatermark {
				oldestTimer := heap.Pop(s.timerHeap).(*internalTimer)
				// this counts as a use of the window, so a window that is due stays longer in the cache for late elements.
				if state, cached := s.snapshots.Get(oldestTimer.w); cached {
					s.requestFlush(state.(*windowState))
				}
				continue
			}
		}
		return
	}
}

// requestFlushOfAllWindows requests to flush every window in the cache.
func (s *tumblingTimeWindows) requestFlushOfAllWindows() {
	for _, key := range s.snapshots.Keys() {
		if state, ok := s.snapshots.Peek(key); ok {
			s.requestFlush(state.(*windowState))
		}
	}
}

// flushPendingWindows flushes the pending windows, the oldest first, and starts the cooldown if one of them has changed.
func (s *tumblingTimeWindows) flushPendingWindows() {
	if !s.flushRequested {
		return
	}
	s.flushRequested = false
	anyFlushed := false
	keys := s.snapshots.Keys()
	slices.SortFunc(keys, func(a, b interface{}) int {
		return cmp.Compare(a.(timeWindow).start, b.(timeWindow).start)
	})
	for _, key := range keys {
		cached, ok := s.snapshots.Peek(key)
		if !ok {
			continue
		}
		w, state := key.(timeWindow), cached.(*windowState)
		if !state.pending {
			continue
		}
		state.pending = false
		flushed := s.flushSnapshot(w, state)
		anyFlushed = anyFlushed || flushed
		if s.l != nil {
			if e := s.l.Debug(); e.Enabled() {
				e.Stringer("window", w).Bool("flushed", flushed).Msg("flush window")
			}
		}
	}
	if anyFlushed {
		s.cooldown = time.After(s.flushCooldown)
		s.awaitedResults = len(s.results)
	}
}

func (s *tumblingTimeWindows) receive() {
	defer s.Done()
	defer close(s.out)

	for {
		// the next flush waits for the cooldown and for the results of the previous one to be taken.
		if s.cooldown == nil && s.awaitedResults == 0 {
			s.flushPendingWindows()
		}
		var out chan<- flow.StreamRecord
		var result flow.StreamRecord
		if len(s.results) > 0 {
			out, result = s.out, s.results[0]
		}
		select {
		case elem, ok := <-s.in:
			if !ok {
				s.flushPendingWindows()
				for len(s.results) > 0 {
					s.sendResult()
				}
				return
			}
			s.process(elem)
		case out <- result:
			s.dropSentResult()
		case <-s.cooldown:
			s.cooldown = nil
		}
	}
}

// process adds an element to its window and requests the flushes it triggers.
func (s *tumblingTimeWindows) process(elem flow.StreamRecord) {
	assignedWindow, err := s.AssignWindows(elem.TimestampMillis())
	if err != nil {
		s.errorHandler(err)
		return
	}
	// drop if the window is late
	if s.isWindowLate(assignedWindow) {
		return
	}
	tw := assignedWindow.(timeWindow)
	// add elem to the bucket
	var state *windowState
	if cached, ok := s.snapshots.Get(tw); ok {
		state = cached.(*windowState)
		state.aggregation.Add([]flow.StreamRecord{elem})
	} else {
		state = &windowState{aggregation: s.aggregationFactory()}
		if s.hasEvicted && tw.start <= s.evictedUpTo {
			s.reopenings++
			state.reopening = s.reopenings
		}
		state.aggregation.Add([]flow.StreamRecord{elem})
		s.snapshots.Add(tw, state)
		s.newestWindow = s.newestCachedWindow()
		if s.l != nil {
			if e := s.l.Debug(); e.Enabled() {
				e.Stringer("window", tw).Msg("create new window")
			}
		}
	}

	// an element of an older window than the newest one is late even if the watermark is not past its window.
	// Otherwise the late elements after the first one would stay in memory until a newer element comes.
	if s.eventTimeTriggerOnElement(tw) == fire || tw.start < s.newestWindow {
		s.requestFlush(state)
	}

	now := time.Now().UnixNano() / int64(time.Millisecond)
	if s.lastFlushTime == 0 {
		s.lastFlushTime = now
	}
	pastDur := now - s.lastFlushTime
	previousWaterMark := s.currentWatermark
	pastDataDur := elem.TimestampMillis() - previousWaterMark
	// the watermark follows the last element, also back to an older one. An element with a wrong timestamp
	// in the future would otherwise make every new window up to that time a late one, which is dropped.
	s.currentWatermark = elem.TimestampMillis()

	// Currently, assume the current watermark is t,
	// then we allow lateness items by not purging the window
	// of which the flush trigger time is less and equal than t,
	// i.e. triggerTime <= t
	s.requestFlushOfDueWindows()

	// flush dirty windows if the necessary
	// use 40% of the data point interval as the flush interval,
	// which means roughly the record located in the same time bucket will be persistent twice.
	// |---------------------------------|
	// |    40%     |    40%     |  20%  |
	// |          flush        flush     |
	// |---------------------------------|
	// the max flush interval is 1 minute.
	if (pastDur > s.flushInterval) || (previousWaterMark > 0 && pastDataDur > s.flushInterval) {
		s.lastFlushTime = now
		s.requestFlushOfAllWindows()
	}
}

// newestCachedWindow returns the start of the newest window in the cache.
func (s *tumblingTimeWindows) newestCachedWindow() int64 {
	newest := int64(math.MinInt64)
	for _, key := range s.snapshots.Keys() {
		newest = max(newest, key.(timeWindow).start)
	}
	return newest
}

// isWindowLate checks whether this window is valid. The window is late if and only if
// it meets all the following conditions,
// 1) the max timestamp is before the current watermark
// 2) the LRU cache is full
// 3) the LRU cache does not contain the window entry.
func (s *tumblingTimeWindows) isWindowLate(w flow.Window) bool {
	return w.MaxTimestamp() <= s.currentWatermark && s.snapshots.Len() >= s.windowCount && !s.snapshots.Contains(w)
}

func (s *tumblingTimeWindows) Teardown(_ context.Context) error {
	s.Wait()
	return nil
}

func (s *tumblingTimeWindows) Exec(downstream flow.Inlet) {
	s.Add(1)
	go flow.Transmit(&s.ComponentState, downstream, s)
}

// NewTumblingTimeWindows return tumbling-time windows.
func NewTumblingTimeWindows(size time.Duration, maxFlushInterval time.Duration) flow.WindowAssigner {
	ws := size.Milliseconds()
	mfi := maxFlushInterval.Milliseconds()
	it := int64(float64(ws) * 0.4)
	if it > mfi {
		it = mfi
	}
	return &tumblingTimeWindows{
		windowSize: ws,
		timerHeap: flow.NewPriorityQueue(func(a, b interface{}) int {
			return int(a.(*internalTimer).w.MaxTimestamp() - b.(*internalTimer).w.MaxTimestamp())
		}, false),
		in:               make(chan flow.StreamRecord),
		out:              make(chan flow.StreamRecord),
		currentWatermark: 0,
		flushInterval:    it,
		flushCooldown:    min(time.Duration(it)*time.Millisecond, maxFlushCooldown),
	}
}

type timeWindow struct {
	start int64
	end   int64
}

func (t timeWindow) MaxTimestamp() int64 {
	return t.end - 1
}

func (t timeWindow) String() string {
	st := time.Unix(0, t.start*int64(time.Millisecond)).String()
	et := time.Unix(0, t.end*int64(time.Millisecond)).String()
	return st + " - " + et
}

// AssignWindows assigns windows according to the given timestamp.
func (s *tumblingTimeWindows) AssignWindows(timestamp int64) (flow.Window, error) {
	if timestamp > math.MinInt64 {
		start := getWindowStart(timestamp, s.windowSize)
		return timeWindow{
			start: start,
			end:   start + s.windowSize,
		}, nil
	}
	return nil, errors.New("invalid timestamp from the element")
}

// getWindowStart calculates the window start for a timestamp.
func getWindowStart(timestamp, windowSize int64) int64 {
	remainder := timestamp % windowSize
	return timestamp - remainder
}

// eventTimeTriggerOnElement processes element(s) with EventTimeTrigger.
func (s *tumblingTimeWindows) eventTimeTriggerOnElement(window timeWindow) triggerResult {
	if window.MaxTimestamp() <= s.currentWatermark {
		// if watermark is already past the window fire immediately
		return fire
	}
	s.timerMu.Lock()
	defer s.timerMu.Unlock()
	heap.Push(s.timerHeap, &internalTimer{
		w: window,
	})
	return cont
}

var (
	_ flow.Element         = (*internalTimer)(nil)
	_ flow.HashableElement = (*internalTimer)(nil)
)

type internalTimer struct {
	w     timeWindow
	index int
}

func (t *internalTimer) GetIndex() int {
	return t.index
}

func (t *internalTimer) SetIndex(idx int) {
	t.index = idx
}

func (t *internalTimer) Equal(other flow.HashableElement) bool {
	if otherTimer, ok := other.(*internalTimer); ok {
		return t.w.start == otherTimer.w.start && t.w.end == otherTimer.w.end
	}
	return false
}

func (t *internalTimer) Hash() uint64 {
	return uint64(t.w.start)<<32 | uint64(t.w.end)
}
