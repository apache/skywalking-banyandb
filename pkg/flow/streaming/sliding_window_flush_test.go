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
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/flow"
)

// flushRecorder runs minute windows and keeps what they flush, in order.
type flushRecorder struct {
	windows *tumblingTimeWindows
	done    chan struct{}
	results []flow.StreamRecord
	mu      sync.Mutex
}

func newFlushRecorder(tb testing.TB, windowCount int, factory flow.AggregationOpFactory) *flushRecorder {
	return newFlushRecorderOfSize(tb, time.Minute, windowCount, factory)
}

func newFlushRecorderOfSize(tb testing.TB, size time.Duration, windowCount int, factory flow.AggregationOpFactory) *flushRecorder {
	windows := NewTumblingTimeWindows(size, time.Minute).(*tumblingTimeWindows)
	windows.windowCount = windowCount
	windows.aggregationFactory = factory
	require.NoError(tb, windows.Setup(context.Background()))
	return &flushRecorder{windows: windows, done: make(chan struct{})}
}

func (r *flushRecorder) consume() {
	//panicdiag:allow-rawgo test helper goroutine
	go func() {
		defer close(r.done)
		for result := range r.windows.Out() {
			r.add(result)
		}
	}()
}

func (r *flushRecorder) add(result flow.StreamRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.results = append(r.results, result)
}

func (r *flushRecorder) close(tb testing.TB) {
	close(r.windows.in)
	require.NoError(tb, r.windows.Teardown(context.Background()))
	<-r.done
}

// stored returns the last sum flushed for each minute.
func (r *flushRecorder) stored() map[int64]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	sums := make(map[int64]int)
	for _, result := range r.results {
		sums[result.TimestampMillis()/time.Minute.Milliseconds()] = result.Data().(int)
	}
	return sums
}

func newSumAggregator() flow.AggregationOp {
	return &intSumAggregator{}
}

func recordOfMinute(minute int64) flow.StreamRecord {
	return flow.NewStreamRecord(1, minute*time.Minute.Milliseconds())
}

func TestMixedWindowsAreFlushedTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const pairs = 3000
		r := newFlushRecorder(t, 5, newSumAggregator)
		r.consume()
		for range pairs {
			r.windows.In() <- recordOfMinute(10)
			r.windows.In() <- recordOfMinute(11)
			time.Sleep(time.Millisecond)
		}
		// no element follows, the timer has to flush what is still pending.
		time.Sleep(2 * maxFlushCooldown)
		synctest.Wait()

		require.Equal(t, pairs, r.stored()[10], "the past window has to be stored completely")
		// at most one flush of each window per second of the input, and one after it.
		require.LessOrEqual(t, len(r.results), 2*(pairs/1000+2))
		r.close(t)
	})
}

func TestLateElementIsFlushedWithoutNewerElement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newFlushRecorder(t, 5, newSumAggregator)
		r.consume()
		r.windows.In() <- recordOfMinute(10)
		r.windows.In() <- recordOfMinute(11)
		synctest.Wait()
		require.Equal(t, 1, r.stored()[10])

		time.Sleep(time.Millisecond)
		r.windows.In() <- recordOfMinute(10)
		time.Sleep(maxFlushCooldown)
		synctest.Wait()
		require.Equal(t, 2, r.stored()[10], "a late element in the cooldown is flushed by the timer")

		time.Sleep(10 * maxFlushCooldown)
		r.windows.In() <- recordOfMinute(10)
		synctest.Wait()
		require.Equal(t, 3, r.stored()[10], "a late element after the cooldown is flushed at once")
		r.close(t)
	})
}

func TestPendingWindowsAreFlushedOnClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newFlushRecorder(t, 5, newSumAggregator)
		r.consume()
		r.windows.In() <- recordOfMinute(10)
		r.windows.In() <- recordOfMinute(11)
		r.windows.In() <- recordOfMinute(10)
		r.close(t)
		require.Equal(t, 2, r.stored()[10])
	})
}

func TestCloseWithFullResultQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const windowCount = 2
		r := newFlushRecorder(t, windowCount, newSumAggregator)
		// nothing takes the results: the flush of both windows fills the queue, then the late element requests another.
		for _, minute := range []int64{10, 11, 10} {
			r.windows.In() <- recordOfMinute(minute)
			synctest.Wait()
			time.Sleep(2 * maxFlushCooldown)
		}
		require.Len(t, r.windows.results, windowCount)
		require.True(t, r.windows.flushRequested)
		close(r.windows.in)
		synctest.Wait()
		require.Len(t, r.windows.results, windowCount+1, "the last flush waits for the downstream")
		r.consume()
		require.NoError(t, r.windows.Teardown(context.Background()))
		<-r.done
		require.Equal(t, map[int64]int{10: 2, 11: 1}, r.stored())
	})
}

func TestLateWindowIsFlushedWithoutNewerElement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newFlushRecorder(t, 3, newSumAggregator)
		r.consume()
		// one second from minute 10 to 11 is less than the flush interval, so only the late window itself is a reason to flush.
		for _, at := range []time.Duration{12 * time.Minute, 11*time.Minute - time.Second, 11 * time.Minute} {
			r.windows.In() <- flow.NewStreamRecord(1, at.Milliseconds())
			time.Sleep(2 * maxFlushCooldown)
		}
		synctest.Wait()
		stored := r.stored()
		require.Equal(t, 1, stored[10])
		require.Equal(t, 1, stored[11], "the window is older than the newest one, although the watermark is not past it")
		r.close(t)
	})
}

func TestDueWindowStaysInTheCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newFlushRecorder(t, 2, newSumAggregator)
		r.consume()
		for _, minute := range []int64{10, 11, 12, 10} {
			r.windows.In() <- recordOfMinute(minute)
			time.Sleep(time.Millisecond)
		}
		r.close(t)
		require.Equal(t, 2, r.stored()[10], "the last element belongs to a window that is still in the cache")
	})
}

func TestSlowDownstreamDoesNotChangeWhichElementsAreLate(t *testing.T) {
	for _, consumed := range []bool{true, false} {
		t.Run(fmt.Sprintf("consumed=%v", consumed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newFlushRecorder(t, 2, newSumAggregator)
				if consumed {
					r.consume()
				}
				// all elements come in the same millisecond. The third one moves the watermark back, so the last is not late.
				for _, minute := range []int64{10, 12, 10, 11} {
					r.windows.In() <- recordOfMinute(minute)
				}
				synctest.Wait()
				if !consumed {
					r.consume()
				}
				time.Sleep(2 * maxFlushCooldown)
				r.windows.In() <- recordOfMinute(13)
				r.close(t)
				require.Equal(t, 1, r.stored()[11])
			})
		})
	}
}

func TestEvictionDoesNotHoldBackAFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newFlushRecorder(t, 2, newSumAggregator)
		// the downstream needs longer for a result than the next eviction takes to come.
		//panicdiag:allow-rawgo test helper goroutine
		go func() {
			defer close(r.done)
			for result := range r.windows.Out() {
				r.add(result)
				time.Sleep(maxFlushCooldown)
			}
		}()
		const evictions = 20
		for minute := range int64(evictions) {
			r.windows.In() <- recordOfMinute(10)
			r.windows.In() <- recordOfMinute(11 + minute)
			time.Sleep(time.Millisecond)
		}
		synctest.Wait()
		require.Greater(t, r.stored()[10], evictions/2, "the window that is always in use has to be flushed between the evicted ones")
		r.close(t)
		require.Equal(t, evictions, r.stored()[10])
	})
}

func TestCurrentWindowIsFlushedByTheInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newFlushRecorder(t, 5, newSumAggregator)
		r.consume()
		r.windows.In() <- recordOfMinute(10)
		time.Sleep(20 * time.Second)
		r.windows.In() <- recordOfMinute(10)
		synctest.Wait()
		require.Empty(t, r.results, "the flush interval of a minute is 24 seconds")
		time.Sleep(5 * time.Second)
		r.windows.In() <- recordOfMinute(10)
		synctest.Wait()
		require.Equal(t, map[int64]int{10: 3}, r.stored())
		r.close(t)
	})
}

func TestShortWindowsHaveAShorterCooldown(t *testing.T) {
	for _, tt := range []struct {
		size     time.Duration
		cooldown time.Duration
	}{
		{time.Second, 400 * time.Millisecond},
		{2 * time.Millisecond, 0},
	} {
		t.Run(tt.size.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newFlushRecorderOfSize(t, tt.size, 5, newSumAggregator)
				require.Equal(t, tt.cooldown, r.windows.flushCooldown)
				r.consume()
				size := tt.size.Milliseconds()
				for _, window := range []int64{10, 11, 10} {
					r.windows.In() <- flow.NewStreamRecord(1, window*size)
				}
				time.Sleep(tt.cooldown)
				synctest.Wait()
				require.Equal(t, 2, r.results[len(r.results)-1].Data().(int))
				require.Equal(t, 10*size, r.results[len(r.results)-1].TimestampMillis())
				r.close(t)
			})
		})
	}
}

func TestElementFromTheFutureDoesNotStopLaterWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const windowCount = 2
		r := newFlushRecorder(t, windowCount, newSumAggregator)
		r.consume()
		minutes := []int64{10, 10 + 24*60, 10, 11, 12, 13, 14}
		for _, minute := range minutes {
			r.windows.In() <- recordOfMinute(minute)
			time.Sleep(2 * maxFlushCooldown)
		}
		synctest.Wait()
		flushed := len(r.results)
		for range 5 {
			r.windows.In() <- recordOfMinute(minutes[len(minutes)-1])
			time.Sleep(2 * maxFlushCooldown)
		}
		synctest.Wait()
		require.Len(t, r.results, flushed, "the evicted window from the future must not make the current one a late one")
		r.close(t)
		stored := r.stored()
		require.Equal(t, 2, stored[10])
		for minute := int64(11); minute < 14; minute++ {
			require.Equal(t, 1, stored[minute], "minute %d has to be stored", minute)
		}
	})
}

func TestSlowDownstreamDoesNotBlockElements(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const windowCount, pairs = 5, 3000
		r := newFlushRecorder(t, windowCount, newSumAggregator)
		// nothing takes the results while the elements arrive.
		for range pairs {
			r.windows.In() <- recordOfMinute(10)
			r.windows.In() <- recordOfMinute(11)
			time.Sleep(time.Millisecond)
		}
		synctest.Wait()
		require.LessOrEqual(t, len(r.windows.results), windowCount)
		r.consume()
		time.Sleep(2 * maxFlushCooldown)
		synctest.Wait()
		require.Equal(t, pairs, r.stored()[10])
		r.close(t)
	})
}

func TestFlushDoesNotWaitBehindEvictedWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const windowCount = 2
		r := newFlushRecorder(t, windowCount, newSumAggregator)
		take := func() { r.results = append(r.results, <-r.windows.Out()) }
		r.windows.In() <- recordOfMinute(10)
		r.windows.In() <- recordOfMinute(11)
		take()
		take()
		// the downstream stalls. Minute 12 is evicted in the cooldown, then 13 and 14 are flushed behind its result.
		for _, minute := range []int64{12, 13, 14} {
			r.windows.In() <- recordOfMinute(minute)
		}
		time.Sleep(2 * maxFlushCooldown)
		synctest.Wait()
		require.Greater(t, len(r.windows.results), windowCount)
		require.LessOrEqual(t, len(r.windows.results), 2*windowCount)
		select {
		case r.windows.In() <- recordOfMinute(14):
		case <-time.After(time.Second):
			require.Fail(t, "an element of a window in the cache has to be accepted")
		}
		r.consume()
		r.close(t)
		require.Equal(t, 1, r.stored()[12])
		require.Equal(t, 1, r.stored()[13])
	})
}

func TestEvictionWaitsForASlowDownstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const windowCount, minutes = 2, 100
		r := newFlushRecorder(t, windowCount, newSumAggregator)
		fed := make(chan struct{})
		//panicdiag:allow-rawgo test helper goroutine
		go func() {
			defer close(fed)
			for minute := range int64(minutes) {
				r.windows.In() <- recordOfMinute(10 + minute)
			}
		}()
		synctest.Wait()
		require.LessOrEqual(t, len(r.windows.results), windowCount, "the results in memory have to stay bounded")
		r.consume()
		<-fed
		r.close(t)
		stored := r.stored()
		for minute := range int64(minutes - 1) {
			require.Equal(t, 1, stored[10+minute], "minute %d has to be stored", minute)
		}
	})
}

func topNTestFactory(topNum int) flow.AggregationOpFactory {
	config := &topNConfig{
		cacheSize:         topNum,
		sort:              DESC,
		keyExtractor:      func(record flow.StreamRecord) uint64 { return record.Data().(flow.Data)[0].(uint64) },
		groupKeyExtractor: func(record flow.StreamRecord) string { return record.Data().(flow.Data)[1].(string) },
	}
	return func() flow.AggregationOp {
		return newTopNAggregatorGroup(config, func(record flow.StreamRecord) int64 { return record.Data().(flow.Data)[2].(int64) })
	}
}

// topNTestRecords returns the records of two minutes, one minute after the other.
func topNTestRecords(groups, entities int) []flow.StreamRecord {
	records := make([]flow.StreamRecord, 0, 2*groups*entities)
	for minute := range int64(2) {
		for i := range groups * entities {
			data := flow.Data{uint64(i), fmt.Sprintf("service-%d", i%groups), int64(i) + minute}
			records = append(records, flow.NewStreamRecord(data, (10+minute)*time.Minute.Milliseconds()))
		}
	}
	return records
}

func TestMixedWindowsStoreTheSameTopN(t *testing.T) {
	const topNum = 3
	stored := func(t *testing.T, records []flow.StreamRecord) map[int64]map[string][]int64 {
		minutes := make(map[int64]map[string][]int64)
		synctest.Test(t, func(t *testing.T) {
			r := newFlushRecorder(t, 5, topNTestFactory(topNum))
			r.consume()
			for _, record := range records {
				r.windows.In() <- record
				time.Sleep(time.Millisecond)
			}
			// the record of a later minute lets both minutes pass.
			r.windows.In() <- flow.NewStreamRecord(flow.Data{uint64(0), "last", int64(0)}, 20*time.Minute.Milliseconds())
			r.close(t)
			for _, result := range r.results {
				ranks := minutes[result.TimestampMillis()]
				if ranks == nil {
					ranks = make(map[string][]int64)
					minutes[result.TimestampMillis()] = ranks
				}
				for group, tuples := range result.Data().(map[string][]*Tuple2[int64]) {
					// the items that have left come first, the ranking is complete in each result of a group.
					values := make([]int64, 0, topNum)
					for _, tuple := range tuples[max(0, len(tuples)-topNum):] {
						values = append(values, tuple.V1)
					}
					ranks[group] = values
				}
			}
		})
		return minutes
	}

	records := topNTestRecords(50, 10)
	ordered := stored(t, records)
	require.Len(t, ordered[10*time.Minute.Milliseconds()], 50)
	require.Len(t, ordered[11*time.Minute.Milliseconds()], 50)
	// the step has no common divisor with the 1,000 records, so each comes once and the minutes alternate.
	mixed := make([]flow.StreamRecord, len(records))
	for i := range mixed {
		mixed[i] = records[i*501%len(records)]
	}
	require.Equal(t, ordered, stored(t, mixed))
}

func TestTopNSnapshotHoldsOnlyChangedGroups(t *testing.T) {
	aggregator := topNTestFactory(3)()
	require.False(t, aggregator.Dirty())
	aggregator.Add(topNTestRecords(4, 2))
	require.True(t, aggregator.Dirty())
	require.Len(t, aggregator.Snapshot(), 4)
	require.False(t, aggregator.Dirty())
	require.Empty(t, aggregator.Snapshot())

	changed := flow.NewStreamRecord(flow.Data{uint64(1), "service-1", int64(100)}, 0)
	aggregator.Add([]flow.StreamRecord{changed, changed})
	require.True(t, aggregator.Dirty())
	snapshot := aggregator.Snapshot().(map[string][]*Tuple2[int64])
	require.Len(t, snapshot, 1)
	require.Len(t, snapshot["service-1"], 2, "a changed group is stored completely")
	require.Equal(t, int64(100), snapshot["service-1"][0].V1)
	require.False(t, aggregator.Dirty())
}

// BenchmarkTopNWindows compares the records of two minutes arriving one minute after the other with the same
// records arriving mixed. One operation is all the records.
func BenchmarkTopNWindows(b *testing.B) {
	const groups, entities = 10_000, 2
	ordered := topNTestRecords(groups, entities)
	half := len(ordered) / 2
	mixed := make([]flow.StreamRecord, 0, len(ordered))
	for i := range half {
		mixed = append(mixed, ordered[i], ordered[half+i])
	}
	for _, input := range []struct {
		name    string
		records []flow.StreamRecord
	}{{"ordered", ordered}, {"mixed", mixed}} {
		b.Run(input.name, func(b *testing.B) {
			b.ReportAllocs()
			results := 0
			for b.Loop() {
				r := newFlushRecorder(b, 5, topNTestFactory(1000))
				r.consume()
				for _, record := range input.records {
					r.windows.In() <- record
				}
				r.close(b)
				results += len(r.results)
			}
			b.ReportMetric(float64(results)/float64(b.N), "results/op")
		})
	}
}

// TestTopNSnapshotHoldsItemsThatLeftTheRanking checks that each snapshot has the latest value of all items an earlier one has.
func TestTopNSnapshotHoldsItemsThatLeftTheRanking(t *testing.T) {
	record := func(key uint64, value int64) []flow.StreamRecord {
		return []flow.StreamRecord{flow.NewStreamRecord(flow.Data{key, "service", value}, 0)}
	}
	for _, tt := range []struct {
		name    string
		updates [][2]int64
		// want holds the values of the next snapshot by item, the items that have left the ranking first.
		want [][2]int64
	}{
		{name: "pushed out by a better item", updates: [][2]int64{{1, 10}, {3, 80}}, want: [][2]int64{{1, 10}, {2, 90}, {3, 80}}},
		{name: "updated after it was pushed out", updates: [][2]int64{{1, 10}, {3, 80}, {1, 5}}, want: [][2]int64{{1, 5}, {2, 90}, {3, 80}}},
		{name: "back in the ranking", updates: [][2]int64{{1, 10}, {3, 80}, {1, 85}}, want: [][2]int64{{2, 90}, {1, 85}}},
		{name: "pushed out before it was stored", updates: [][2]int64{{3, 95}, {4, 99}, {5, 101}}, want: [][2]int64{{2, 90}, {5, 101}, {1, 100}}},
		{name: "pushed out unchanged", updates: [][2]int64{{3, 95}}, want: [][2]int64{{2, 90}, {1, 100}, {3, 95}}},
		{name: "changed after it was pushed out", updates: [][2]int64{{3, 95}, {2, 50}}, want: [][2]int64{{2, 50}, {1, 100}, {3, 95}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			aggregator := topNTestFactory(2)()
			aggregator.Add(record(1, 100))
			aggregator.Add(record(2, 90))
			require.Len(t, aggregator.Snapshot().(map[string][]*Tuple2[int64])["service"], 2)
			for _, update := range tt.updates {
				aggregator.Add(record(uint64(update[0]), update[1]))
			}
			tuples := aggregator.Snapshot().(map[string][]*Tuple2[int64])["service"]
			got := make([][2]int64, 0, len(tuples))
			for _, tuple := range tuples {
				got = append(got, [2]int64{int64(tuple.V2.Data().(flow.Data)[0].(uint64)), tuple.V1})
			}
			require.Len(t, got, len(tt.want))
			left := len(tt.want) - 2
			require.ElementsMatch(t, tt.want[:left], got[:left])
			require.Equal(t, tt.want[left:], got[left:])

			aggregator.Add(record(9, 1000))
			next := make(map[int64]int64)
			for _, tuple := range aggregator.Snapshot().(map[string][]*Tuple2[int64])["service"] {
				next[int64(tuple.V2.Data().(flow.Data)[0].(uint64))] = tuple.V1
			}
			require.Len(t, next, len(got)+1)
			for _, item := range got {
				require.Equal(t, item[1], next[item[0]], "the next snapshot has to hold item %d too", item[0])
			}
		})
	}
}
