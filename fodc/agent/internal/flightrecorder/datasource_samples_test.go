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

package flightrecorder

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/fodc/agent/internal/metrics"
)

// cycle is one polling cycle: every metric gets the second of the cycle as its value, so a sample is right when they match.
func cycle(second int64, names ...string) []metrics.RawMetric {
	batch := make([]metrics.RawMetric, 0, len(names))
	for _, name := range names {
		batch = append(batch, metrics.RawMetric{Name: name, Value: float64(second)})
	}
	return batch
}

func secondsOf(t *testing.T, ds *Datasource, name string) []int64 {
	t.Helper()
	var got []int64
	for _, sample := range ds.GetSamples(nil, nil)[name] {
		require.EqualValues(t, sample.Time.Unix(), sample.Value, "a value of %s has the time of another cycle", name)
		got = append(got, sample.Time.Unix())
	}
	return got
}

func TestSamplesKeepTheTimeOfTheirCycle(t *testing.T) {
	ds := NewDatasource()
	ds.SetCapacity(1 << 20)
	write := func(source string, second int64, names ...string) {
		if source == "" {
			require.NoError(t, ds.UpdateBatch(cycle(second, names...), second))
		} else {
			require.NoError(t, ds.ReplaceBatch(source, cycle(second, names...), second))
		}
		ds.SetCapacity(1 << 20)
	}
	write("poll", 10, "always", "returning")
	write("", 15, "other_writer")
	write("poll", 20, "always")
	require.Len(t, ds.sampleTimes, len(ds.metrics), "a deleted series leaves no times behind")
	write("", 25, "other_writer")
	write("poll", 30, "always", "late", "returning")
	write("", 40, "always", "returning") // a failed endpoint: late misses one cycle
	write("poll", 50, "always", "late", "returning")

	require.Equal(t, []int64{10, 20, 30, 40, 50}, secondsOf(t, ds, "always"))
	require.Equal(t, []int64{30, 50}, secondsOf(t, ds, "late"))
	require.Equal(t, []int64{15, 25}, secondsOf(t, ds, "other_writer"))
	require.Equal(t, []int64{30, 40, 50}, secondsOf(t, ds, "returning"), "a deleted series starts over")

	from, to := time.Unix(20, 0), time.Unix(40, 0)
	window := ds.GetSamples(&from, &to)
	require.Len(t, window["always"], 3, "both ends are included")
	require.Len(t, window["late"], 1)
}

func TestSamplesKeepTheirTimeThroughWrapAndCapacityChanges(t *testing.T) {
	ds := NewDatasource()
	seen := map[string][]int64{}
	second := int64(0)
	run := func(cycles, capacity int) {
		for range cycles {
			second++
			names := []string{"always"}
			if second%3 != 0 {
				names = append(names, "gappy")
			}
			for _, name := range names {
				seen[name] = append(seen[name], second)
			}
			require.NoError(t, ds.UpdateBatch(cycle(second, names...), second))
			budget := int64(1)
			for ds.ComputeCapacity(budget) < capacity {
				budget++
			}
			ds.SetCapacity(budget)
			for name, want := range seen {
				got := secondsOf(t, ds, name)
				require.NotEmpty(t, got)
				require.LessOrEqual(t, len(got), capacity)
				require.Equal(t, want[len(want)-len(got):], got, "the newest samples of %s", name)
			}
		}
	}
	run(20, 7)
	run(10, 3)
	run(25, 11)
	run(5, 1)
	run(10, 4)
}

func TestSamplesStayPairedWhileCyclesAreRecorded(t *testing.T) {
	ds := NewDatasource()
	require.NoError(t, ds.UpdateBatch(cycle(1, "a", "b"), 1))
	done := make(chan error, 1)
	//panicdiag:allow-rawgo test-only writer; a panic here must fail the test loudly rather than be recovered and hidden
	go func() {
		for second := int64(2); second < 3000; second++ {
			names := []string{"a", "b"}[:1+second%2]
			if err := ds.ReplaceBatch("poll", cycle(second, names...), second); err != nil {
				done <- err
				return
			}
			ds.SetCapacity(2000 + second%5*100)
		}
		done <- nil
	}()
	for {
		times := secondsOf(t, ds, "a")
		require.True(t, slices.IsSorted(times))
		select {
		case err := <-done:
			require.NoError(t, err)
			return
		default:
		}
	}
}
