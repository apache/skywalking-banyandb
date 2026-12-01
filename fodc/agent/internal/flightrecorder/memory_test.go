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

package flightrecorder_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/fodc/agent/internal/flightrecorder"
	"github.com/apache/skywalking-banyandb/fodc/agent/internal/metrics"
)

func TestFlightRecorderRetainedMemory(t *testing.T) {
	const childEnv = "BANYANDB_TEST_RECORDER_MEMORY"
	if os.Getenv(childEnv) != "1" {
		executable, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		// The child runs only this test, without other tests or BanyanDB nodes
		// allocating concurrently in the process whose heap we measure.
		cmd := exec.CommandContext(ctx, executable, "-test.run=^TestFlightRecorderRetainedMemory$", "-test.timeout=40s", "-test.v")
		cmd.Env = append(os.Environ(), childEnv+"=1")
		output, runErr := cmd.CombinedOutput()
		require.NoError(t, runErr, "%s", output)
		t.Logf("%s", output)
		return
	}

	for _, capacityBytes := range []int64{1 << 20, 4 << 20} {
		t.Run(fmt.Sprintf("%dMiB", capacityBytes>>20), func(t *testing.T) {
			checkRecorderRetainedMemory(t, capacityBytes)
		})
	}
}

func checkRecorderRetainedMemory(t *testing.T, capacityBytes int64) {
	t.Helper()
	// Construct the fixture and warm up the write path before the baseline.
	rawMetrics := make([]metrics.RawMetric, 16)
	for i := range rawMetrics {
		rawMetrics[i] = metrics.RawMetric{
			Name:   fmt.Sprintf("metric_%d", i),
			Desc:   "A recorded metric",
			Type:   "gauge",
			Labels: []metrics.Label{{Name: "host", Value: "test-node"}},
		}
	}
	warmup := flightrecorder.NewFlightRecorder(32 << 10)
	require.NoError(t, warmup.Update(rawMetrics))
	baseline := retainedHeapBytes()

	recorder := flightrecorder.NewFlightRecorder(capacityBytes)
	update := func(cycles int) {
		for cycle := range cycles {
			for i := range rawMetrics {
				rawMetrics[i].Value = float64(cycle + i)
			}
			if updateErr := recorder.Update(rawMetrics); updateErr != nil {
				t.Fatal(updateErr)
			}
		}
	}
	// Buffers allocate their configured storage on the first update. Measure
	// retained bytes after GC so temporary parsing and batching work is excluded.
	update(100)
	populated := retainedHeapBytes()
	update(2000)
	steady := retainedHeapBytes()
	runtime.KeepAlive(recorder)
	runtime.KeepAlive(rawMetrics)

	// Metadata, allocator rounding and the test runtime need fixed headroom;
	// the storage budget is checked exactly by the capacity behavior tests.
	const fixedSlack int64 = 128 << 10
	retainedBytes := int64(populated) - int64(baseline)
	steadyBytes := int64(steady) - int64(baseline)
	growthBytes := int64(steady) - int64(populated)
	maxRetainedBytes := capacityBytes + capacityBytes/2 + fixedSlack
	t.Logf("capacity=%d retained=%d steady=%d growth=%d limit=%d", capacityBytes, retainedBytes, steadyBytes, growthBytes, maxRetainedBytes)
	require.LessOrEqual(t, retainedBytes, maxRetainedBytes, "initial retained heap exceeds the recorder budget and overhead allowance")
	require.LessOrEqual(t, steadyBytes, maxRetainedBytes, "retained heap exceeds the recorder budget after repeated updates")
	require.LessOrEqual(t, growthBytes, fixedSlack, "retained heap must plateau for a fixed set of metric keys")
}

func retainedHeapBytes() uint64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}
