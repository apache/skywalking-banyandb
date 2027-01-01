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

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

func writeReport(cfg *config, trials []*trial) error {
	data, err := json.MarshalIndent(map[string]any{"config": cfg, "trials": trials}, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(cfg.outDir, "report.json"), data, 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(cfg.outDir, "report.md"), []byte(markdown(cfg, trials)), 0o600)
}

// metric is a row of a table. value returns false if a trial has no such value.
type metric struct {
	value func(*trial) (float64, bool)
	name  string
	// decimals is the number of digits after the decimal point.
	decimals int
}

func markdown(cfg *config, trials []*trial) string {
	w := cfg.Workload
	spans := float64(w.Traces * w.SpansPerTrace)
	var b strings.Builder
	fmt.Fprintf(&b, "Base `%s`, PR `%s`, %s/%s with %d CPUs. Values are the median (min - max) of the runs.\n\n",
		cfg.Refs[versionBase], cfg.Refs[versionPR], runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	fmt.Fprintf(&b, "Workload: %d traces x %d spans x %d bytes, %d services, %d writers, %d spans per bulk.\n",
		w.Traces, w.SpansPerTrace, w.SpanBytes, w.Services, w.Writers, w.BulkTraces*w.SpansPerTrace)

	write := func(get func(*writeResult) float64) func(*trial) (float64, bool) {
		return func(t *trial) (float64, bool) { return get(t.Write), true }
	}
	writes := []metric{
		{name: "Acknowledged spans/s", value: write(func(r *writeResult) float64 { return spans / r.AckSeconds })},
		{name: "Spans/s until synced to the data nodes", value: write(func(r *writeResult) float64 { return spans / r.SyncedSeconds })},
		{name: "Bulk latency p50 (ms)", decimals: 1, value: write(func(r *writeResult) float64 { return r.P50Millis })},
		{name: "Bulk latency p95 (ms)", decimals: 1, value: write(func(r *writeResult) float64 { return r.P95Millis })},
		{name: "Bulk latency p99 (ms)", decimals: 1, value: write(func(r *writeResult) float64 { return r.P99Millis })},
	}
	queue := []metric{
		{name: "Queued parts", value: func(t *trial) (float64, bool) { return float64(t.Queue.Parts), true }},
		{name: "Queued MiB", decimals: 1, value: func(t *trial) (float64, bool) { return mib(t), true }},
	}
	drain := func(get func(*trial) float64) func(*trial) (float64, bool) {
		return func(t *trial) (float64, bool) {
			if t.Drain == nil {
				return 0, false
			}
			return get(t), true
		}
	}
	drains := []metric{
		{name: "Node up until the first part is replayed (s)", decimals: 1, value: drain(func(t *trial) float64 { return t.Drain.StartSeconds })},
		{name: "First part until the queue is empty (s)", decimals: 1, value: drain(func(t *trial) float64 { return t.Drain.DrainSeconds })},
		{name: "Drain rate (parts/s)", decimals: 1, value: drain(func(t *trial) float64 { return float64(t.Queue.Parts) / t.Drain.DrainSeconds })},
		{name: "Drain rate (MiB/s)", decimals: 1, value: drain(func(t *trial) float64 { return mib(t) / t.Drain.DrainSeconds })},
	}
	searched := []metric{
		{name: "Traces found by indexed tag (%)", decimals: 1, value: func(t *trial) (float64, bool) {
			return 100 * float64(t.Searched.Indexed) / float64(t.Searched.Expected), true
		}},
		{name: "Traces found by trace ID (%, sample)", decimals: 1, value: func(t *trial) (float64, bool) {
			return 100 * float64(t.Searched.ByID) / float64(t.Searched.ExpectedByID), true
		}},
	}
	table(&b, "Both data nodes up", trials, scenarioHealthy, slices.Concat(writes, queue, searched))
	table(&b, "One of two data nodes down, then recovered (searches reach only the recovered node)", trials, scenarioOutage,
		slices.Concat(writes, queue, drains, searched))
	table(&b, "Replay of the same preloaded queue (searches reach only the recovered node)", trials, scenarioPreload,
		slices.Concat(queue, drains, searched))
	return b.String()
}

func mib(t *trial) float64 { return float64(t.Queue.Bytes) / (1 << 20) }

func table(b *strings.Builder, title string, trials []*trial, scenario string, metrics []metric) {
	byVersion := make(map[string][]*trial)
	for _, t := range trials {
		if t.Scenario == scenario {
			byVersion[t.Version] = append(byVersion[t.Version], t)
		}
	}
	if len(byVersion) == 0 {
		return
	}
	fmt.Fprintf(b, "\n**%s** (%d runs of the base, %d of the PR)\n\n| | Base | PR |\n| --- | ---: | ---: |\n",
		title, len(byVersion[versionBase]), len(byVersion[versionPR]))
	for _, m := range metrics {
		fmt.Fprintf(b, "| %s | %s | %s |\n", m.name, summary(byVersion[versionBase], m), summary(byVersion[versionPR], m))
	}
}

// summary returns the median and the range of a metric.
func summary(trials []*trial, m metric) string {
	var values []float64
	for _, t := range trials {
		if value, ok := m.value(t); ok {
			values = append(values, value)
		}
	}
	if len(values) == 0 {
		return "n/a"
	}
	slices.Sort(values)
	median := (values[(len(values)-1)/2] + values[len(values)/2]) / 2
	return fmt.Sprintf("%.*f (%.*f - %.*f)", m.decimals, median, m.decimals, values[0], m.decimals, values[len(values)-1])
}
