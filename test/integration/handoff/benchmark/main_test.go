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
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func testConfig(t *testing.T) *config {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "banyand-server")
	require.NoError(t, os.WriteFile(binary, nil, 0o600))
	return &config{
		Binaries: map[string]string{versionBase: binary, versionPR: binary},
		Refs:     map[string]string{versionBase: "aaaaaaaa", versionPR: "bbbbbbbb"},
		outDir:   t.TempDir(),
		Workload: workload{Traces: 100, SpansPerTrace: 5, SpanBytes: 10, Services: 2, Writers: 1, BulkTraces: 10},
		Runs:     1,
	}
}

func TestConfigValidate(t *testing.T) {
	require.NoError(t, testConfig(t).validate())
	for name, tt := range map[string]struct {
		change func(*config)
		want   string
	}{
		"missing binary":  {change: func(c *config) { c.Binaries[versionPR] = "missing" }, want: "server binary of pr"},
		"no binary":       {change: func(c *config) { delete(c.Binaries, versionBase) }, want: "server binary of base"},
		"no traces":       {change: func(c *config) { c.Workload.Traces = 0 }, want: "must be positive"},
		"no bulk":         {change: func(c *config) { c.Workload.BulkTraces = 0 }, want: "must be positive"},
		"negative writes": {change: func(c *config) { c.Runs = -1 }, want: "must not be negative"},
		"negative replay": {change: func(c *config) { c.ReplayRuns = -1 }, want: "must not be negative"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(t)
			tt.change(cfg)
			require.ErrorContains(t, cfg.validate(), tt.want)
		})
	}
}

func TestWriteTrialsAlternateTheVersions(t *testing.T) {
	describe := func(round int) []string {
		var got []string
		for _, trial := range writeTrials(round) {
			require.Equal(t, round+1, trial.Run)
			got = append(got, trial.Version+" "+trial.Scenario)
		}
		return got
	}
	require.Equal(t, []string{"base healthy", "base outage", "pr healthy", "pr outage"}, describe(0))
	require.Equal(t, []string{"pr healthy", "pr outage", "base healthy", "base outage"}, describe(1))
}

// TestConfigureCluster checks that no two listeners share a port.
func TestConfigureCluster(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "trial")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "left over"), 0o750))
	c, err := configureCluster("banyand-server", dir)
	require.NoError(t, err)
	require.NoDirExists(t, filepath.Join(dir, "left over"))

	portFlag := regexp.MustCompile(`^--(?:[a-z-]+-port=|(?:observability|pprof)-listener-addr=127\.0\.0\.1:)(\d+)$`)
	var ports []string
	for _, args := range [][]string{c.nodes[0].args, c.nodes[1].args, c.liaisonArgs} {
		for _, arg := range args {
			if match := portFlag.FindStringSubmatch(arg); match != nil {
				ports = append(ports, match[1])
			}
		}
	}
	slices.Sort(ports)
	require.Len(t, ports, 18)
	require.Len(t, slices.Compact(ports), 18)
	require.NotContains(t, ports, "0")

	require.Contains(t, c.liaisonArgs, "--data-node-list="+c.nodes[0].addr+","+c.nodes[1].addr)
	discovery, err := os.ReadFile(filepath.Join(dir, "nodes.yaml"))
	require.NoError(t, err)
	require.Contains(t, string(discovery), "  - name: data-1\n    grpc_address: "+c.nodes[1].addr+"\n")
	require.NotContains(t, string(discovery), c.liaisonAddr, "the data nodes use the internal address of the liaison")
}

func TestRecorderWritesTheReportAfterEveryTrial(t *testing.T) {
	cfg := testConfig(t)
	r := &recorder{cfg: cfg}
	trials := []*trial{
		{
			Scenario: scenarioOutage, Version: versionBase, Run: 1, Write: &writeResult{AckSeconds: 2, SyncedSeconds: 4},
			Searched: searchedTraces{Expected: 100, ExpectedByID: 100},
		},
		{
			Scenario: scenarioOutage, Version: versionPR, Run: 1, Write: &writeResult{AckSeconds: 1, SyncedSeconds: 5},
			Queue: queueSize{Parts: 10, Bytes: 20 << 20}, Drain: &drainResult{StartSeconds: 3, DrainSeconds: 2},
			Searched: searchedTraces{Indexed: 100, Expected: 100, ByID: 50, ExpectedByID: 100},
		},
	}
	for i, recorded := range trials {
		require.NoError(t, r.record(recorded))
		data, err := os.ReadFile(filepath.Join(cfg.outDir, "report.json"))
		require.NoError(t, err)
		var report struct {
			Refs   map[string]string
			Trials []*trial
		}
		require.NoError(t, json.Unmarshal(data, &report))
		require.Equal(t, trials[:i+1], report.Trials)
	}

	content, err := os.ReadFile(filepath.Join(cfg.outDir, "report.md"))
	require.NoError(t, err)
	markdown := string(content)
	for _, row := range []string{
		"Base `aaaaaaaa`, PR `bbbbbbbb`",
		"| Acknowledged spans/s | 250 (250 - 250) | 500 (500 - 500) |",
		"| Spans/s until synced to the data nodes | 125 (125 - 125) | 100 (100 - 100) |",
		"| Drain rate (MiB/s) | n/a | 10.0 (10.0 - 10.0) |",
		"| Traces found by trace ID (%, sample) | 0.0 (0.0 - 0.0) | 50.0 (50.0 - 50.0) |",
	} {
		require.Contains(t, markdown, row)
	}
	require.NotContains(t, markdown, "Both data nodes up", "a scenario without trials has no table")
	require.Equal(t, 1, strings.Count(markdown, "| --- |"))
}

func TestSummary(t *testing.T) {
	trials := []*trial{{Run: 4}, {Run: 1}, {Run: 3}, {Run: 2}}
	value := func(tr *trial) (float64, bool) { return float64(tr.Run), tr.Run != 4 }
	require.Equal(t, "2.0 (1.0 - 3.0)", summary(trials, metric{decimals: 1, value: value}))
	require.Equal(t, "n/a", summary(trials[:1], metric{value: value}))
}
