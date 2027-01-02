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

// Package main compares the trace handoff of two server builds under the same indexed trace workload.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

const (
	scenarioHealthy = "healthy"
	scenarioOutage  = "outage"
	scenarioPreload = "preload"
	versionBase     = "base"
	versionPR       = "pr"
)

type config struct {
	Binaries     map[string]string `json:"-"`
	Refs         map[string]string `json:"refs"`
	workDir      string
	outDir       string
	Workload     workload `json:"workload"`
	PreloadParts int      `json:"preload_parts"`
	Runs         int      `json:"runs"`
	ReplayRuns   int      `json:"replay_runs"`
}

// trial is the result of one scenario on one fresh cluster.
type trial struct {
	Write    *writeResult   `json:"write,omitempty"`
	Drain    *drainResult   `json:"drain,omitempty"`
	Scenario string         `json:"scenario"`
	Version  string         `json:"version"`
	Queue    queueSize      `json:"queue"`
	Searched searchedTraces `json:"searched"`
	Run      int            `json:"run"`
}

func main() {
	cfg := config{Binaries: make(map[string]string), Refs: make(map[string]string)}
	var baseBin, prBin, baseRef, prRef string
	flag.StringVar(&baseBin, "base-bin", "", "server binary of the base")
	flag.StringVar(&prBin, "pr-bin", "", "server binary of the pull request")
	flag.StringVar(&baseRef, "base-ref", "", "commit of the base binary, for the report")
	flag.StringVar(&prRef, "pr-ref", "", "commit of the pull request binary, for the report")
	flag.StringVar(&cfg.workDir, "work", "", "directory for the server data, on the disk to measure (default: a temporary directory)")
	flag.StringVar(&cfg.outDir, "out", ".", "directory for report.json and report.md")
	flag.IntVar(&cfg.Runs, "runs", 5, "runs of the healthy and outage scenarios per version")
	flag.IntVar(&cfg.ReplayRuns, "replay-runs", 3, "runs of the preload scenario per version")
	flag.IntVar(&cfg.PreloadParts, "preload-parts", 100, "minimum number of parts to preload")
	flag.IntVar(&cfg.Workload.Traces, "traces", 60000, "traces to write in the healthy and outage scenarios")
	flag.IntVar(&cfg.Workload.SpansPerTrace, "spans", 5, "spans per trace")
	flag.IntVar(&cfg.Workload.SpanBytes, "span-bytes", 1024, "payload bytes per span")
	flag.IntVar(&cfg.Workload.Services, "services", 200, "distinct values of the indexed service_id tag")
	flag.IntVar(&cfg.Workload.Writers, "writers", 4, "concurrent writers")
	flag.IntVar(&cfg.Workload.BulkTraces, "bulk-traces", 100, "traces per write stream")
	flag.Parse()
	cfg.Binaries[versionBase], cfg.Binaries[versionPR] = baseBin, prBin
	cfg.Refs[versionBase], cfg.Refs[versionPR] = baseRef, prRef

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, &cfg)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchmark failed:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg *config) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if cfg.workDir == "" {
		dir, err := os.MkdirTemp("", "banyandb-handoff-bench-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		cfg.workDir = dir
	}
	if err := os.MkdirAll(cfg.outDir, 0o750); err != nil {
		return err
	}
	r := &recorder{cfg: cfg}
	if err := runWriteTrials(ctx, cfg, r); err != nil {
		return err
	}
	return runReplayTrials(ctx, cfg, r)
}

func (cfg *config) validate() error {
	for _, version := range []string{versionBase, versionPR} {
		if _, err := os.Stat(cfg.Binaries[version]); err != nil {
			return fmt.Errorf("server binary of %s: %w", version, err)
		}
	}
	w := cfg.Workload
	if min(w.Traces, w.SpansPerTrace, w.SpanBytes, w.Services, w.Writers, w.BulkTraces) <= 0 {
		return errors.New("the workload sizes must be positive")
	}
	if min(cfg.Runs, cfg.ReplayRuns) < 0 {
		return errors.New("the numbers of runs must not be negative")
	}
	return nil
}

// recorder collects the finished trials.
type recorder struct {
	cfg    *config
	trials []*trial
}

// record adds a trial and writes the report again: a later failure must not lose the finished trials.
func (r *recorder) record(t *trial) error {
	line, err := json.Marshal(t)
	if err != nil {
		return err
	}
	logf("%s", line)
	r.trials = append(r.trials, t)
	return writeReport(r.cfg, r.trials)
}

func runWriteTrials(ctx context.Context, cfg *config, r *recorder) error {
	for i := range cfg.Runs {
		for _, t := range writeTrials(i) {
			err := runWrites(ctx, cfg, t)
			if err == nil {
				err = r.record(t)
			}
			if err != nil {
				return fmt.Errorf("%s run %d of %s: %w", t.Scenario, t.Run, t.Version, err)
			}
		}
	}
	return nil
}

// writeTrials returns the trials of one round in the order to run them.
func writeTrials(round int) []*trial {
	var trials []*trial
	for _, version := range runOrder(round) {
		for _, scenario := range []string{scenarioHealthy, scenarioOutage} {
			trials = append(trials, &trial{Scenario: scenario, Version: version, Run: round + 1})
		}
	}
	return trials
}

func runReplayTrials(ctx context.Context, cfg *config, r *recorder) error {
	if cfg.ReplayRuns == 0 {
		return nil
	}
	queue, err := prepareQueue(ctx, cfg)
	if err != nil {
		return fmt.Errorf("prepare the preloaded queue: %w", err)
	}
	for i := range cfg.ReplayRuns {
		for _, version := range runOrder(i) {
			t := &trial{Scenario: scenarioPreload, Version: version, Run: i + 1}
			if err = runReplay(ctx, cfg, queue, t); err == nil {
				err = r.record(t)
			}
			if err != nil {
				return fmt.Errorf("preload run %d of %s: %w", i+1, version, err)
			}
		}
	}
	return nil
}

// runOrder alternates which version goes first, so that a drift of the machine does not favor one of them.
func runOrder(i int) []string {
	if i%2 == 0 {
		return []string{versionBase, versionPR}
	}
	return []string{versionPR, versionBase}
}

// runWrites measures the writes with both data nodes up, or with one of the two nodes down. In the second case
// it then starts the node again and checks what it holds once the queue is empty.
func runWrites(ctx context.Context, cfg *config, t *trial) error {
	c, err := newCluster(ctx, cfg.Binaries[t.Version], filepath.Join(cfg.workDir, "trial"))
	if err != nil {
		return err
	}
	defer c.close()
	if t.Scenario == scenarioOutage {
		if err = c.stopNode(ctx, 1); err != nil {
			return err
		}
	}
	base := time.Now().Truncate(time.Millisecond)
	if t.Write, err = writeAll(ctx, c, &cfg.Workload, base); err != nil {
		return err
	}
	if t.Queue, err = c.queueSize(); err != nil {
		return err
	}
	if t.Scenario == scenarioOutage {
		if t.Drain, err = c.recoverNode(ctx, 1); err != nil {
			return err
		}
		// Only the recovered node may answer.
		if err = c.stopNode(ctx, 0); err != nil {
			return err
		}
	}
	t.Searched, err = searchTraces(ctx, c, &cfg.Workload, cfg.Workload.Traces, base)
	return err
}

// preloadedQueue is a handoff queue on disk, in the layout that both versions read.
type preloadedQueue struct {
	base   time.Time
	dir    string
	traces int
}

// prepareQueue lets the pull request queue parts during an outage and keeps a copy of them. The base can't do that.
func prepareQueue(ctx context.Context, cfg *config) (*preloadedQueue, error) {
	c, err := newCluster(ctx, cfg.Binaries[versionPR], filepath.Join(cfg.workDir, "prepare"))
	if err != nil {
		return nil, err
	}
	defer c.close()
	if err = c.stopNode(ctx, 1); err != nil {
		return nil, err
	}
	queue := &preloadedQueue{dir: filepath.Join(cfg.workDir, "queue"), base: time.Now().Truncate(time.Millisecond)}
	conn, err := c.dial()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	deadline := time.Now().Add(5 * time.Minute)
	for {
		size, sizeErr := c.queueSize()
		if sizeErr != nil {
			return nil, sizeErr
		}
		if size.Parts >= cfg.PreloadParts {
			break
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("only %d parts were queued", size.Parts)
		}
		if err = writeBulk(ctx, conn, &cfg.Workload, queue.traces, cfg.Workload.BulkTraces, queue.base); err != nil {
			return nil, err
		}
		queue.traces += cfg.Workload.BulkTraces
		if err = sleep(ctx, 50*time.Millisecond); err != nil {
			return nil, err
		}
	}
	if _, err = c.waitSynced(ctx); err != nil {
		return nil, err
	}
	parts, err := exportQueue(c.queueDir(1), queue.dir)
	if err != nil {
		return nil, err
	}
	logf("prepared a queue of %d parts with %d traces", parts, queue.traces)
	return queue, nil
}

// runReplay measures how fast a version replays the preloaded queue to a node that comes back.
func runReplay(ctx context.Context, cfg *config, queue *preloadedQueue, t *trial) error {
	c, err := newCluster(ctx, cfg.Binaries[t.Version], filepath.Join(cfg.workDir, "trial"))
	if err != nil {
		return err
	}
	defer c.close()
	if err = c.stopNode(ctx, 1); err != nil {
		return err
	}
	c.liaison.stop()
	if err = c.importQueue(queue.dir, 1); err != nil {
		return err
	}
	if err = c.startLiaison(ctx); err != nil {
		return err
	}
	if err = c.waitActive(ctx, 0); err != nil {
		return err
	}
	if t.Queue, err = c.queueSize(); err != nil {
		return err
	}
	if t.Drain, err = c.recoverNode(ctx, 1); err != nil {
		return err
	}
	if err = c.stopNode(ctx, 0); err != nil {
		return err
	}
	t.Searched, err = searchTraces(ctx, c, &cfg.Workload, queue.traces, queue.base)
	return err
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, time.Now().Format(time.TimeOnly)+" "+format+"\n", args...)
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// poll calls check until it returns true.
func poll(ctx context.Context, what string, timeout time.Duration, check func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	for {
		done, err := check()
		if done {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %s: %w", what, errors.Join(err, context.DeadlineExceeded))
		}
		if err = sleep(ctx, 20*time.Millisecond); err != nil {
			return err
		}
	}
}
