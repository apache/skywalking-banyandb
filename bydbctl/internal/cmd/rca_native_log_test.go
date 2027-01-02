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

package cmd

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
)

// nativeLogArgs is a valid collection from a liaison nobody listens at; more comes last and wins.
func nativeLogArgs(output string, more ...string) []string {
	return append([]string{
		"rca", "collect", "--source", "native-log", "--nodes", "127.0.0.1:1", "--node", "a:17912", "--level", "error",
		"--start", "2026-12-22T10:00:00Z", "--end", "2026-12-22T10:05:00Z", "--output", output,
	}, more...)
}

// nativeLogFlags are the flags of a valid collection.
func nativeLogFlags() *rcaCollectFlags {
	return &rcaCollectFlags{
		start: "2026-12-22T10:00:00Z", end: "2026-12-22T10:05:00Z", output: "incident", maxBytes: "32MiB",
		nodes: []string{"a:17912"}, levels: []string{"error"}, timeout: time.Minute, maxRows: 10000,
	}
}

func numbered(n int) []string {
	values := make([]string, n)
	for i := range values {
		values[i] = "node-" + strconv.Itoa(i)
	}
	return values
}

func TestNativeLogs_Scope(t *testing.T) {
	f := nativeLogFlags()
	f.start, f.end = "2026-12-22T15:30:00.123+05:30", "2026-12-22T10:05:00Z"
	f.nodes, f.levels = []string{"b", "a", "b"}, []string{"warn", "error", "warn"}
	f.maxBytes, f.maxRows = "1KiB", 1
	c, err := f.nativeLogs()
	require.NoError(t, err)
	require.Equal(t, time.Date(2026, 12, 22, 10, 0, 0, 123*int(time.Millisecond), time.UTC), c.Scope.Begin, "the offset becomes UTC")
	require.Equal(t, time.Date(2026, 12, 22, 10, 5, 0, 0, time.UTC), c.Scope.End)
	require.Equal(t, []string{"b", "a"}, c.Scope.Producers, "repeats are removed, the order is kept")
	require.Equal(t, []string{"warn", "error"}, c.Scope.Levels)
	require.Equal(t, uint64(1024), c.Scope.MaxBytes)
	require.Equal(t, uint64(1), c.Scope.MaxRows)
	require.Equal(t, "_monitoring_log/log", c.Scope.Group+"/"+c.Scope.Stream)
	require.Equal(t, "incident", c.Output)
}

func TestNativeLogs_Combinations(t *testing.T) {
	f := nativeLogFlags()
	f.levels = nativeLogLevels
	f.nodes = append(numbered(8), numbered(8)...)
	_, err := f.nativeLogs()
	require.NoError(t, err, "8 nodes in 8 levels, each node given twice")
	f.nodes = numbered(9)
	_, err = f.nativeLogs()
	requireUsage(t, err, "more than 64 combinations")
}

func TestNativeLogs_BadFlags(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(f *rcaCollectFlags)
		want   string
	}{
		"no start":              {func(f *rcaCollectFlags) { f.start = "" }, "--start must be"},
		"nanoseconds":           {func(f *rcaCollectFlags) { f.start = "2026-12-22T10:00:00.123456789Z" }, "--start must be"},
		"a tenth of a millis":   {func(f *rcaCollectFlags) { f.end = "2026-12-22T10:05:00.0001Z" }, "--end must be"},
		"no such day":           {func(f *rcaCollectFlags) { f.end = "2026-02-30T10:00:00Z" }, "--end must be"},
		"year 9999":             {func(f *rcaCollectFlags) { f.end = "9999-12-31T23:59:59Z" }, "outside the years 1678 to 2261"},
		"empty window":          {func(f *rcaCollectFlags) { f.end = f.start }, "not before its end"},
		"start after end":       {func(f *rcaCollectFlags) { f.start, f.end = f.end, f.start }, "not before its end"},
		"no node":               {func(f *rcaCollectFlags) { f.nodes = nil }, "--node is required"},
		"empty node":            {func(f *rcaCollectFlags) { f.nodes = []string{"a", ""} }, "--node is empty"},
		"blank node":            {func(f *rcaCollectFlags) { f.nodes = []string{" "} }, "--node is empty"},
		"no level":              {func(f *rcaCollectFlags) { f.levels = nil }, "--level is required"},
		"upper case level":      {func(f *rcaCollectFlags) { f.levels = []string{"ERROR"} }, `--level "ERROR" is not one of`},
		"other name of a level": {func(f *rcaCollectFlags) { f.levels = []string{"error", "warning"} }, `--level "warning" is not one of`},
		"no rows":               {func(f *rcaCollectFlags) { f.maxRows = 0 }, "--max-rows must be at least 1"},
		"too few bytes":         {func(f *rcaCollectFlags) { f.maxBytes = "1023" }, "--max-bytes must be at least 1024"},
		"unknown unit":          {func(f *rcaCollectFlags) { f.maxBytes = "10XB" }, "--max-bytes: size"},
		"too many bytes":        {func(f *rcaCollectFlags) { f.maxBytes = "9223372036854775808" }, "--max-bytes"},
		"no time":               {func(f *rcaCollectFlags) { f.timeout = 0 }, "--timeout must be positive"},
		"no output":             {func(f *rcaCollectFlags) { f.output = "" }, "--output is required"},
	} {
		t.Run(name, func(t *testing.T) {
			f := nativeLogFlags()
			tc.change(f)
			_, err := f.nativeLogs()
			requireUsage(t, err, tc.want)
		})
	}
}

// A usage error is found before anything is contacted or created.
func TestRCACollectNativeLog_RefusedFlags(t *testing.T) {
	output := filepath.Join(t.TempDir(), "incident")
	for want, args := range map[string][]string{
		"--fodc does not":   {"--fodc", "http://x"},
		"--pod does not":    {"--pod", "x"},
		"--addr does not":   {"--addr", "http://x"},
		"--group does not":  {"--group", "x"},
		"--config does not": {"--config", "x"},
		"--level":           {"--level", "ERROR"},
	} {
		_, _, err := runData(t, nativeLogArgs(output, args...)...)
		requireUsage(t, err, want)
	}
	for _, args := range [][]string{{"--preempt"}, {"--max-rows", "-1"}} {
		_, _, err := runData(t, nativeLogArgs(output, args...)...)
		require.ErrorContains(t, err, args[0][2:])
	}
	require.NoDirExists(t, output)
}

func TestRCACollectNativeLog_NoLiaison(t *testing.T) {
	output := filepath.Join(t.TempDir(), "incident")
	stdout, stderr, err := runData(t, nativeLogArgs(output, "--username", "u", "--password", "hunter2")...)
	require.Equal(t, exitcode.ExitPreflight, exitcode.For(err), "%v", err)
	require.NotContains(t, stdout+stderr+err.Error(), "hunter2")
	require.NoDirExists(t, output)
}

// One liaison refuses the connection, the other one takes it and never answers.
func TestRCACollectNativeLog_TimeoutBoundsTheConnection(t *testing.T) {
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer silent.Close()
	output := filepath.Join(t.TempDir(), "incident")
	begin := time.Now()
	_, _, err = runData(t, nativeLogArgs(output, "--nodes", silent.Addr().String(), "--timeout", "1s")...)
	require.Equal(t, exitcode.ExitRuntime, exitcode.For(err), "%v", err)
	require.Less(t, time.Since(begin), 5*time.Second, "a liaison is given 10s, the whole run only 1s")
	require.NoDirExists(t, output)
}

func TestRCACollectNativeLog_BadLiaisonRate(t *testing.T) {
	plan := filepath.Join(t.TempDir(), "plan.yaml")
	require.NoError(t, os.WriteFile(plan, []byte("connection:\n  rateLimit: fast\n"), 0o600))
	output := filepath.Join(t.TempDir(), "incident")
	for want, args := range map[string][]string{
		"--liaison-rate-limit": {"--liaison-rate-limit", "0.5"},
		"connection.rateLimit": {"--plan", plan},
	} {
		_, _, err := runData(t, nativeLogArgs(output, args...)...)
		requireUsage(t, err, want)
	}
	_, _, err := runData(t, "rca", "collect", "--source", "fodc-metrics", "--liaison-rate-limit", "1MiB/s")
	requireUsage(t, err, "--liaison-rate-limit does not apply")
}

// The value of BYDBCTL_GROUP is set on the flag of the root command, which must not look as if it had
// been typed. Only the root of the package gets it.
func TestRCACollectNativeLog_IgnoresTheGroupOfTheEnvironment(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("BYDBCTL_GROUP", "somewhere")
	reset := func() {
		ResetFlags()
		// Every test that ran a command left its values here.
		rootCmd.PersistentFlags().VisitAll(func(flag *pflag.Flag) { flag.Changed = false })
	}
	reset()
	t.Cleanup(func() {
		require.NoError(t, rootCmd.PersistentFlags().Lookup("group").Value.Set(""))
		reset()
		rootCmd.SetArgs(nil)
		rootCmd.SetOut(nil)
		SetTestArgs(nil)
	})
	t.Setenv("BYDBCTL_NODES", "")
	// Without --nodes the run ends right after the root flags were checked.
	args := slices.DeleteFunc(nativeLogArgs(filepath.Join(t.TempDir(), "incident")), func(arg string) bool {
		return arg == "--nodes" || arg == "127.0.0.1:1"
	})
	SetTestArgs(args)
	rootCmd.SetArgs(args)
	rootCmd.SetOut(io.Discard)
	err := rootCmd.Execute()
	require.True(t, rootCmd.PersistentFlags().Lookup("group").Changed, "the variable reached the flag")
	requireUsage(t, err, "no liaison address")
}
