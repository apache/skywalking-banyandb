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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/apache/skywalking-banyandb/pkg/transfer/cluster"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exporter"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

// The stream the servers write their own logs to.
const (
	nativeLogGroup  = "_monitoring_log"
	nativeLogStream = "log"
)

// nativeLogLevels are the values the servers store as the level of a row.
var nativeLogLevels = []string{"trace", "debug", "info", "warn", "error", "fatal", "panic", "none"}

var errFinerThanMillisecond = errors.New("must be an RFC 3339 time with at most milliseconds")

// millisecond parses a time of the precision the stream stores. A finer one is refused rather than
// rounded: the window would not be the one asked for.
func millisecond(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil || t.Nanosecond()%int(time.Millisecond) != 0 {
		return t, errFinerThanMillisecond
	}
	return t.UTC(), nil
}

// nativeLogs checks the flags; every failure is a usage error.
func (f *rcaCollectFlags) nativeLogs() (exporter.NativeLogCollection, error) {
	// The context of the run ends before a stream is tried again for longer than --timeout.
	c := exporter.NativeLogCollection{Output: f.output, Tool: "bydbctl " + version.Parse(), SendRetryTimeout: f.timeout}
	c.Scope = exporter.NativeLogScope{Group: nativeLogGroup, Stream: nativeLogStream, MaxRows: f.maxRows}
	usage := func(format string, args ...any) (exporter.NativeLogCollection, error) {
		return c, exitcode.Exit(exitcode.ExitUsage, format, args...)
	}
	var err error
	if c.Scope.Begin, err = millisecond(f.start); err != nil {
		return usage("--start %w", err)
	}
	if c.Scope.End, err = millisecond(f.end); err != nil {
		return usage("--end %w", err)
	}
	if c.Scope.Producers, err = distinct("node", f.nodes); err != nil {
		return c, err
	}
	if c.Scope.Levels, err = distinct("level", f.levels); err != nil {
		return c, err
	}
	for _, level := range c.Scope.Levels {
		if !slices.Contains(nativeLogLevels, level) {
			return usage("--level %q is not one of %s", level, strings.Join(nativeLogLevels, ", "))
		}
	}
	if c.Scope.MaxBytes, err = f.limits(); err != nil {
		return c, err
	}
	if f.maxRows == 0 {
		return usage("--max-rows must be at least 1")
	}
	if err = c.Scope.Check(); err != nil {
		return usage("%w", err)
	}
	return c, nil
}

// collectNativeLogs runs the source native-log.
func (f *rcaCollectFlags) collectNativeLogs(cmd *cobra.Command) error {
	refused := []string{"fodc", "pod", "addr", "group", "config"}
	if err := refuseFlags(cmd, func(name string) bool { return slices.Contains(refused, name) }); err != nil {
		return err
	}
	c, err := f.nativeLogs()
	if err != nil {
		return err
	}
	if _, err = resolveSettings(cmd, &f.conn, &f.rate); err != nil {
		return err
	}
	c.LiaisonRateLimit = f.rate.LiaisonRateLimit
	out := cmd.OutOrStdout()
	lc, err := connectLiaisons(cmd, &f.conn, f.timeout, dataStreams{info: out, hints: out, out: out})
	if err != nil {
		return err
	}
	defer lc.close()
	// lc.bounded, not lc.ctx: --timeout covers the whole run, the connection included.
	groups, err := cluster.FetchGroups(lc.bounded, lc.liaisons.Primary())
	if err != nil {
		return err
	}
	entry, err := exporter.CollectNativeLogs(lc.bounded, exporter.Env{
		Log:      out,
		Out:      out,
		Err:      cmd.ErrOrStderr(),
		Terminal: terminalSize(out),
		Cluster:  lc.cluster,
		Liaisons: lc.liaisons,
		Groups:   groups,
	}, c)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "saved to %s; the files are private and not sanitized\n", c.Output)
	switch {
	case entry.ResultCoverage != manifest.CoverageComplete:
		return exitcode.Exit(exitcode.ExitIncomplete, "the evidence has gaps: coverage is %s, complete until %s", entry.ResultCoverage, entry.CoveredUntil)
	case entry.HasGaps():
		return exitcode.Exit(exitcode.ExitIncomplete, "the evidence has gaps: a --node has no rows in a --level that was asked for")
	}
	return nil
}
