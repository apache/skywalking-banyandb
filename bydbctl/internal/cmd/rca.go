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
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/apache/skywalking-banyandb/pkg/transfer/config"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/rca"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

const (
	sourceFODCMetrics = "fodc-metrics"
	sourceNativeLog   = "native-log"
	minRCABytes       = 1 << 10
)

// fodcMetricsFlags are all flags of fodc-metrics. Every other one is refused there, so that a flag
// added for another source is never ignored in silence.
var fodcMetricsFlags = []string{"source", "fodc", "start", "end", "pod", "max-bytes", "timeout", "output"}

var errNotWholeSecond = errors.New("must be an RFC 3339 time in whole seconds")

func wholeSecond(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil || t.Nanosecond() != 0 {
		return t, errNotWholeSecond
	}
	return t, nil
}

func newRCACmd() *cobra.Command {
	rcaCmd := &cobra.Command{
		Use:           "rca",
		Short:         "Collect the evidence of an incident",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	rcaCmd.AddCommand(newRCACollectCmd())
	return rcaCmd
}

type rcaCollectFlags struct {
	source, fodc, start, end, output, maxBytes string
	pods, nodes, levels                        []string
	conn                                       config.Connection
	rate                                       config.LiaisonRate
	timeout                                    time.Duration
	maxRows                                    uint64
}

func newRCACollectCmd() *cobra.Command {
	f := &rcaCollectFlags{}
	c := &cobra.Command{
		Use:           "collect",
		Short:         "Save the logs or the metrics of a time window into an export folder",
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			switch f.source {
			case sourceFODCMetrics:
				return f.collectMetrics(cmd)
			case sourceNativeLog:
				return f.collectNativeLogs(cmd)
			default:
				return exitcode.Exit(exitcode.ExitUsage, "--source must be %s or %s", sourceNativeLog, sourceFODCMetrics)
			}
		},
	}
	c.Flags().StringVar(&f.source, "source", "", "what to collect: "+sourceNativeLog+" or "+sourceFODCMetrics)
	c.Flags().StringVar(&f.start, "start", "", "start of the window, included (RFC 3339; "+sourceFODCMetrics+": whole seconds, "+sourceNativeLog+": down to milliseconds)")
	c.Flags().StringVar(&f.end, "end", "", "end of the window, excluded (like --start; "+sourceFODCMetrics+": not in the future)")
	c.Flags().StringVar(&f.maxBytes, "max-bytes", "32MiB", "most bytes of CSV to save, header included, such as 32MiB")
	c.Flags().DurationVar(&f.timeout, "timeout", 2*time.Minute, "limit of the whole run")
	c.Flags().StringVar(&f.output, "output", "", "export folder: a new one, or for "+sourceFODCMetrics+" also one to add to")
	c.Flags().StringVar(&f.fodc, "fodc", "", sourceFODCMetrics+": URL of the FODC proxy, such as http://fodc-proxy:17913")
	c.Flags().StringArrayVar(&f.pods, "pod", nil, sourceFODCMetrics+": pod_name of an agent, repeatable; the most important first")
	c.Flags().StringArrayVar(&f.nodes, "node", nil, sourceNativeLog+": node_id of a node that wrote the logs, repeatable; not a liaison address, which is --nodes")
	c.Flags().StringArrayVar(&f.levels, "level", nil, sourceNativeLog+": level of the logs, repeatable: "+strings.Join(nativeLogLevels, ", "))
	c.Flags().Uint64Var(&f.maxRows, "max-rows", 10000, sourceNativeLog+": most rows to save")
	config.Bind(c.Flags(), &f.conn, &f.rate)
	return c
}

// collectMetrics runs the source fodc-metrics.
func (f *rcaCollectFlags) collectMetrics(cmd *cobra.Command) error {
	if err := refuseFlags(cmd, func(name string) bool { return !slices.Contains(fodcMetricsFlags, name) }); err != nil {
		return err
	}
	m, err := f.metrics(time.Now())
	if err != nil {
		return err
	}
	ctx, stop := signalContext(cmd.Context())
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, f.timeout)
	defer cancel()
	return rca.CollectMetrics(ctx, m, cmd.OutOrStdout())
}

// metrics checks the flags; every failure is a usage error.
func (f *rcaCollectFlags) metrics(now time.Time) (rca.Metrics, error) {
	m := rca.Metrics{Output: f.output, Tool: "bydbctl " + version.Parse()}
	usage := func(format string, args ...any) (rca.Metrics, error) {
		return m, exitcode.Exit(exitcode.ExitUsage, format, args...)
	}
	proxy, err := url.Parse(f.fodc)
	if err != nil || proxy.Scheme != "http" && proxy.Scheme != "https" || proxy.Host == "" || proxy.RawQuery != "" || proxy.Fragment != "" {
		// Not echoed: it may hold a credential.
		return usage("--fodc must be the http or https URL of the FODC proxy, without a query")
	}
	m.Proxy = proxy
	if m.Start, err = wholeSecond(f.start); err != nil {
		return usage("--start %w", err)
	}
	if m.End, err = wholeSecond(f.end); err != nil {
		return usage("--end %w", err)
	}
	if !m.Start.Before(m.End) {
		return usage("--start must be before --end")
	}
	if m.End.After(now) {
		return usage("--end is in the future")
	}
	if m.Pods, err = distinct("pod", f.pods); err != nil {
		return m, err
	}
	maxBytes, err := f.limits()
	if err != nil {
		return m, err
	}
	m.MaxBytes = int64(maxBytes) // ParseSize refuses a size over int64
	return m, nil
}

// limits checks the flags that mean the same for every source and returns --max-bytes.
func (f *rcaCollectFlags) limits() (uint64, error) {
	maxBytes, err := config.ParseSize(f.maxBytes)
	switch {
	case err != nil:
		return 0, exitcode.Exit(exitcode.ExitUsage, "--max-bytes: %w", err)
	case maxBytes < minRCABytes:
		return 0, exitcode.Exit(exitcode.ExitUsage, "--max-bytes must be at least %d", minRCABytes)
	case f.timeout <= 0:
		return 0, exitcode.Exit(exitcode.ExitUsage, "--timeout must be positive")
	case f.output == "":
		return 0, exitcode.Exit(exitcode.ExitUsage, "--output is required")
	}
	return maxBytes, nil
}

// distinct returns the values of the repeatable flag --name without repeats, in the order given.
func distinct(name string, values []string) ([]string, error) {
	var result []string
	for _, value := range values {
		if strings.TrimSpace(value) == "" {
			return nil, exitcode.Exit(exitcode.ExitUsage, "--%s is empty", name)
		}
		if !slices.Contains(result, value) {
			result = append(result, value)
		}
	}
	if len(result) == 0 {
		return nil, exitcode.Exit(exitcode.ExitUsage, "--%s is required", name)
	}
	return result, nil
}

// refuseFlags refuses a flag of the command line that refused names. Visit leaves out the root flags
// that only got their value from a BYDBCTL_* variable or a default.
func refuseFlags(cmd *cobra.Command, refused func(name string) bool) error {
	var err error
	cmd.Flags().Visit(func(flag *pflag.Flag) {
		if err == nil && refused(flag.Name) {
			err = exitcode.Exit(exitcode.ExitUsage, "--%s does not apply to this --source of rca collect", flag.Name)
		}
	})
	return err
}
