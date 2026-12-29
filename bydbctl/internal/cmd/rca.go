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
	"time"

	"github.com/spf13/cobra"

	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/rca"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

const (
	sourceFODCMetrics = "fodc-metrics"
	minRCABytes       = 1 << 10
)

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
	source, fodc, start, end, output string
	pods                             []string
	maxBytes                         int64
	timeout                          time.Duration
}

func newRCACollectCmd() *cobra.Command {
	f := &rcaCollectFlags{}
	c := &cobra.Command{
		Use:           "collect",
		Short:         "Save the metrics the FODC agents hold for a time window into an export folder",
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			m, err := f.metrics(time.Now())
			if err != nil {
				return err
			}
			ctx, stop := signalContext(cmd.Context())
			defer stop()
			ctx, cancel := context.WithTimeout(ctx, f.timeout)
			defer cancel()
			return rca.CollectMetrics(ctx, m, cmd.OutOrStdout())
		},
	}
	c.Flags().StringVar(&f.source, "source", "", "what to collect: "+sourceFODCMetrics)
	c.Flags().StringVar(&f.fodc, "fodc", "", "URL of the FODC proxy, such as http://fodc-proxy:17913")
	c.Flags().StringVar(&f.start, "start", "", "start of the window, included (RFC 3339, whole seconds)")
	c.Flags().StringVar(&f.end, "end", "", "end of the window, excluded (RFC 3339, whole seconds, not in the future)")
	c.Flags().StringArrayVar(&f.pods, "pod", nil, "pod_name of an agent, repeatable; the most important first")
	c.Flags().Int64Var(&f.maxBytes, "max-bytes", 32<<20, "most bytes of CSV to save, header included")
	c.Flags().DurationVar(&f.timeout, "timeout", 2*time.Minute, "limit of the whole run")
	c.Flags().StringVar(&f.output, "output", "", "export folder to add to, or a new one")
	return c
}

// metrics checks the flags; every failure is a usage error.
func (f *rcaCollectFlags) metrics(now time.Time) (rca.Metrics, error) {
	m := rca.Metrics{Output: f.output, MaxBytes: f.maxBytes, Tool: "bydbctl " + version.Parse()}
	usage := func(format string, args ...any) (rca.Metrics, error) {
		return m, exitcode.Exit(exitcode.ExitUsage, format, args...)
	}
	for _, name := range []string{"addr", "group", "config", "username", "password"} {
		if explicitRootFlags[name] {
			return usage("--%s does not apply to rca collect", name)
		}
	}
	if f.source != sourceFODCMetrics {
		return usage("--source must be %s", sourceFODCMetrics)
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
	for _, pod := range f.pods {
		if pod == "" {
			return usage("--pod is empty")
		}
		if !slices.Contains(m.Pods, pod) {
			m.Pods = append(m.Pods, pod)
		}
	}
	switch {
	case len(m.Pods) == 0:
		return usage("--pod is required")
	case f.maxBytes < minRCABytes:
		return usage("--max-bytes must be at least %d", minRCABytes)
	case f.timeout <= 0:
		return usage("--timeout must be positive")
	case f.output == "":
		return usage("--output is required")
	}
	return m, nil
}
