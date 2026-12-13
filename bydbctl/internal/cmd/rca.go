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
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"github.com/apache/skywalking-banyandb/bydbctl/internal/rca"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	"github.com/apache/skywalking-banyandb/pkg/transfer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/config"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

const (
	// exitRCAIncomplete is a collection that finished but is not complete evidence: a cap was
	// hit or a requested node returned no rows. Codes 1 to 7 belong to pkg/transfer/exitcode.
	exitRCAIncomplete = 8

	rcaSourceNativeLog = "native-log"
	rcaDefaultMaxRows  = 900
	rcaMaxRowsLimit    = 100000
	rcaDefaultMaxBytes = "32MiB"
	rcaMinMaxBytes     = 1 << 10
	rcaDefaultTimeout  = 2 * time.Minute
	rcaMaxNodeBytes    = 256
	rcaMaxORPairs      = 64
)

// rcaLevels are the levels the native log sink stores: zerolog's names, and "none" for an
// event logged without a level.
var rcaLevels = []string{"trace", "debug", "info", "warn", "error", "fatal", "panic", "none"}

type rcaCollectFlags struct {
	source   string
	start    string
	end      string
	output   string
	maxBytes string
	nodes    []string
	levels   []string
	timeout  time.Duration
	maxRows  int
}

func newRCACmd() *cobra.Command {
	rcaCmd := &cobra.Command{
		Use:     "rca",
		Version: version.Build(),
		Short:   "Collect private evidence for root cause analysis",
	}
	f := &rcaCollectFlags{}
	collectCmd := &cobra.Command{
		Use:     "collect",
		Version: version.Build(),
		Short:   "Collect a bounded window of BanyanDB's self-stored logs into a new private directory",
		Long: `Collect sends one read-only query for the native logs of the given nodes and levels in
[--start, --end) and writes manifest.json and native-logs.csv into a new --output directory
(0700, files 0600). There is no pagination, window splitting or retry.

The files are private, unsanitized evidence: they can contain query values, internal
addresses or credentials that were logged by mistake. Nothing uploads them.

Exit codes: 0 complete evidence; 8 finished but incomplete (a cap was hit, or a requested
node returned no rows); 3 failed or canceled; 2 --output exists; 1 invalid flags.`,
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runRCACollect(cmd, f)
		},
	}
	fl := collectCmd.Flags()
	fl.StringVar(&f.source, "source", "", "Evidence source; only native-log")
	fl.StringVar(&f.start, "start", "", "Start of the window, RFC3339, inclusive (at most millisecond precision)")
	fl.StringVar(&f.end, "end", "", "End of the window, RFC3339, exclusive (at most millisecond precision)")
	fl.StringArrayVar(&f.nodes, "node", nil, "Stored node_id to collect, repeatable (e.g. 10.0.0.5:17912, not a pod name)")
	fl.StringArrayVar(&f.levels, "level", nil, "Level to collect, repeatable: "+strings.Join(rcaLevels, ", "))
	fl.StringVar(&f.output, "output", "", "New directory to create for the workspace; an existing path is refused")
	fl.IntVar(&f.maxRows, "max-rows", rcaDefaultMaxRows, "Rows fetched for the whole query, 1 to 100000")
	fl.StringVar(&f.maxBytes, "max-bytes", rcaDefaultMaxBytes, "Hard total size of native-logs.csv, header included, at least 1KiB")
	fl.DurationVar(&f.timeout, "timeout", rcaDefaultTimeout, "Bound for the whole collection: schema reads, the query and writing")
	collectCmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return exitcode.Exit(exitcode.ExitUsage, "%w", err)
	})
	bindTLSRelatedFlag(collectCmd)
	rcaCmd.AddCommand(collectCmd)
	return rcaCmd
}

// isRCACommand reports whether c is under the top-level rca command.
func isRCACommand(c *cobra.Command) bool {
	for ; c != nil && c.HasParent(); c = c.Parent() {
		if c.Name() == "rca" && !c.Parent().HasParent() {
			return true
		}
	}
	return false
}

func runRCACollect(cmd *cobra.Command, f *rcaCollectFlags) error {
	opts, err := f.options()
	if err != nil {
		return exitcode.Exit(exitcode.ExitUsage, "%w", err)
	}
	opts.Client, err = newRCAClient()
	if err != nil {
		return exitcode.Exit(exitcode.ExitUsage, "%w", err)
	}
	if u, parseErr := url.Parse(viper.GetString("addr")); parseErr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return exitcode.Exit(exitcode.ExitUsage, "the address must look like http://host:port or https://host:port")
	}
	opts.Addr = rcaBaseAddr(viper.GetString("addr"))
	opts.AuthHeader = getAuthHeader()
	opts.Secrets = rcaSecrets(viper.GetString("addr"), opts.AuthHeader)
	opts.Build = version.Build()

	parent := cmd.Context()
	if parent == nil {
		parent = context.Background()
	}
	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	defer stop()
	res, err := rca.Collect(ctx, opts)
	if err != nil {
		if errors.Is(err, rca.ErrOutputExists) {
			return exitcode.Exit(exitcode.ExitPreflight, "--output %s already exists; rca collect only writes into a new directory", opts.OutputDir)
		}
		if errors.Is(err, rca.ErrInvalidOptions) {
			return exitcode.Exit(exitcode.ExitUsage, "%w", err)
		}
		return exitcode.Exit(exitcode.ExitPreflight, "--output %s: %w", opts.OutputDir, err)
	}
	manifest := filepath.Join(opts.OutputDir, rca.ManifestFile)
	if res.Err != nil {
		return exitcode.Exit(exitcode.ExitRuntime, "collection %s (%s): %v; see %s", res.Source.Collection, res.Source.SourceStatus, res.Err, manifest)
	}
	art := res.Source.Artifacts[0]
	fmt.Fprintf(cmd.OutOrStdout(), "wrote %d of %d fetched rows to %s (private, unsanitized)\n",
		art.Records, art.FetchedRecords, filepath.Join(opts.OutputDir, art.File))
	if len(res.Incomplete) > 0 {
		return exitcode.Exit(exitRCAIncomplete, "evidence is incomplete: %s; see %s", strings.Join(res.Incomplete, "; "), manifest)
	}
	return nil
}

// options validates the flags. Every refusal here happens before anything is written.
func (f *rcaCollectFlags) options() (rca.Options, error) {
	var o rca.Options
	if f.source != rcaSourceNativeLog {
		return o, fmt.Errorf("--source must be %s", rcaSourceNativeLog)
	}
	var err error
	if o.Start, err = parseRCATime("--start", f.start); err != nil {
		return o, err
	}
	if o.End, err = parseRCATime("--end", f.end); err != nil {
		return o, err
	}
	if !o.Start.Before(o.End) {
		return o, errors.New("--start must be before --end; the window is [start, end)")
	}
	o.Nodes = transfer.UniqueSorted(f.nodes)
	if len(o.Nodes) == 0 {
		return o, errors.New("give at least one --node")
	}
	for _, n := range o.Nodes {
		if n == "" || len(n) > rcaMaxNodeBytes {
			return o, fmt.Errorf("--node must be 1 to %d bytes", rcaMaxNodeBytes)
		}
	}
	o.Levels = transfer.UniqueSorted(f.levels)
	if len(o.Levels) == 0 {
		return o, errors.New("give at least one --level")
	}
	for _, l := range o.Levels {
		if !slices.Contains(rcaLevels, l) {
			return o, fmt.Errorf("--level %q is not a stored level (%s)", l, strings.Join(rcaLevels, ", "))
		}
	}
	if pairs := len(o.Nodes) * len(o.Levels); pairs > rcaMaxORPairs {
		return o, fmt.Errorf("%d nodes x %d levels make %d (node, level) pairs; at most %d", len(o.Nodes), len(o.Levels), pairs, rcaMaxORPairs)
	}
	if f.output == "" {
		return o, errors.New("give --output, a directory that does not exist yet")
	}
	o.OutputDir = f.output
	if f.maxRows < 1 || f.maxRows > rcaMaxRowsLimit {
		return o, fmt.Errorf("--max-rows must be 1 to %d", rcaMaxRowsLimit)
	}
	o.MaxRows = f.maxRows
	size, err := config.ParseSize(f.maxBytes)
	if err != nil {
		return o, fmt.Errorf("--max-bytes: %w", err)
	}
	if size < rcaMinMaxBytes {
		return o, errors.New("--max-bytes must be at least 1KiB")
	}
	o.MaxBytes = int64(size) // #nosec G115 -- ParseSize refuses values beyond int64
	if f.timeout <= 0 {
		return o, errors.New("--timeout must be greater than 0")
	}
	o.Timeout = f.timeout
	o.MaxORPairs = rcaMaxORPairs
	return o, nil
}

// parseRCATime accepts RFC3339 with any offset and returns UTC. Precision finer than a
// millisecond is refused rather than rounded, because the stored timestamps are milliseconds.
func parseRCATime(flag, value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, fmt.Errorf("give %s as an RFC3339 time", flag)
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s %q is not an RFC3339 time", flag, value)
	}
	// The same check the server applies to a query's time range.
	if err = timestamp.Check(t); err != nil {
		return time.Time{}, fmt.Errorf("%s %q: %w; give at most 3 fractional digits, between 1677 and 2262", flag, value, err)
	}
	return t.UTC(), nil
}

func newRCAClient() (*resty.Client, error) {
	// A liaison never redirects; following one could send the credentials somewhere else.
	client := resty.New().SetRedirectPolicy(resty.NoRedirectPolicy())
	if !enableTLS {
		return client, nil
	}
	tlsConfig := &tls.Config{
		// #nosec G402 -- only when the user passes --insecure
		InsecureSkipVerify: insecure,
	}
	if cert != "" {
		pem, err := os.ReadFile(cert)
		if err != nil {
			return nil, fmt.Errorf("--cert: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("--cert: no certificate found")
		}
		tlsConfig.RootCAs = pool
	}
	client.SetTLSClientConfig(tlsConfig)
	return client, nil
}

// rcaBaseAddr is the address requests are sent to: userinfo kept (net/http turns it into
// Basic auth), query string, fragment and trailing slash dropped so paths can be appended.
func rcaBaseAddr(addr string) string {
	if i := strings.IndexAny(addr, "?#"); i >= 0 {
		addr = addr[:i]
	}
	return strings.TrimRight(addr, "/")
}

// rcaSecrets lists every form of a credential that must not reach stderr or the manifest.
func rcaSecrets(addr, authHeader string) []string {
	secrets := rca.AddrSecrets(addr)
	secrets = append(secrets, username, password, viper.GetString("username"), viper.GetString("password"))
	if authHeader != "" {
		secrets = append(secrets, authHeader, strings.TrimPrefix(authHeader, "Basic "))
	}
	if u := username; u != "" {
		secrets = append(secrets, base64.StdEncoding.EncodeToString([]byte(u+":"+password)))
	}
	return secrets
}
