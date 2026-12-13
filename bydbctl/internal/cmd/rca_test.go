// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses
// this file to you under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License. You may
// obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package cmd

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
)

// rcaExitIncomplete is the exit code of a collection that finished but cannot claim complete
// evidence (a cap was hit or a requested node has no rows). The contract on apache/skywalking#14223
// said 6; #1487 has since given 6 to ExitResume, so rca uses the first free code.
const rcaExitIncomplete = 8

// rcaWideTimes are the timestamps of the rows in testdata/rca/query-wide.json.
var rcaWideTimes = []time.Time{
	time.Date(2026, 11, 18, 10, 0, 10, 0, time.UTC),
	time.Date(2026, 11, 18, 10, 0, 20, 0, time.UTC),
	time.Date(2026, 11, 18, 10, 0, 30, 0, time.UTC),
	time.Date(2026, 11, 18, 10, 0, 40, 0, time.UTC),
	time.Date(2026, 11, 18, 10, 0, 50, 0, time.UTC),
}

func rcaCoveredUntil(t *testing.T, art map[string]any) time.Time {
	t.Helper()
	until, ok := art["covered_until"].(string)
	require.True(t, ok, "covered_until missing: %v", art)
	got, err := time.Parse(time.RFC3339Nano, until)
	require.NoError(t, err)
	return got
}

var rcaCSVHeader = []string{
	"log_id", "timestamp_unix_nano", "node_id", "node_type", "module", "level",
	"grpc_address", "http_address", "message", "fields", "fields_encoding",
}

// rcaFakeLiaison serves the three REST calls rca collect makes, from the files in testdata/rca.
type rcaFakeLiaison struct {
	t            *testing.T
	queryStarted chan struct{}
	queryFile    string
	redirectTo   string
	queries      [][]byte
	requests     []string
	groupStatus  int
	streamStatus int
	mu           sync.Mutex
	stallQuery   bool
	stallMidBody bool
	bigSchema    bool
	echoAuth     bool
	ignoreLimit  bool
}

func newRCAFakeLiaison(t *testing.T, queryFile string) (*rcaFakeLiaison, *httptest.Server) {
	f := &rcaFakeLiaison{t: t, queryFile: queryFile, groupStatus: http.StatusOK, streamStatus: http.StatusOK}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *rcaFakeLiaison) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, r.Method+" "+r.URL.Path)
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case f.redirectTo != "":
		//nolint:gosec // G710: a test server redirecting on purpose, to check it is not followed.
		http.Redirect(w, r, f.redirectTo+r.URL.Path, http.StatusTemporaryRedirect)
	case f.echoAuth:
		// A server error that echoes the credentials it received, the worst case for leaks.
		w.WriteHeader(http.StatusInternalServerError)
		//nolint:gosec // G705: a test server echoing the request on purpose, to try to leak it.
		_, _ = fmt.Fprintf(w, `{"code":13,"message":"rejected %s %s with Authorization %q"}`, r.Method, r.URL.String(), r.Header.Get("Authorization"))
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/group/schema/_monitoring_log":
		f.serveFile(w, f.groupStatus, "group.json")
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stream/schema/_monitoring_log/log" && f.bigSchema:
		// Just over the 1 MiB schema response bound.
		_, _ = w.Write([]byte(`{"stream":{"metadata":{"name":"log","group":"_monitoring_log"},"pad":"` + strings.Repeat("p", 1<<20) + `"}}`))
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stream/schema/_monitoring_log/log":
		f.serveFile(w, f.streamStatus, "stream.json")
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stream/data":
		body, err := io.ReadAll(r.Body)
		require.NoError(f.t, err)
		f.mu.Lock()
		f.queries = append(f.queries, body)
		f.mu.Unlock()
		if f.stallQuery {
			// Hold the query open until the client gives up, so the test can cancel mid-request.
			close(f.queryStarted)
			<-r.Context().Done()
			return
		}
		if f.stallMidBody {
			// Send half a response, then stall: the cancel lands while the body is being read.
			_, _ = w.Write([]byte(`{"elements":[{"elementId":"e1","timestamp":"2026-11-18T10:01:00Z",`))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			close(f.queryStarted)
			<-r.Context().Done()
			return
		}
		f.serveQuery(w, body)
	default:
		http.Error(w, `{"code":5,"message":"not found"}`, http.StatusNotFound)
	}
}

func (f *rcaFakeLiaison) serveFile(w http.ResponseWriter, status int, name string) {
	if status != http.StatusOK {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"code":5,"message":"resource not found"}`))
		return
	}
	b, err := os.ReadFile(filepath.Join("testdata", "rca", name))
	require.NoError(f.t, err)
	_, _ = w.Write(b)
}

// serveQuery applies the request's limit, as the server does, and returns the rest unchanged.
func (f *rcaFakeLiaison) serveQuery(w http.ResponseWriter, reqBody []byte) {
	var req struct {
		Limit int `json:"limit"`
	}
	require.NoError(f.t, json.Unmarshal(reqBody, &req))
	b, err := os.ReadFile(filepath.Join("testdata", "rca", f.queryFile))
	require.NoError(f.t, err)
	var resp struct {
		Elements []json.RawMessage `json:"elements"`
	}
	require.NoError(f.t, json.Unmarshal(b, &resp))
	if !f.ignoreLimit && req.Limit > 0 && len(resp.Elements) > req.Limit {
		resp.Elements = resp.Elements[:req.Limit]
	}
	out, err := json.Marshal(resp)
	require.NoError(f.t, err)
	_, _ = w.Write(out)
}

func (f *rcaFakeLiaison) lastQuery() map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotEmpty(f.t, f.queries, "no query was sent")
	var q map[string]any
	require.NoError(f.t, json.Unmarshal(f.queries[len(f.queries)-1], &q))
	return q
}

type rcaRun struct {
	stderr string
	exit   int
}

// runRCA runs "rca collect" through a fresh root command, like analyze_native_test.go, and turns
// the returned error into the exit code the real binary would use (-1 for an error without one).
func runRCA(t *testing.T, addr string, args ...string) rcaRun {
	t.Helper()
	return runRCAWithCancel(t, nil, addr, args...)
}

// runRCAWithCancel cancels the command's context once cancelOn is closed (or after 10s, so a
// broken test cannot hang); a nil cancelOn never cancels.
func runRCAWithCancel(t *testing.T, cancelOn <-chan struct{}, addr string, args ...string) rcaRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if cancelOn != nil {
		go func() {
			select {
			case <-cancelOn:
			case <-time.After(10 * time.Second):
			}
			cancel()
		}()
	}
	// An empty home keeps the developer's own ~/.bydbctl.yaml out of the test, and shows that
	// rca collect never creates one.
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Cleanup(func() {
		assert.NoFileExists(t, filepath.Join(home, ".bydbctl.yaml"), "rca must not create the config file")
	})
	ResetFlags()
	t.Cleanup(ResetFlags)
	root := &cobra.Command{Use: "root"}
	RootCmdFlags(root)
	full := append([]string{"rca", "collect", "-a", addr}, args...)
	SetTestArgs(full)
	root.SetArgs(full)
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	err := root.ExecuteContext(ctx)
	run := rcaRun{stderr: stderr.String()}
	var exitErr *exitcode.ExitError
	switch {
	case err == nil:
		run.exit = 0
	case errors.As(err, &exitErr):
		run.exit = exitErr.Code
		run.stderr += exitErr.Error()
	default:
		run.exit = -1
		run.stderr += err.Error()
	}
	return run
}

func rcaWindowArgs(out string) []string {
	return []string{
		"--source", "native-log",
		"--start", "2026-11-18T10:00:00Z", "--end", "2026-11-18T10:05:00Z",
		"--output", out,
	}
}

// readRCAManifest checks the workspace part of manifest.json and returns its only source
// entry, which is what a collection records.
func readRCAManifest(t *testing.T, dir string) map[string]any {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(b, &m))
	assert.Equal(t, "rca.workspace.v1", m["workspace_version"])
	assert.Equal(t, true, m["private"])
	assert.NotEmpty(t, m["created_at"])
	sources, ok := m["sources"].([]any)
	require.True(t, ok, "manifest has no sources list: %v", m)
	require.Len(t, sources, 1)
	src, ok := sources[0].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "native-log-1", src["id"])
	assert.Equal(t, "native-log", src["source"])
	return src
}

func rcaArtifact(t *testing.T, m map[string]any) map[string]any {
	t.Helper()
	arts, ok := m["artifacts"].([]any)
	require.True(t, ok, "manifest has no artifacts list: %v", m)
	require.Len(t, arts, 1)
	art, ok := arts[0].(map[string]any)
	require.True(t, ok)
	return art
}

func rcaNodeStatus(t *testing.T, art map[string]any, node string) string {
	t.Helper()
	cov, ok := art["node_coverage"].(map[string]any)
	require.True(t, ok, "artifact has no node_coverage: %v", art)
	n, ok := cov[node].(map[string]any)
	require.True(t, ok, "no node_coverage entry for %s", node)
	s, _ := n["status"].(string)
	return s
}

// readRCACSV reads native-logs.csv back with encoding/csv and csvfmt.DecodeCell, the way a
// downstream reader would, and returns one map per record.
func readRCACSV(t *testing.T, dir string) []map[string]string {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, "native-logs.csv"))
	require.NoError(t, err)
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)
	require.NotEmpty(t, rows)
	require.Equal(t, rcaCSVHeader, rows[0])
	out := make([]map[string]string, 0, len(rows)-1)
	for _, row := range rows[1:] {
		rec := make(map[string]string, len(row))
		for i, cell := range row {
			v, isNull, decErr := csvfmt.DecodeCell(cell, csvfmt.ValueString)
			require.NoError(t, decErr, "column %s", rcaCSVHeader[i])
			if isNull {
				rec[rcaCSVHeader[i]] = csvfmt.NullCell
				continue
			}
			rec[rcaCSVHeader[i]] = v.(string)
		}
		out = append(out, rec)
	}
	return out
}

func assertRCAMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	fi, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, want, fi.Mode().Perm(), path)
}

func TestRCANativeLogCollect(t *testing.T) {
	t.Run("complete window keeps every value", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "--level", "warn")...)
		require.Equal(t, 0, run.exit, run.stderr)

		assertRCAMode(t, out, 0o700)
		assertRCAMode(t, filepath.Join(out, "manifest.json"), 0o600)
		assertRCAMode(t, filepath.Join(out, "native-logs.csv"), 0o600)
		entries, err := os.ReadDir(out)
		require.NoError(t, err)
		require.Len(t, entries, 2, "only manifest.json and native-logs.csv, no temp files")

		if raw, readErr := os.ReadFile(filepath.Join(out, "manifest.json")); readErr == nil {
			t.Logf("manifest.json from the fixtures:\n%s", raw)
		}
		m := readRCAManifest(t, out)
		assert.Equal(t, "ok", m["source_status"])
		assert.Equal(t, "succeeded", m["collection"])
		assert.Equal(t, map[string]any{"first": "2026-11-18T10:01:00.000Z", "last": "2026-11-18T10:02:30.000Z"}, m["observed"],
			"the time of the first and the last record, not the requested window")
		art := rcaArtifact(t, m)
		assert.Equal(t, "native-log-1/native-logs.csv", art["id"])
		assert.Equal(t, true, art["private"])
		assert.Equal(t, "rca.native-log.csv.v1", art["format_version"])
		assert.EqualValues(t, 3, art["records"])
		assert.EqualValues(t, 3, art["fetched_records"])
		assert.Equal(t, "complete", art["result_coverage"])
		assert.Equal(t, "observed", rcaNodeStatus(t, art, "data-0"))

		recs := readRCACSV(t, out)
		require.Len(t, recs, 3)
		assert.Equal(t, "data-0-1794996060-1", recs[0]["log_id"])
		assert.Equal(t, "1794996060000000000", recs[0]["timestamp_unix_nano"])
		assert.Equal(t, `query failed, "sw_trace" unavailable`, recs[0]["message"])
		assert.Equal(t, `{"group":"sw_trace","err":{"code":"Unavailable"}}`, recs[0]["fields"])
		assert.Equal(t, "json", recs[0]["fields_encoding"])

		assert.Equal(t, "line one\nline two\r\nend", recs[1]["message"])
		assert.Equal(t, base64.StdEncoding.EncodeToString([]byte{0x81, 0x9f, 0x00, 0x00, 0xff}), recs[1]["fields"])
		assert.Equal(t, "base64", recs[1]["fields_encoding"])

		assert.Equal(t, `\N`, recs[2]["message"], "a message that is literally \\N is not a null")
		assert.Equal(t, "{\"auth\":{\"token\":\"FAKE-SECRET-not-real\"},\r\n \"retry\":2}", recs[2]["fields"])
		assert.Equal(t, "json", recs[2]["fields_encoding"])

		q := fake.lastQuery()
		assert.EqualValues(t, 900, q["limit"], "default --max-rows")
		assert.Equal(t, []any{"_monitoring_log"}, q["groups"])
		assert.Equal(t, "log", q["name"])
		raw, err := json.Marshal(q["criteria"])
		require.NoError(t, err)
		assert.Contains(t, string(raw), "BINARY_OP_EQ")
		assert.NotContains(t, string(raw), "BINARY_OP_IN", "multi-value IN with AND on entity tags fails on the server")
		assert.Equal(t, []string{
			"GET /api/v1/group/schema/_monitoring_log",
			"GET /api/v1/stream/schema/_monitoring_log/log",
			"POST /api/v1/stream/data",
		}, fake.requests, "two schema reads and one query: nothing else, and no write to the server")
	})

	t.Run("requested node without rows is unknown", func(t *testing.T) {
		_, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--node", "data-1", "--level", "error", "--level", "warn")...)
		require.Equal(t, rcaExitIncomplete, run.exit, run.stderr)
		assert.Contains(t, run.stderr, "data-1")
		art := rcaArtifact(t, readRCAManifest(t, out))
		assert.Equal(t, "complete", art["result_coverage"], "the result was not cut off")
		assert.Equal(t, "observed", rcaNodeStatus(t, art, "data-0"))
		assert.Equal(t, "unknown", rcaNodeStatus(t, art, "data-1"))
	})

	t.Run("max rows reached is partial", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "--level", "warn", "--max-rows", "2")...)
		require.Equal(t, rcaExitIncomplete, run.exit, run.stderr)
		assert.EqualValues(t, 2, fake.lastQuery()["limit"])
		art := rcaArtifact(t, readRCAManifest(t, out))
		assert.Equal(t, "partial", art["result_coverage"])
		assert.EqualValues(t, 2, art["records"])
		until, ok := art["covered_until"].(string)
		require.True(t, ok, "covered_until missing: %v", art)
		got, err := time.Parse(time.RFC3339Nano, until)
		require.NoError(t, err)
		assert.True(t, got.Equal(time.Date(2026, 11, 18, 10, 2, 30, 0, time.UTC)), "covered_until %s: L3 shares L2's millisecond", until)
	})

	t.Run("missing schema fails without an artifact", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		fake.groupStatus = http.StatusNotFound
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		m := readRCAManifest(t, out)
		assert.Equal(t, "schema_missing", m["source_status"])
		assert.Equal(t, "failed", m["collection"])
		assert.Empty(t, m["artifacts"])
		assert.NoFileExists(t, filepath.Join(out, "native-logs.csv"))
		assert.Empty(t, fake.queries, "no query after a failed schema read")
	})

	t.Run("row outside the window is an error", func(t *testing.T) {
		_, srv := newRCAFakeLiaison(t, "query-l1-l4.json")
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "--level", "warn")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		m := readRCAManifest(t, out)
		assert.Equal(t, "error", m["source_status"])
		assert.Equal(t, "failed", m["collection"])
		assert.NoFileExists(t, filepath.Join(out, "native-logs.csv"))
	})

	t.Run("existing output is refused and untouched", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		out := filepath.Join(t.TempDir(), "incident")
		require.NoError(t, os.Mkdir(out, 0o755))
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error")...)
		require.Equal(t, exitcode.ExitPreflight, run.exit, run.stderr)
		entries, err := os.ReadDir(out)
		require.NoError(t, err)
		assert.Empty(t, entries)
		assert.Empty(t, fake.queries)
	})

	t.Run("offsets are normalized to UTC", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, "--source", "native-log",
			"--start", "2026-11-18T15:30:00+05:30", "--end", "2026-11-18T10:05:00.500Z",
			"--output", out, "--node", "data-0", "--level", "error", "--level", "warn")
		require.Equal(t, 0, run.exit, run.stderr)
		tr, ok := fake.lastQuery()["timeRange"].(map[string]any)
		require.True(t, ok)
		begin, err := time.Parse(time.RFC3339Nano, tr["begin"].(string))
		require.NoError(t, err)
		end, err := time.Parse(time.RFC3339Nano, tr["end"].(string))
		require.NoError(t, err)
		assert.True(t, begin.Equal(time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)), "begin %s", begin)
		assert.True(t, end.Equal(time.Date(2026, 11, 18, 10, 5, 0, 500_000_000, time.UTC)), "end %s", end)
	})

	t.Run("unreachable endpoint fails without an artifact", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		addr := srv.URL
		srv.Close()
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, addr, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		m := readRCAManifest(t, out)
		assert.Equal(t, "unreachable", m["source_status"])
		assert.Equal(t, "failed", m["collection"])
		assert.NoFileExists(t, filepath.Join(out, "native-logs.csv"))
	})

	t.Run("cancel during the query leaves no success marker", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		fake.stallQuery = true
		fake.queryStarted = make(chan struct{})
		out := filepath.Join(t.TempDir(), "incident")
		start := time.Now()
		run := runRCAWithCancel(t, fake.queryStarted, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		assert.Less(t, time.Since(start), 10*time.Second, "cancel must end the run, not the timeout")
		m := readRCAManifest(t, out)
		assert.Equal(t, "canceled", m["collection"])
		assert.Empty(t, m["artifacts"])
		entries, err := os.ReadDir(out)
		require.NoError(t, err)
		require.Len(t, entries, 1, "only manifest.json: no CSV, no temp files")
		assert.Equal(t, "manifest.json", entries[0].Name())
	})

	t.Run("byte cap writes whole records only", func(t *testing.T) {
		_, srv := newRCAFakeLiaison(t, "query-wide.json")
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "--max-bytes", "1KiB")...)
		require.Equal(t, rcaExitIncomplete, run.exit, run.stderr)
		assert.Contains(t, run.stderr, "--max-bytes")
		fi, err := os.Stat(filepath.Join(out, "native-logs.csv"))
		require.NoError(t, err)
		assert.LessOrEqual(t, fi.Size(), int64(1024), "the limit includes the header")
		recs := readRCACSV(t, out)
		require.Len(t, recs, 2, "header + two 420-byte rows fit in 1 KiB, the third does not")
		assert.Equal(t, "data-0-wide-1", recs[0]["log_id"])
		assert.Equal(t, "data-0-wide-2", recs[1]["log_id"])
		art := rcaArtifact(t, readRCAManifest(t, out))
		assert.Equal(t, "partial", art["result_coverage"])
		assert.EqualValues(t, 2, art["records"])
		assert.EqualValues(t, 5, art["fetched_records"])
		assert.EqualValues(t, fi.Size(), art["bytes"])
		assert.True(t, rcaCoveredUntil(t, art).Equal(rcaWideTimes[2]), "covered_until is the first row not written")
		assert.Equal(t, "observed", rcaNodeStatus(t, art, "data-0"), "a node cut off by the byte cap still answered")
		node, ok := art["node_coverage"].(map[string]any)["data-0"].(map[string]any)
		require.True(t, ok)
		assert.EqualValues(t, 5, node["fetched_records"])
		assert.EqualValues(t, 2, node["records"], "but only two of its rows are in the CSV")
	})

	t.Run("both caps: the byte cap's earlier time wins", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-wide.json")
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "--max-bytes", "1KiB", "--max-rows", "4")...)
		require.Equal(t, rcaExitIncomplete, run.exit, run.stderr)
		assert.EqualValues(t, 4, fake.lastQuery()["limit"])
		assert.Contains(t, run.stderr, "--max-rows 4 was reached too")
		art := rcaArtifact(t, readRCAManifest(t, out))
		assert.EqualValues(t, 4, art["fetched_records"])
		assert.EqualValues(t, 2, art["records"])
		assert.True(t, rcaCoveredUntil(t, art).Equal(rcaWideTimes[2]), "10:00:30 from the byte cap, not 10:00:40 from the row cap")
	})

	t.Run("oversized schema response is refused", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		fake.bigSchema = true
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		m := readRCAManifest(t, out)
		assert.Equal(t, "response_too_large", m["source_status"])
		assert.Empty(t, fake.queries, "no query after a refused schema response")
		assert.NoFileExists(t, filepath.Join(out, "native-logs.csv"))
	})

	t.Run("timeout ends a stalled query", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		fake.stallQuery = true
		fake.queryStarted = make(chan struct{})
		out := filepath.Join(t.TempDir(), "incident")
		start := time.Now()
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "--timeout", "300ms")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		assert.Less(t, time.Since(start), 5*time.Second)
		m := readRCAManifest(t, out)
		assert.Equal(t, "timeout", m["source_status"])
		assert.Equal(t, "failed", m["collection"])
		assert.NoFileExists(t, filepath.Join(out, "native-logs.csv"))
	})

	t.Run("cancel while the body is being read", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		fake.stallMidBody = true
		fake.queryStarted = make(chan struct{})
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCAWithCancel(t, fake.queryStarted, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		m := readRCAManifest(t, out)
		assert.Equal(t, "canceled", m["collection"])
		entries, err := os.ReadDir(out)
		require.NoError(t, err)
		require.Len(t, entries, 1, "only manifest.json")
	})

	t.Run("credentials never reach stderr or the manifest", func(t *testing.T) {
		const user, pass, token = "zq-user-41", "zq-pass-77", "zq-token-13" //nolint:gosec // G101: fake credentials.
		basic := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		fake.echoAuth = true
		check := func(name string, run rcaRun, out string, secrets ...string) {
			require.Equal(t, exitcode.ExitRuntime, run.exit, "%s: %s", name, run.stderr)
			raw, err := os.ReadFile(filepath.Join(out, "manifest.json"))
			require.NoError(t, err, name)
			for _, secret := range secrets {
				assert.NotContains(t, run.stderr, secret, name)
				assert.NotContains(t, string(raw), secret, name)
			}
		}
		u, err := url.Parse(srv.URL)
		require.NoError(t, err)
		u.User = url.UserPassword(user, pass)
		u.RawQuery = "token=" + token
		out := filepath.Join(t.TempDir(), "incident")
		check("userinfo and query", runRCA(t, u.String(), append(rcaWindowArgs(out), "--node", "data-0", "--level", "error")...),
			out, user, pass, token, basic)

		const user2, pass2 = "zq-user-52", "zq-pass-88" //nolint:gosec // G101: fake credentials.
		basic2 := base64.StdEncoding.EncodeToString([]byte(user2 + ":" + pass2))
		out = filepath.Join(t.TempDir(), "incident")
		check("-u/-p", runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "-u", user2, "-p", pass2)...),
			out, user2, pass2, basic2)
	})

	t.Run("more rows than the limit is a server error", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		fake.ignoreLimit = true
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "--level", "warn", "--max-rows", "2")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		m := readRCAManifest(t, out)
		assert.Equal(t, "error", m["source_status"])
		assert.NoFileExists(t, filepath.Join(out, "native-logs.csv"))
	})

	t.Run("a redirect is not followed", func(t *testing.T) {
		var hits int
		var mu sync.Mutex
		other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			mu.Lock()
			hits++
			mu.Unlock()
		}))
		t.Cleanup(other.Close)
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		fake.redirectTo = other.URL
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "-u", "zq-user", "-p", "zq-pass")...)
		require.Equal(t, exitcode.ExitRuntime, run.exit, run.stderr)
		mu.Lock()
		assert.Zero(t, hits, "the credentials must not travel to the redirect target")
		mu.Unlock()
		assert.Equal(t, "error", readRCAManifest(t, out)["source_status"])
		assert.NotContains(t, run.stderr, other.URL)
	})

	t.Run("a fragment in the address is not sent as a path", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		out := filepath.Join(t.TempDir(), "incident")
		run := runRCA(t, srv.URL+"/#section", append(rcaWindowArgs(out), "--node", "data-0", "--level", "error", "--level", "warn")...)
		require.Equal(t, 0, run.exit, run.stderr)
		assert.Equal(t, "GET /api/v1/group/schema/_monitoring_log", fake.requests[0])
	})

	t.Run("an address that is not http(s) is refused", func(t *testing.T) {
		for _, addr := range []string{"banyand:17913", "ftp://banyand:17913", "http://"} {
			out := filepath.Join(t.TempDir(), "incident")
			run := runRCA(t, addr, append(rcaWindowArgs(out), "--node", "data-0", "--level", "error")...)
			assert.Equal(t, exitcode.ExitUsage, run.exit, "%s: %s", addr, run.stderr)
			assert.NoDirExists(t, out, addr)
		}
	})

	t.Run("bad flags write nothing", func(t *testing.T) {
		fake, srv := newRCAFakeLiaison(t, "query-l1-l3.json")
		for name, extra := range map[string][]string{
			"no node":          {"--level", "error"},
			"no level":         {"--node", "data-0"},
			"unknown level":    {"--node", "data-0", "--level", "loud"},
			"max rows zero":    {"--node", "data-0", "--level", "error", "--max-rows", "0"},
			"max rows too big": {"--node", "data-0", "--level", "error", "--max-rows", "100001"},
			"long node":        {"--node", strings.Repeat("n", 257), "--level", "error"},
		} {
			out := filepath.Join(t.TempDir(), "incident")
			run := runRCA(t, srv.URL, append(rcaWindowArgs(out), extra...)...)
			assert.Equal(t, exitcode.ExitUsage, run.exit, "%s: %s", name, run.stderr)
			assert.NoDirExists(t, out, name)
		}
		for name, window := range map[string][2]string{
			"start equals end": {"2026-11-18T10:00:00Z", "2026-11-18T10:00:00Z"},
			"start after end":  {"2026-11-18T10:05:00Z", "2026-11-18T10:00:00Z"},
			"sub-millisecond":  {"2026-11-18T10:00:00.500123Z", "2026-11-18T10:05:00Z"},
			"before 1677":      {"1600-01-01T00:00:00Z", "2026-11-18T10:05:00Z"},
			"after 2262":       {"2026-11-18T10:00:00Z", "2263-01-01T00:00:00Z"},
		} {
			out := filepath.Join(t.TempDir(), "incident")
			run := runRCA(t, srv.URL, "--source", "native-log", "--start", window[0], "--end", window[1],
				"--output", out, "--node", "data-0", "--level", "error")
			assert.Equal(t, exitcode.ExitUsage, run.exit, "%s: %s", name, run.stderr)
			assert.NoDirExists(t, out, name)
		}
		assert.Empty(t, fake.queries, "a usage error sends no request")
	})
}
