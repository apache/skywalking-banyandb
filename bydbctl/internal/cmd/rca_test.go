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

package cmd_test

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/bydbctl/internal/cmd"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/importer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

const rcaHeader = "name,labels,pod_name,agent_id,timestamp,value\n"

var rcaStart = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

type rcaEntry struct {
	ResultCoverage string
	History        string
	SampleTimes    string
	Tool           string
	Scope          struct {
		Start, End string
		Pods       []string
	}
	Pods   []rcaPod
	Files  []manifest.File
	Limits struct{ MaxBytes, MaxReplyBytes int64 }
}

type rcaPod struct {
	Observations *struct {
		MedianInterval string
		Gaps           []struct{ Start, End string }
	}
	Pod, Status, Reason, First, Last, CutFrom, RequestedAt, AnsweredAt string
	Rows                                                               int
}

func at(sec int) string { return rcaStart.Add(time.Duration(sec) * time.Second).Format(time.RFC3339) }

// rcaSeries is one series as the proxy writes it, with the value i for the i-th time.
func rcaSeries(pod, agent, name string, secs ...int) string {
	points := make([]string, 0, len(secs))
	for i, s := range secs {
		points = append(points, fmt.Sprintf(`{"timestamp":%q,"value":%d}`, at(s), i))
	}
	return fmt.Sprintf(`{"agent_id":%q,"data":[%s],"description":"","labels":{"pod_name":%q},"name":%q,"pod_name":%q}`,
		agent, strings.Join(points, ","), pod, name, pod)
}

func rcaReply(series ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "["+strings.Join(series, ",")+"]") }
}

// rcaProxy answers for each pod with its handler.
func rcaProxy(t *testing.T, pods map[string]http.HandlerFunc) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/metrics-windows" || q.Get("start_time") != at(0) || q.Get("end_time") != at(100) {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		pods[q.Get("pod_name")](w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func runRCA(t *testing.T, args ...string) (int, string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	defer func() { require.NoFileExists(t, filepath.Join(home, ".bydbctl.yaml")) }()
	root := &cobra.Command{Use: "root", SilenceErrors: true, SilenceUsage: true}
	cmd.RootCmdFlags(root)
	t.Cleanup(cmd.ResetFlags)
	args = append([]string{"rca", "collect"}, args...)
	cmd.SetTestArgs(args)
	root.SetArgs(args)
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	err := root.ExecuteContext(context.Background())
	require.Error(t, err, "it never exits 0")
	var exit *exitcode.ExitError
	if !errors.As(err, &exit) {
		return 1, err.Error()
	}
	return exit.Code, out.String() + err.Error()
}

func collectArgs(proxy, dir string, pods ...string) []string {
	args := []string{"--source", "fodc-metrics", "--fodc", proxy, "--start", at(0), "--end", at(100), "--output", dir}
	for _, p := range pods {
		args = append(args, "--pod", p)
	}
	return args
}

func readRCA(t *testing.T, dir string) (rcaEntry, string) {
	t.Helper()
	m, err := manifest.Read(filepath.Join(dir, manifest.FileName))
	require.NoError(t, err)
	var block struct {
		Sources struct {
			Metrics rcaEntry `json:"fodc_metrics"`
		}
		Version int
	}
	require.NoError(t, json.Unmarshal(m.RCA, &block))
	require.Equal(t, 1, block.Version)
	e := block.Sources.Metrics
	require.Equal(t, "unknown", e.History)
	require.Equal(t, "unverified", e.SampleTimes)
	if len(e.Files) == 0 {
		require.NoDirExists(t, filepath.Join(dir, "rca"))
		return e, ""
	}
	require.Len(t, e.Files, 1)
	path := filepath.Join(dir, filepath.FromSlash(e.Files[0].Path))
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, uint64(len(body)), e.Files[0].Bytes)
	require.Equal(t, manifest.FormatCRC32(crc32.ChecksumIEEE(body)), e.Files[0].CRC32)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	return e, string(body)
}

func rcaRow(pod, agent string, sec, value int) string {
	var b strings.Builder
	w := csv.NewWriter(&b)
	_ = w.Write([]string{
		"up", `{"pod_name":"` + pod + `"}`, pod, agent,
		strconv.FormatInt(rcaStart.Add(time.Duration(sec)*time.Second).UnixNano(), 10), strconv.Itoa(value),
	})
	w.Flush()
	return b.String()
}

func TestRCAMetricWindowCollect(t *testing.T) {
	t.Run("AcceptanceOfTheIssue", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "out")
		proxy := rcaProxy(t, map[string]http.HandlerFunc{
			"a": rcaReply(rcaSeries("a", "agent-a", "up", -1, 0, 50, 80, 95, 100)),
			"b": rcaReply(),
		})
		code, out := runRCA(t, collectArgs(proxy, dir, "a", "b", "a")...)
		require.Equal(t, exitcode.ExitIncomplete, code, out)
		require.NotContains(t, out, proxy)
		e, body := readRCA(t, dir)
		require.Equal(t, rcaHeader+rcaRow("a", "agent-a", 0, 1)+rcaRow("a", "agent-a", 50, 2)+
			rcaRow("a", "agent-a", 80, 3)+rcaRow("a", "agent-a", 95, 4), body)
		require.Equal(t, "unknown", e.ResultCoverage)
		require.Equal(t, []string{"a", "b"}, e.Scope.Pods, "a repeated pod counts once")
		require.Equal(t, []string{at(0), at(100)}, []string{e.Scope.Start, e.Scope.End})
		require.EqualValues(t, 32<<20, e.Limits.MaxBytes)
		require.Equal(t, "bydbctl "+version.Parse(), e.Tool)
		require.Len(t, e.Pods, 2)
		a, b := e.Pods[0], e.Pods[1]
		require.Equal(t, []any{"observed", 4, at(0), at(95), ""}, []any{a.Status, a.Rows, a.First, a.Last, a.CutFrom})
		require.Equal(t, "30s", a.Observations.MedianInterval)
		require.Len(t, a.Observations.Gaps, 1)
		require.Equal(t, []string{at(0), at(50)}, []string{a.Observations.Gaps[0].Start, a.Observations.Gaps[0].End})
		require.Equal(t, []any{"no_samples", 0}, []any{b.Status, b.Rows})
		require.LessOrEqual(t, a.RequestedAt, a.AnsweredAt)
		raw, err := os.ReadFile(filepath.Join(dir, manifest.FileName))
		require.NoError(t, err)
		require.NotContains(t, string(raw), strings.TrimPrefix(proxy, "http://"))
		info, err := os.Stat(dir)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
	})

	t.Run("NoRowsNoFile", func(t *testing.T) {
		dir := t.TempDir()
		code, out := runRCA(t, collectArgs(rcaProxy(t, map[string]http.HandlerFunc{
			"a": rcaReply(rcaSeries("a", "x", "up", -5, 100)),
		}), dir, "a")...)
		require.Equal(t, exitcode.ExitIncomplete, code, out)
		e, _ := readRCA(t, dir)
		require.Empty(t, e.Files)
		require.Equal(t, "no_samples", e.Pods[0].Status, "a late reply to another window")
	})

	t.Run("MissingScrapes", func(t *testing.T) {
		dir := t.TempDir()
		proxy := rcaProxy(t, map[string]http.HandlerFunc{
			"one":   rcaReply(rcaSeries("one", "x", "up", 0, 10, 20, 30), rcaSeries("one", "x", "cpu", 0, 10, 30)),
			"other": rcaReply(rcaSeries("other", "x", "up", 0, 20, 40, 60)),
			// The latest value with the time of the reply, for an earlier scrape.
			"late": rcaReply(rcaSeries("late", "x", "up", 99)),
		})
		code, out := runRCA(t, collectArgs(proxy, dir, "one", "other", "late")...)
		require.Equal(t, exitcode.ExitIncomplete, code, out)
		e, _ := readRCA(t, dir)
		require.Equal(t, "unknown", e.ResultCoverage)
		require.Equal(t, 7, e.Pods[0].Rows)
		for i, interval := range []string{"10s", "20s"} {
			require.Equal(t, interval, e.Pods[i].Observations.MedianInterval)
			require.Empty(t, e.Pods[i].Observations.Gaps, "hints cannot see it")
		}
		require.Equal(t, 1, e.Pods[2].Rows)
		require.Nil(t, e.Pods[2].Observations)
	})

	t.Run("ByteLimit", func(t *testing.T) {
		secs := make([]int, 20)
		want := rcaHeader
		for i := range secs {
			secs[i] = i
			want += rcaRow("a", "x", i, i)
		}
		proxy := rcaProxy(t, map[string]http.HandlerFunc{
			"a":    rcaReply(rcaSeries("a", "x", "up", secs...)),
			"b":    rcaReply(rcaSeries("b", "y", "up", 1)),
			"none": rcaReply(),
			"bad":  func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) },
			"big":  rcaReply(rcaSeries("big", "z", strings.Repeat("n", 2048), 1)),
		})
		run := func(limit int, pods ...string) (rcaEntry, string) {
			dir := t.TempDir()
			code, out := runRCA(t, append(collectArgs(proxy, dir, pods...), "--max-bytes", strconv.Itoa(limit))...)
			require.Equal(t, exitcode.ExitIncomplete, code, out)
			return readRCA(t, dir)
		}
		e, body := run(len(want), "a")
		require.Equal(t, want, body)
		require.Equal(t, "unknown", e.ResultCoverage)

		e, body = run(len(want)-1, "a")
		require.Equal(t, strings.TrimSuffix(want, rcaRow("a", "x", 19, 19)), body)
		require.Equal(t, []any{"partial", "observed", 19, at(18), at(19)},
			[]any{e.ResultCoverage, e.Pods[0].Status, e.Pods[0].Rows, e.Pods[0].Last, e.Pods[0].CutFrom})

		e, _ = run(len(want)-1, "none", "a")
		require.Equal(t, []string{"partial", "no_samples", "observed", at(19)},
			[]string{e.ResultCoverage, e.Pods[0].Status, e.Pods[1].Status, e.Pods[1].CutFrom})

		all := want + rcaRow("b", "y", 1, 0)
		e, body = run(len(all), "a", "b")
		require.Equal(t, all, body)
		require.Equal(t, "unknown", e.ResultCoverage)
		e, body = run(len(all)-1, "a", "b", "bad")
		require.Equal(t, want, body)
		require.Equal(t, "partial", e.ResultCoverage)
		require.Equal(t, []string{"observed", "over_limit", "csv_bytes"}, []string{e.Pods[0].Status, e.Pods[1].Status, e.Pods[1].Reason})
		require.Equal(t, []string{"failed", "http_error"}, []string{e.Pods[2].Status, e.Pods[2].Reason})

		e, _ = run(1024, "big", "bad")
		require.Empty(t, e.Files)
		require.Equal(t, "over_limit", e.Pods[0].Status)
	})

	t.Run("ReplyLimit", func(t *testing.T) {
		sized := func(pod string, n int) http.HandlerFunc {
			series := rcaSeries(pod, "x", "up", 1)
			return func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, "["+series+strings.Repeat(" ", n-len(series)-2)+"]")
			}
		}
		proxy := rcaProxy(t, map[string]http.HandlerFunc{"a": sized("a", 32<<20), "over": sized("over", 32<<20+1)})
		dir := t.TempDir()
		code, out := runRCA(t, collectArgs(proxy, dir, "a", "over")...)
		require.Equal(t, exitcode.ExitIncomplete, code, out)
		e, _ := readRCA(t, dir)
		require.Equal(t, []string{"observed", "over_limit", "reply_bytes"}, []string{e.Pods[0].Status, e.Pods[1].Status, e.Pods[1].Reason})
	})

	t.Run("BadReplies", func(t *testing.T) {
		pods := map[string]http.HandlerFunc{
			"cut":   func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "["+rcaSeries("cut", "x", "up", 1)) },
			"empty": func(http.ResponseWriter, *http.Request) {},
			"error": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) },
		}
		proxy := rcaProxy(t, pods)
		dir := filepath.Join(t.TempDir(), "out")
		code, out := runRCA(t, collectArgs(proxy, dir, "cut", "empty", "error")...)
		require.Equal(t, exitcode.ExitRuntime, code, out)
		require.NoDirExists(t, dir, "a run without an entry removes the folder it created")

		pods["two"] = rcaReply(rcaSeries("two", "x", "up", 1), rcaSeries("two", "y", "up", 1))
		code, out = runRCA(t, collectArgs(proxy, dir, "cut", "empty", "error", "two")...)
		require.Equal(t, exitcode.ExitIncomplete, code, out)
		e, _ := readRCA(t, dir)
		require.Equal(t, "partial", e.ResultCoverage)
		var got []string
		for _, p := range e.Pods {
			got = append(got, p.Status+" "+p.Reason)
		}
		require.Equal(t, []string{"failed malformed_reply", "failed malformed_reply", "failed http_error", "ambiguous "}, got)
	})

	t.Run("UnreachableProxy", func(t *testing.T) {
		srv := httptest.NewServer(nil)
		srv.Close()
		dir := filepath.Join(t.TempDir(), "out")
		code, out := runRCA(t, collectArgs(strings.Replace(srv.URL, "http://", "http://user:hunter2@", 1), dir, "a")...)
		require.Equal(t, exitcode.ExitPreflight, code, out)
		require.NotContains(t, out, "hunter2")
		require.NotContains(t, out, "metrics-windows", "the URL is not shown")
		require.NoDirExists(t, dir)
	})

	for name, silent := range map[string]http.HandlerFunc{
		"Waiting": func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
		"Reading": func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, "["+rcaSeries("b", "x", "up", 1))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		},
	} {
		t.Run("Timeout"+name, func(t *testing.T) {
			dir := t.TempDir()
			proxy := rcaProxy(t, map[string]http.HandlerFunc{"a": rcaReply(rcaSeries("a", "x", "up", 1)), "b": silent})
			code, out := runRCA(t, append(collectArgs(proxy, dir, "a", "b"), "--timeout", "300ms")...)
			require.Equal(t, exitcode.ExitRuntime, code, out)
			require.Contains(t, out, "--timeout reached")
			requireEmptyDir(t, dir)

			code, out = runRCA(t, append(collectArgs(proxy, dir, "b"), "--timeout", "300ms")...)
			require.Equal(t, exitcode.ExitRuntime, code, out)
			require.Contains(t, out, "--timeout reached", "not that every pod failed")
		})
	}

	t.Run("CtrlC", func(t *testing.T) {
		dir := t.TempDir()
		proxy := rcaProxy(t, map[string]http.HandlerFunc{
			"a": rcaReply(rcaSeries("a", "x", "up", 1)),
			"b": func(_ http.ResponseWriter, r *http.Request) {
				self, _ := os.FindProcess(os.Getpid())
				_ = self.Signal(os.Interrupt)
				<-r.Context().Done()
			},
		})
		code, out := runRCA(t, collectArgs(proxy, dir, "a", "b")...)
		require.Equal(t, exitcode.ExitRuntime, code, out)
		require.Contains(t, out, "stopped")
		requireEmptyDir(t, dir)
	})

	t.Run("FailedWrite", func(t *testing.T) {
		dir := t.TempDir()
		proxy := rcaProxy(t, map[string]http.HandlerFunc{"a": func(w http.ResponseWriter, r *http.Request) {
			_ = os.WriteFile(filepath.Join(dir, "rca"), nil, 0o600) // in the way of the directory
			rcaReply(rcaSeries("a", "x", "up", 1))(w, r)
		}})
		code, out := runRCA(t, collectArgs(proxy, dir, "a")...)
		require.Equal(t, exitcode.ExitRuntime, code, out)
		require.NoFileExists(t, filepath.Join(dir, manifest.FileName))
		require.FileExists(t, filepath.Join(dir, "rca"), "not ours to remove")
	})

	t.Run("AnImportReadsTheFolder", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "out")
		proxy := rcaProxy(t, map[string]http.HandlerFunc{"a": rcaReply(rcaSeries("a", "x", "up", 1))})
		code, out := runRCA(t, collectArgs(proxy, dir, "a")...)
		require.Equal(t, exitcode.ExitIncomplete, code, out)
		art, err := importer.OpenArtifact(context.Background(), dir, true)
		require.NoError(t, err)
		require.Empty(t, art.Manifest.Units)
		code, out = runRCA(t, collectArgs(proxy, dir, "a")...)
		require.Equal(t, exitcode.ExitPreflight, code, out)
		require.Contains(t, out, "already has metrics")
	})

	t.Run("LockedFolder", func(t *testing.T) {
		dir := t.TempDir()
		unlock, err := resume.Lock(filepath.Join(dir, manifest.FileName))
		require.NoError(t, err)
		defer func() { _ = unlock() }()
		code, out := runRCA(t, collectArgs("http://127.0.0.1:1", dir, "a")...)
		require.Equal(t, exitcode.ExitPreflight, code, out)
		require.Contains(t, out, "another bydbctl is using")
	})

	t.Run("MaxBytesTakesAUnit", func(t *testing.T) {
		proxy := rcaProxy(t, map[string]http.HandlerFunc{"a": rcaReply(rcaSeries("a", "x", "up", 1))})
		for _, tc := range []struct {
			args []string
			want int64
		}{
			{want: 32 << 20},
			{args: []string{"--max-bytes", "2048"}, want: 2048},
			{args: []string{"--max-bytes", "1KiB"}, want: 1024},
		} {
			dir := t.TempDir()
			code, out := runRCA(t, append(collectArgs(proxy, dir, "a"), tc.args...)...)
			require.Equal(t, exitcode.ExitIncomplete, code, out)
			e, _ := readRCA(t, dir)
			require.Equal(t, tc.want, e.Limits.MaxBytes, "%v", tc.args)
		}
	})

	t.Run("BadFlags", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "out")
		good := collectArgs("http://127.0.0.1:1", dir, "a")
		for want, args := range map[string][]string{
			"--source must be":   {"--source", "logs"},
			"--level does not":   {"--level", "error"},
			"--nodes does not":   {"--nodes", "127.0.0.1:1"},
			"--fodc":             {"--fodc", "ftp://user:hunter2@x"},
			"--start must be an": {"--start", "2026-12-01T10:00:00.5Z"},
			"--end must be an":   {"--end", "yesterday"},
			"before --end":       {"--start", at(100)},
			"future":             {"--end", time.Now().Add(time.Hour).UTC().Format(time.RFC3339)},
			"--pod is empty":     {"--pod", ""},
			"--max-bytes":        {"--max-bytes", "1023"},
			"--max-bytes: size":  {"--max-bytes", "10XB"},
			"not be negative":    {"--max-bytes", "-1"},
			"--timeout":          {"--timeout", "0s"},
			"--output":           {"--output", ""},
			"--node":             {"--node", "x"},
			"without a query":    {"--fodc", "http://x?user=hunter2"},
			"URL of the FODC":    {"--fodc", "http://x#hunter2"},
			"--group does not":   {"--group", "x"},
			"--addr does":        {"--addr", "http://x"},
			"--config does":      {"--config", "x"},
			"--username does":    {"--username", "x"},
			"--password does":    {"--password", "hunter2"},
		} {
			code, out := runRCA(t, append(append([]string{}, good...), args...)...)
			require.Equal(t, exitcode.ExitUsage, code, out)
			require.Contains(t, out, strings.TrimPrefix(want, "--"))
			require.NotContains(t, out, "hunter2")
		}
		code, out := runRCA(t, collectArgs("http://127.0.0.1:1", dir)...)
		require.Equal(t, exitcode.ExitUsage, code, out)
		require.NoDirExists(t, dir)
	})
}

func requireEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}
