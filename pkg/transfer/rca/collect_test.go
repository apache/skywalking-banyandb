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

package rca

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
)

// collect runs a collection of data-0 into dir from a proxy that answers with handler.
func collect(ctx context.Context, t *testing.T, dir string, handler http.HandlerFunc) error {
	t.Helper()
	srv := httptest.NewServer(handler)
	defer srv.Close()
	proxy, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return CollectMetrics(ctx, Metrics{
		Proxy: proxy, Output: dir, Pods: []string{"data-0"}, Start: windowStart, End: windowEnd, MaxBytes: 1 << 20,
	}, io.Discard)
}

func answer(points ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "["+seriesJSON("a", "up", `{}`, points...)+"]")
	}
}

func TestObserve_AGapIsOverOneAndAHalfIntervals(t *testing.T) {
	var samples []sample
	for _, sec := range []int{0, 10, 10, 20, 30, 45, 61} { // 10s apart, then 15s and 16s
		samples = append(samples, sample{unixNano: windowStart.Add(time.Duration(sec) * time.Second).UnixNano()})
	}
	require.Equal(t, &observations{
		MedianInterval: "10s",
		Gaps:           []gap{{Start: "2026-12-24T10:00:45Z", End: "2026-12-24T10:01:01Z"}},
	}, observe(samples))
	require.Nil(t, observe(samples[1:3]), "one time has no interval")
}

// Whatever step a run was killed at, the next one saves its own samples.
func TestCollectMetrics_AfterAKilledRun(t *testing.T) {
	for _, m := range []string{"", combined} {
		for _, left := range [][]string{
			{"rca/fodc_metrics/.samples.csv.123.tmp"},
			{"rca/fodc_metrics/samples.csv"},
			{"rca/fodc_metrics/samples.csv", ".manifest.json.45.tmp"},
		} {
			dir := t.TempDir()
			if m != "" {
				put(t, dir, manifest.FileName, m)
			}
			for _, name := range left {
				put(t, dir, name, "old")
			}
			err := collect(context.Background(), t, dir, answer(point(1, "7")))
			require.Equal(t, exitcode.ExitIncomplete, exitcode.For(err), "%v", err)
			require.Equal(t, []string{"manifest.json", "rca", "rca/fodc_metrics", samplesPath}, names(t, dir))
			body, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(samplesPath)))
			require.NoError(t, err)
			require.NotContains(t, string(body), "old")
		}
	}
}

func TestCollectMetrics_TheSamplesOfAKilledRunStayUntilThereIsAnEntry(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, samplesPath, "old")
	_, err := (&samplesFile{dir: dir}).finish()
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(dir, filepath.FromSlash(samplesPath)), "the manifest is not written yet")
	err = collect(context.Background(), t, dir, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	require.Equal(t, exitcode.ExitRuntime, exitcode.For(err), "%v", err)
	require.FileExists(t, filepath.Join(dir, filepath.FromSlash(samplesPath)))

	err = collect(context.Background(), t, dir, answer())
	require.Equal(t, exitcode.ExitIncomplete, exitcode.For(err), "%v", err)
	require.Equal(t, []string{"manifest.json"}, names(t, dir), "an entry without files has none")
}

func TestCollectMetrics_AFailedManifestWriteLeavesNothing(t *testing.T) {
	dir := t.TempDir()
	err := collect(context.Background(), t, dir, func(w http.ResponseWriter, r *http.Request) {
		put(t, dir, "manifest.json/in the way", "")
		answer(point(1, "7"))(w, r)
	})
	require.Equal(t, exitcode.ExitRuntime, exitcode.For(err), "%v", err)
	require.ErrorContains(t, err, "manifest.json")
	require.Equal(t, []string{"manifest.json", "manifest.json/in the way"}, names(t, dir))
}

// Only the last sync fails: the new manifest names the samples, so they have to stay.
func TestCollectMetrics_AFailedLastSyncKeepsTheSamples(t *testing.T) {
	skipRoot(t)
	for _, m := range []string{"", combined} {
		dir := t.TempDir()
		if m != "" {
			put(t, dir, manifest.FileName, m)
		}
		err := collect(context.Background(), t, dir, func(w http.ResponseWriter, r *http.Request) {
			_ = os.MkdirAll(filepath.Join(dir, filepath.FromSlash(samplesDir)), 0o700)
			_ = os.Chmod(dir, 0o300) // a rename works, a sync does not
			answer(point(1, "7"))(w, r)
		})
		require.NoError(t, os.Chmod(dir, 0o700))
		require.Equal(t, exitcode.ExitRuntime, exitcode.For(err), "%v", err)
		require.ErrorContains(t, err, "the metrics are saved")
		require.True(t, hasEntry(filepath.Join(dir, manifest.FileName)))
		require.FileExists(t, filepath.Join(dir, filepath.FromSlash(samplesPath)))
	}
}

func TestHasEntry(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, manifest.FileName)
	require.False(t, hasEntry(path))
	put(t, dir, manifest.FileName, combined)
	require.False(t, hasEntry(path))
	put(t, dir, manifest.FileName, `{"rca":{"sources":{"fodc_metrics":{"version":1}}}}`)
	require.True(t, hasEntry(path))
}

// doneOnceWritten ends as soon as a file matching pattern exists.
type doneOnceWritten struct {
	context.Context
	pattern string
}

func (c doneOnceWritten) Err() error {
	if m, _ := filepath.Glob(c.pattern); len(m) > 0 {
		return context.DeadlineExceeded
	}
	return nil
}

func TestCollectMetrics_TimeoutWhileWriting(t *testing.T) {
	points := make([]string, 2)
	for i := range points {
		points[i] = point(1, "1")
	}
	for name, file := range map[string]string{"rows": ".samples.csv.*.tmp", "manifest": "samples.csv"} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "out")
			ctx := doneOnceWritten{context.Background(), filepath.Join(dir, filepath.FromSlash(samplesDir), file)}
			err := collect(ctx, t, dir, answer(points...))
			require.ErrorContains(t, err, "--timeout reached")
			require.Equal(t, exitcode.ExitRuntime, exitcode.For(err))
			require.NoDirExists(t, dir)
		})
	}
}

// The transport sends a request again when the server closes a reused connection.
func TestCollectMetrics_AsksForEachPodOnce(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/moved" { // a redirect has a connection of its own
			http.Redirect(w, r, "/moved", http.StatusFound)
			return
		}
		if requests.Add(1) == 1 {
			_, _ = io.WriteString(w, "[]")
			return
		}
		panic(http.ErrAbortHandler)
	}))
	defer srv.Close()
	proxy, err := url.Parse(srv.URL)
	require.NoError(t, err)
	err = CollectMetrics(context.Background(), Metrics{
		Proxy: proxy, Output: t.TempDir(), Pods: []string{"data-0", "data-1"}, Start: windowStart, End: windowEnd, MaxBytes: 1 << 20,
	}, io.Discard)
	require.Equal(t, exitcode.ExitIncomplete, exitcode.For(err), "%v", err)
	require.EqualValues(t, 2, requests.Load())
}

// A connect that hangs ends with the time of the request or of the run, not with a dial error.
func TestCollectMetrics_AHangingConnectIsUnreachable(t *testing.T) {
	saved := http.DefaultTransport
	defer func() { http.DefaultTransport = saved }()
	run := func(ctx context.Context, dialing func()) error {
		http.DefaultTransport = &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			dialing()
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		return CollectMetrics(ctx, Metrics{Proxy: &url.URL{Scheme: "http", Host: "proxy"}, Output: t.TempDir(), Pods: []string{"a", "b"}}, io.Discard)
	}
	t.Run("timeout of the run", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		err := run(ctx, func() {})
		require.Equal(t, exitcode.ExitPreflight, exitcode.For(err))
		require.ErrorContains(t, err, "within --timeout")
	})
	t.Run("Ctrl-C", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.Equal(t, exitcode.ExitRuntime, exitcode.For(run(ctx, cancel)))
	})
	t.Run("timeout of each request", func(t *testing.T) {
		shortenRequests(t, 50*time.Millisecond)
		require.Equal(t, exitcode.ExitPreflight, exitcode.For(run(context.Background(), func() {})))
	})
}

func shortenRequests(t *testing.T, limit time.Duration) {
	saved := requestTimeout
	requestTimeout = limit
	t.Cleanup(func() { requestTimeout = saved })
}

func TestCollectMetrics_AFailedPodDoesNotStopTheOthers(t *testing.T) {
	for reason, second := range map[string]func(*httptest.Server, *http.Request){
		"timeout":     func(_ *httptest.Server, r *http.Request) { <-r.Context().Done() },
		"unreachable": nil,
	} {
		t.Run(reason, func(t *testing.T) {
			dir := t.TempDir()
			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("pod_name") == "bad" {
					second(srv, r)
					return
				}
				if second == nil {
					_ = srv.Listener.Close() // the next connection is refused
				}
				answer(point(1, "7"))(w, r)
			}))
			defer srv.Close()
			pods := []string{"data-0", "bad"}
			if second != nil {
				shortenRequests(t, time.Second)
				pods = []string{"bad", "data-0"}
			}
			proxy, err := url.Parse(srv.URL)
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = CollectMetrics(ctx, Metrics{
				Proxy: proxy, Output: dir, Pods: pods, Start: windowStart, End: windowEnd, MaxBytes: 1 << 20,
			}, io.Discard)
			require.Equal(t, exitcode.ExitIncomplete, exitcode.For(err), "%v", err)
			body, err := os.ReadFile(filepath.Join(dir, manifest.FileName))
			require.NoError(t, err)
			require.Contains(t, string(body), `"reason": "`+reason+`"`)
			require.FileExists(t, filepath.Join(dir, filepath.FromSlash(samplesPath)))
		})
	}
}

func TestSamplesFile_StopsBetweenRows(t *testing.T) {
	dir := t.TempDir()
	out := &samplesFile{dir: dir, left: 1 << 20}
	defer out.discard()
	ctx := doneOnceWritten{context.Background(), filepath.Join(dir, filepath.FromSlash(samplesDir), "*")}
	rows, err := out.write(ctx, "data-0", &reply{series: []series{{}}, samples: make([]sample, 2)})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, rows)
}

func skipRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() <= 0 {
		t.Skip("needs file permissions")
	}
}

func TestSamplesFile_AFailedSyncLeavesNothing(t *testing.T) {
	skipRoot(t)
	dir := t.TempDir()
	out := &samplesFile{dir: dir, left: 1 << 20}
	_, err := out.write(context.Background(), "data-0", &reply{series: []series{{}}, samples: make([]sample, 1)})
	require.NoError(t, err)
	// Without the read permission the rename works and the sync of the directory does not.
	own := filepath.Join(dir, filepath.FromSlash(samplesDir))
	require.NoError(t, os.Chmod(own, 0o300))
	_, err = out.finish()
	require.Error(t, err)
	require.FileExists(t, out.target())
	out.discard()
	require.Empty(t, names(t, dir))
}

func TestCollectMetrics_TheProxyCannotWriteToTheTerminal(t *testing.T) {
	const evil = `["x\npod data-1: observed, 500 rows\u001b[2J"]`
	for name, handler := range map[string]http.HandlerFunc{
		"reply": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, evil) },
		"header": func(w http.ResponseWriter, _ *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\n \x1b[2J\r\n\r\n")
				_ = conn.Close()
			}
		},
		"long": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `[{"data":[{"timestamp":"`+strings.Repeat("9", 1<<20)+`"}]}]`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(handler)
			defer srv.Close()
			proxy, err := url.Parse(srv.URL)
			require.NoError(t, err)
			var log strings.Builder
			err = CollectMetrics(context.Background(), Metrics{
				Proxy: proxy, Output: t.TempDir(), Pods: []string{"data-0"}, Start: windowStart, End: windowEnd, MaxBytes: 1 << 20,
			}, &log)
			require.Equal(t, exitcode.ExitRuntime, exitcode.For(err), "%v", err)
			require.Equal(t, 1, strings.Count(log.String(), "\n"))
			require.NotContains(t, log.String(), "\x1b")
			require.Less(t, log.Len(), 400)
		})
	}
}

func TestPrintable(t *testing.T) {
	require.Equal(t, "a?b?c?[2J é", printable(errors.New("a\nb\u009bc\x1b[2J é")))
}
