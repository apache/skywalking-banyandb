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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// oneRowQuery is a hand-written response with one valid row for node n1, level error.
const oneRowQuery = `{"elements":[{"elementId":"e1","timestamp":"2026-11-18T10:01:00Z","tagFamilies":[` +
	`{"name":"searchable","tags":[{"key":"node_id","value":{"str":{"value":"n1"}}},` +
	`{"key":"level","value":{"str":{"value":"error"}}},{"key":"log_id","value":{"str":{"value":"n1-1"}}}]}]}]}`

func newCollectServer(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case groupSchemaPath:
			_, _ = w.Write([]byte(`{"group":{"metadata":{"name":"_monitoring_log"}}}`))
		case streamSchemaPath:
			_, _ = w.Write([]byte(`{"stream":{"metadata":{"group":"_monitoring_log","name":"log","modRevision":"7"}}}`))
		case streamQueryPath:
			_, _ = w.Write([]byte(oneRowQuery))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func collectOptions(t *testing.T, addr string) Options {
	return Options{
		Client:    resty.New(),
		Addr:      addr,
		Start:     time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC),
		End:       time.Date(2026, 11, 18, 10, 5, 0, 0, time.UTC),
		Nodes:     []string{"n1"},
		Levels:    []string{"error"},
		OutputDir: filepath.Join(t.TempDir(), "incident"),
		MaxRows:   10,
		MaxBytes:  1 << 20,
		Timeout:   10 * time.Second,
	}
}

func TestCollectRefusesAnOversizedQueryResponse(t *testing.T) {
	old := maxQueryResponseBytes
	maxQueryResponseBytes = len(oneRowQuery) - 1
	t.Cleanup(func() { maxQueryResponseBytes = old })

	o := collectOptions(t, newCollectServer(t).URL)
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.Error(t, res.Err)
	assert.Equal(t, SourceTooLarge, res.Source.SourceStatus)
	assert.Equal(t, CollectionFailed, res.Source.Collection)
	assert.NoFileExists(t, filepath.Join(o.OutputDir, NativeLogFile))
	assert.FileExists(t, filepath.Join(o.OutputDir, ManifestFile))
}

// If manifest.json cannot be written, the CSV must not stay behind looking like evidence.
func TestCollectRemovesTheCSVWhenTheManifestFails(t *testing.T) {
	old := writeManifestFile
	writeManifestFile = func(string, string, []byte) (bool, error) { return false, errors.New("disk full") }
	t.Cleanup(func() { writeManifestFile = old })

	o := collectOptions(t, newCollectServer(t).URL)
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.Error(t, res.Err)
	assert.Contains(t, res.Err.Error(), "disk full")
	entries, err := os.ReadDir(o.OutputDir)
	require.NoError(t, err)
	assert.Empty(t, entries, "no CSV, no manifest, no temp files")
}

// The rename can succeed and the directory sync after it fail: the manifest is then on disk
// while the CSV is removed, so the manifest has to go too.
func TestCollectLeavesNoManifestWhenItsWriteFailsLate(t *testing.T) {
	old := writeManifestFile
	writeManifestFile = func(dir, name string, data []byte) (bool, error) {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			return false, err
		}
		return true, errors.New("sync directory: input/output error")
	}
	t.Cleanup(func() { writeManifestFile = old })

	o := collectOptions(t, newCollectServer(t).URL)
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.Error(t, res.Err)
	entries, err := os.ReadDir(o.OutputDir)
	require.NoError(t, err)
	assert.Empty(t, entries, "a manifest that names a removed CSV must not stay")
}

func TestCollectSucceedsOnOneRow(t *testing.T) {
	o := collectOptions(t, newCollectServer(t).URL)
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.NoError(t, res.Err)
	assert.Empty(t, res.Incomplete)
	assert.Equal(t, "7", res.Source.Origin.StreamModRevision)
	assert.Equal(t, "native-log-1", res.Source.ID)
	require.Len(t, res.Source.Artifacts, 1)
	assert.Equal(t, "native-log-1/"+NativeLogFile, res.Source.Artifacts[0].ID)
	assert.True(t, res.Source.Artifacts[0].Private)
	require.NotNil(t, res.Source.Observed)
	assert.Equal(t, "2026-11-18T10:01:00.000Z", res.Source.Observed.First)
	assert.Equal(t, res.Source.Observed.First, res.Source.Observed.Last)
	raw, err := os.ReadFile(filepath.Join(o.OutputDir, NativeLogFile))
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(raw), "log_id,timestamp_unix_nano,"))
	assert.Contains(t, string(raw), "n1-1,1794996060000000000,n1,")
}

// The error body is cut to 512 bytes for the message. A credential lying across that cut must
// not leave its first half behind.
func TestCollectScrubsACredentialAcrossTheBodyCut(t *testing.T) {
	const secret = "hunter2-canary-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(strings.Repeat("x", maxMessageBytes-7) + secret + " and more"))
	}))
	t.Cleanup(srv.Close)

	o := collectOptions(t, srv.URL)
	o.Secrets = []string{secret}
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.Error(t, res.Err)
	assert.Equal(t, SourceError, res.Source.SourceStatus)
	raw, err := os.ReadFile(filepath.Join(o.OutputDir, ManifestFile))
	require.NoError(t, err)
	for _, text := range []string{res.Err.Error(), string(raw)} {
		assert.NotContains(t, text, "hunter2")
		assert.Contains(t, text, "HTTP 500")
	}
}

func TestCollectRefusesInvalidOptionsBeforeWriting(t *testing.T) {
	long := make([]string, 64)
	for i := range long {
		long[i] = strings.Repeat("<", 250) + string(rune('a'+i%26)) + string(rune('a'+i/26))
	}
	for name, change := range map[string]func(*Options){
		"no client":           func(o *Options) { o.Client = nil },
		"end before start":    func(o *Options) { o.End = o.Start },
		"no node":             func(o *Options) { o.Nodes = nil },
		"rows over the limit": func(o *Options) { o.MaxRows = maxRows + 1 },
		"no timeout":          func(o *Options) { o.Timeout = 0 },
		"too many pairs":      func(o *Options) { o.MaxORPairs = 1; o.Levels = []string{"error", "warn"} },
		"node names too long": func(o *Options) { o.Nodes = long },
	} {
		o := collectOptions(t, "http://127.0.0.1:1")
		change(&o)
		_, err := Collect(context.Background(), o)
		require.ErrorIs(t, err, ErrInvalidOptions, name)
		assert.NoDirExists(t, o.OutputDir, name)
	}
}
