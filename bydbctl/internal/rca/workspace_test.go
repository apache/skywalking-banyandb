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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// metricSource is a made-up second collector. It shares nothing with the native-log entry
// except the header fields, which is all the workspace may rely on.
type metricSource struct {
	Window     map[string]string `json:"window"`
	ID         string            `json:"id"`
	Type       string            `json:"source"`
	Status     string            `json:"source_status"`
	Collection string            `json:"collection"`
	Artifacts  []ArtifactHeader  `json:"artifacts"`
}

func newMetricSource(id, file string) metricSource {
	return metricSource{
		ID: id, Type: "fodc-metrics", Status: SourceTimeout, Collection: CollectionFailed,
		Window: map[string]string{"requested": "5m", "observed": "2m"},
		Artifacts: []ArtifactHeader{{
			ID: id + "/" + file, Type: "fodc-metrics", FormatVersion: "test.v1", File: file,
			SHA256: strings.Repeat("0", 64), Bytes: 4, Private: true,
		}},
	}
}

func compact(t *testing.T, raw []byte) string {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, json.Compact(&buf, raw))
	return buf.String()
}

// A later collector adds its own source to the workspace of an earlier one. The earlier entry
// must come through byte for byte, whatever the later source's status is.
func TestWorkspaceKeepsEarlierSources(t *testing.T) {
	o := collectOptions(t, newCollectServer(t).URL)
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.NoError(t, res.Err)

	ws, err := Open(o.OutputDir)
	require.NoError(t, err)
	require.Len(t, ws.m.Sources, 1)
	nativeBefore := compact(t, ws.m.Sources[0])
	csvBefore, err := os.ReadFile(filepath.Join(o.OutputDir, NativeLogFile))
	require.NoError(t, err)

	id, err := ws.NewSourceID("fodc-metrics")
	require.NoError(t, err)
	assert.Equal(t, "fodc-metrics-1", id)
	require.NoError(t, os.WriteFile(filepath.Join(o.OutputDir, "fodc-metrics.csv"), []byte("a,b\n"), 0o600))
	require.NoError(t, ws.AddSource(newMetricSource(id, "fodc-metrics.csv")))

	reopened, err := Open(o.OutputDir)
	require.NoError(t, err)
	require.Len(t, reopened.m.Sources, 2)
	assert.Equal(t, nativeBefore, compact(t, reopened.m.Sources[0]), "the native-log entry changed")
	sources, err := reopened.Sources()
	require.NoError(t, err)
	assert.Equal(t, NativeLogSourceType, sources[0].Type)
	assert.Equal(t, SourceOK, sources[0].Status, "a failed later source must not touch this status")
	assert.Equal(t, CollectionSucceeded, sources[0].Collection)
	assert.Equal(t, "fodc-metrics-1", sources[1].ID)
	assert.Equal(t, SourceTimeout, sources[1].Status)
	require.Len(t, sources[1].Artifacts, 1)
	assert.Equal(t, "fodc-metrics-1/fodc-metrics.csv", sources[1].Artifacts[0].ID)
	// What the workspace does not know about is kept too.
	assert.Contains(t, compact(t, reopened.m.Sources[1]), `"window":{"observed":"2m","requested":"5m"}`)

	csvAfter, err := os.ReadFile(filepath.Join(o.OutputDir, NativeLogFile))
	require.NoError(t, err)
	assert.Equal(t, csvBefore, csvAfter)
	next, err := reopened.NewSourceID("fodc-metrics")
	require.NoError(t, err)
	assert.Equal(t, "fodc-metrics-2", next)
	entries, err := os.ReadDir(o.OutputDir)
	require.NoError(t, err)
	assert.Len(t, entries, 3, "manifest, two artifacts, no temp files")
	fi, err := os.Stat(filepath.Join(o.OutputDir, ManifestFile))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
}

// A workspace does not need native logs: its first source can be any collector's, with or
// without an artifact.
func TestWorkspaceWithoutNativeLogs(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "incident")
	ws, err := Create(dir, "test", time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	fi, err := os.Stat(dir)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), fi.Mode().Perm())
	assert.NoFileExists(t, filepath.Join(dir, ManifestFile), "no manifest before the first source")

	failed := metricSource{ID: "fodc-metrics-1", Type: "fodc-metrics", Status: SourceUnreachable, Collection: CollectionFailed, Artifacts: []ArtifactHeader{}}
	require.NoError(t, ws.AddSource(failed))

	raw, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(raw, &got))
	assert.Equal(t, WorkspaceVersion, got["workspace_version"])
	assert.Equal(t, true, got["private"])
	assert.Equal(t, "2026-11-18T10:00:00Z", got["created_at"])
	assert.Equal(t, map[string]any{"build": "test"}, got["collector"])
	assert.NotContains(t, string(raw), "native-log")

	_, err = Create(dir, "test", time.Now())
	require.ErrorIs(t, err, ErrOutputExists)
}

func TestWorkspaceRefusesWhatWouldReplaceEvidence(t *testing.T) {
	o := collectOptions(t, newCollectServer(t).URL)
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.NoError(t, res.Err)
	ws, err := Open(o.OutputDir)
	require.NoError(t, err)
	before, err := os.ReadFile(filepath.Join(o.OutputDir, ManifestFile))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(o.OutputDir, "m.csv"), []byte("a,b\n"), 0o600))

	require.NoError(t, os.Symlink("m.csv", filepath.Join(o.OutputDir, "link.csv")))
	require.NoError(t, os.Mkdir(filepath.Join(o.OutputDir, "dir.csv"), 0o700))

	sameArtifactID := newMetricSource("fodc-metrics-1", "m.csv")
	sameArtifactID.Artifacts[0].ID = "native-log-1/" + NativeLogFile
	otherArtifactID := newMetricSource("fodc-metrics-1", "m.csv")
	otherArtifactID.Artifacts[0].ID = "something-else"
	wrongSize := newMetricSource("fodc-metrics-1", "m.csv")
	wrongSize.Artifacts[0].Bytes = 5
	badHash := newMetricSource("fodc-metrics-1", "m.csv")
	badHash.Artifacts[0].SHA256 = "00"
	noStatus := newMetricSource("fodc-metrics-1", "m.csv")
	noStatus.Status = ""
	noID := newMetricSource("", "m.csv")
	for name, entry := range map[string]metricSource{
		"a source id already in use":       newMetricSource("native-log-1", "m.csv"),
		"an artifact id already in use":    sameArtifactID,
		"a file of an earlier source":      newMetricSource("fodc-metrics-1", NativeLogFile),
		"the manifest as an artifact":      newMetricSource("fodc-metrics-1", ManifestFile),
		"a file that is not there":         newMetricSource("fodc-metrics-1", "missing.csv"),
		"a file outside the workspace":     newMetricSource("fodc-metrics-1", "../m.csv"),
		"a file in a subdirectory":         newMetricSource("fodc-metrics-1", "sub/m.csv"),
		"a hidden file":                    newMetricSource("fodc-metrics-1", ".m.csv"),
		"another spelling of a file":       newMetricSource("fodc-metrics-1", "Native-Logs.csv"),
		"another spelling of the manifest": newMetricSource("fodc-metrics-1", "MANIFEST.JSON"),
		"a symbolic link":                  newMetricSource("fodc-metrics-1", "link.csv"),
		"a directory":                      newMetricSource("fodc-metrics-1", "dir.csv"),
		"an artifact id of its own":        otherArtifactID,
		"a size that is not the file's":    wrongSize,
		"a hash that is not sha256":        badHash,
		"a source without a status":        noStatus,
		"a source without an id":           noID,
		"a source without a type":          {ID: "x-1", Artifacts: []ArtifactHeader{}},
	} {
		require.Error(t, ws.AddSource(entry), name)
	}
	after, err := os.ReadFile(filepath.Join(o.OutputDir, ManifestFile))
	require.NoError(t, err)
	assert.Equal(t, before, after, "a refused source must not change the manifest")
	sources, err := ws.Sources()
	require.NoError(t, err)
	assert.Len(t, sources, 1)
}

// When the rewrite fails after the file was already replaced, the earlier manifest comes back:
// evidence that was complete stays complete.
func TestWorkspaceWriteFailureKeepsTheEarlierManifest(t *testing.T) {
	o := collectOptions(t, newCollectServer(t).URL)
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.NoError(t, res.Err)
	ws, err := Open(o.OutputDir)
	require.NoError(t, err)
	before, err := os.ReadFile(filepath.Join(o.OutputDir, ManifestFile))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(o.OutputDir, "m.csv"), []byte("a,b\n"), 0o600))

	old := writeManifestFile
	writeManifestFile = func(dir, name string, _ []byte) (bool, error) {
		if writeErr := os.WriteFile(filepath.Join(dir, name), []byte("{"), 0o600); writeErr != nil {
			return false, writeErr
		}
		return true, errors.New("sync directory: input/output error")
	}
	t.Cleanup(func() { writeManifestFile = old })

	require.Error(t, ws.AddSource(newMetricSource("fodc-metrics-1", "m.csv")))
	after, err := os.ReadFile(filepath.Join(o.OutputDir, ManifestFile))
	require.NoError(t, err)
	assert.Equal(t, before, after)
	sources, err := ws.Sources()
	require.NoError(t, err)
	assert.Len(t, sources, 1, "the source that could not be written is not in memory either")
}

func TestOpenRefusesAnotherVersion(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, ManifestFile), []byte(`{"workspace_version":"rca.workspace.v2","sources":[]}`), 0o600))
	_, err := Open(dir)
	require.ErrorContains(t, err, "rca.workspace.v2")
	_, err = Open(filepath.Join(dir, "missing"))
	require.Error(t, err)
}

// collected returns an opened workspace that holds one native-log source, the manifest bytes
// on disk and a metric file ready to be added.
func collected(t *testing.T) (ws *Workspace, dir string, manifest []byte) {
	t.Helper()
	o := collectOptions(t, newCollectServer(t).URL)
	res, err := Collect(context.Background(), o)
	require.NoError(t, err)
	require.NoError(t, res.Err)
	ws, err = Open(o.OutputDir)
	require.NoError(t, err)
	manifest, err = os.ReadFile(filepath.Join(o.OutputDir, ManifestFile))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(o.OutputDir, "m.csv"), []byte("a,b\n"), 0o600))
	return ws, o.OutputDir, manifest
}

// A failure before the rename (a full disk, say) has not touched manifest.json, so nothing is
// written to it, not even its own earlier content.
func TestWorkspaceFailureBeforeTheRenameTouchesNothing(t *testing.T) {
	ws, dir, before := collected(t)
	info, err := os.Stat(filepath.Join(dir, ManifestFile))
	require.NoError(t, err)

	old := writeManifestFile
	writeManifestFile = func(string, string, []byte) (bool, error) { return false, errors.New("no space left on device") }
	t.Cleanup(func() { writeManifestFile = old })

	err = ws.AddSource(newMetricSource("fodc-metrics-1", "m.csv"))
	require.ErrorContains(t, err, "no space left")
	require.NotErrorIs(t, err, ErrManifestUnknown)
	after, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	require.NoError(t, err)
	assert.Equal(t, before, after)
	infoAfter, err := os.Stat(filepath.Join(dir, ManifestFile))
	require.NoError(t, err)
	assert.Equal(t, info.ModTime(), infoAfter.ModTime(), "the file was rewritten")
}

// When the new file is in place and the earlier one cannot be put back, the caller is told
// that the manifest state is unknown, so it leaves its artifacts alone.
func TestWorkspaceReportsAnUnknownManifestWhenRestoreFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	ws, dir, _ := collected(t)

	old := writeManifestFile
	writeManifestFile = func(dir, name string, data []byte) (bool, error) {
		if writeErr := os.WriteFile(filepath.Join(dir, name), data, 0o600); writeErr != nil {
			return false, writeErr
		}
		// No new file can be created in the directory from here on, so the restore fails.
		if chmodErr := os.Chmod(dir, 0o500); chmodErr != nil {
			return true, chmodErr
		}
		return true, errors.New("sync directory: input/output error")
	}
	t.Cleanup(func() {
		writeManifestFile = old
		_ = os.Chmod(dir, 0o700)
	})

	err := ws.AddSource(newMetricSource("fodc-metrics-1", "m.csv"))
	require.ErrorIs(t, err, ErrManifestUnknown)
	require.ErrorContains(t, err, "input/output error")
}

// A temporary file left by a killed process must not block later writes.
func TestWorkspaceIgnoresAStaleTempFile(t *testing.T) {
	ws, dir, _ := collected(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "."+ManifestFile+".tmp"), []byte("{"), 0o600))
	require.NoError(t, ws.AddSource(newMetricSource("fodc-metrics-1", "m.csv")))
	reopened, err := Open(dir)
	require.NoError(t, err)
	assert.Len(t, reopened.m.Sources, 2)
}

// Two handles on one workspace: the second writer is refused instead of silently dropping
// what the first one added.
func TestWorkspaceRefusesAStaleHandle(t *testing.T) {
	first, dir, _ := collected(t)
	second, err := Open(dir)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "n.csv"), []byte("a,b\n"), 0o600))

	require.NoError(t, first.AddSource(newMetricSource("fodc-metrics-1", "m.csv")))
	afterFirst, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	require.NoError(t, err)

	err = second.AddSource(newMetricSource("crash-records-1", "n.csv"))
	require.ErrorContains(t, err, "changed since")
	afterSecond, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	require.NoError(t, err)
	assert.Equal(t, afterFirst, afterSecond)
}

// An entry written by another collector keeps its unknown keys, their order and the exact
// digits of its numbers when a later source is added.
func TestWorkspaceKeepsAForeignEntryAsWritten(t *testing.T) {
	ws, dir, _ := collected(t)
	foreign := json.RawMessage(`{"id":"x-1","source":"x","source_status":"ok","collection":"succeeded","artifacts":[],` +
		`"zeta":{"b":1,"a":2},"big":12345678901234567890,"ratio":1.50,"note":"a<b & c>d"}`)
	require.NoError(t, ws.AddSource(foreign))
	require.NoError(t, ws.AddSource(newMetricSource("fodc-metrics-1", "m.csv")))

	reopened, err := Open(dir)
	require.NoError(t, err)
	require.Len(t, reopened.m.Sources, 3)
	got := compact(t, reopened.m.Sources[1])
	assert.Contains(t, got, `"zeta":{"b":1,"a":2}`, "key order")
	assert.Contains(t, got, `"big":12345678901234567890`, "a number beyond float64")
	assert.Contains(t, got, `"ratio":1.50`, "the digits as written")
	var before, after map[string]any
	require.NoError(t, json.Unmarshal(foreign, &before))
	require.NoError(t, json.Unmarshal(reopened.m.Sources[1], &after))
	assert.Equal(t, before, after, "the text survives whatever escaping the rewrite applies")
}

func TestOpenRefusesWhatItCannotRewriteSafely(t *testing.T) {
	for name, manifest := range map[string]string{
		"a field of a newer writer": `{"workspace_version":"rca.workspace.v1","sources":[],"retention":"7d"}`,
		"a repeated source id":      `{"workspace_version":"rca.workspace.v1","sources":[{"id":"a-1"},{"id":"a-1"}]}`,
		"a source without an id":    `{"workspace_version":"rca.workspace.v1","sources":[null]}`,
	} {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, ManifestFile), []byte(manifest), 0o600))
		_, err := Open(dir)
		require.Error(t, err, name)
	}
	dir := t.TempDir()
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "elsewhere.json"), filepath.Join(dir, ManifestFile)))
	_, err := Open(dir)
	require.Error(t, err, "a manifest that is a symbolic link")
}
