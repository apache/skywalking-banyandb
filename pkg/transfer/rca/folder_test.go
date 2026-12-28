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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exporter"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/importer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
)

const combined = `{"artifactVersion":1,"format":"csv","units":[{"group":"g","later":1.50}],"unknown":{"b":1,"a":12345678901234567890},
"rca":{"version":1,"extra":"kept","sources":{"native_log":{"version":7,"x":[1,2]}}}}`

func put(t *testing.T, dir, name, body string) {
	t.Helper()
	path := filepath.Join(dir, filepath.FromSlash(name))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
}

func names(t *testing.T, dir string) []string {
	t.Helper()
	out := []string{}
	require.NoError(t, filepath.WalkDir(dir, func(p string, _ os.DirEntry, err error) error {
		if rel, _ := filepath.Rel(dir, p); rel != "." {
			out = append(out, filepath.ToSlash(rel))
		}
		return err
	}))
	return out
}

func TestOpenFolder_Refuses(t *testing.T) {
	for name, files := range map[string]map[string]string{
		"other files":        {"notes.txt": "x"},
		"other rca files":    {"rca/other/x": "x"},
		"unknown samples":    {"manifest.json": combined, "rca/fodc_metrics/notes.txt": "x"},
		"a started import":   {"manifest.json": combined, importer.ProgressFileName: "{}"},
		"a newer version":    {"manifest.json": `{"artifactVersion":2}`},
		"no version":         {"manifest.json": `{}`},
		"a cut manifest":     {"manifest.json": `{"artifactVersion":1`},
		"a newer rca block":  {"manifest.json": `{"artifactVersion":1,"rca":{"version":2}}`},
		"metrics already in": {"manifest.json": `{"artifactVersion":1,"rca":{"version":1,"sources":{"fodc_metrics":{}}}}`},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			for n, body := range files {
				put(t, dir, n, body)
			}
			before := names(t, dir)
			_, err := openFolder(dir, io.Discard)
			require.Error(t, err)
			require.Equal(t, before, names(t, dir), "nothing is touched")
		})
	}
}

func TestOpenFolder_RefusesALinkedSamplesFolder(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, manifest.FileName, combined)
	require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(dir, "rca")))
	_, err := openFolder(dir, io.Discard)
	require.ErrorContains(t, err, "is not a directory")
}

func TestOpenFolder_AcceptsTheLockFileOfARefusedExport(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, resume.LockPath(exporter.ProgressFileName), "")
	f, err := openFolder(dir, io.Discard)
	require.NoError(t, err)
	f.close()
	require.DirExists(t, dir, "it was there before")
}

func TestFolder_AddKeepsTheRestOfTheManifest(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, manifest.FileName, combined)
	f, err := openFolder(dir, io.Discard)
	require.NoError(t, err)
	replaced, err := f.add(time.Now(), map[string]int{"version": 1})
	require.NoError(t, err)
	require.True(t, replaced)
	f.close()
	got, err := os.ReadFile(filepath.Join(dir, manifest.FileName))
	require.NoError(t, err)
	require.Contains(t, string(got), "12345678901234567890")
	require.Contains(t, string(got), "1.50")
	var tree map[string]any
	require.NoError(t, json.Unmarshal(got, &tree))
	delete(tree["rca"].(map[string]any)["sources"].(map[string]any), sourceName)
	rest, err := json.Marshal(tree)
	require.NoError(t, err)
	require.JSONEq(t, combined, string(rest))
	_, err = openFolder(dir, io.Discard)
	require.ErrorContains(t, err, "already has metrics")
}

func TestFolder_AFailedAddLeavesTheOldManifest(t *testing.T) {
	skipRoot(t)
	dir := t.TempDir()
	put(t, dir, manifest.FileName, combined)
	f, err := openFolder(dir, io.Discard)
	require.NoError(t, err)
	defer f.close()
	require.NoError(t, os.Chmod(dir, 0o500))
	replaced, err := f.add(time.Now(), map[string]int{"version": 1})
	require.NoError(t, os.Chmod(dir, 0o700))
	require.Error(t, err)
	require.False(t, replaced)
	got, err := os.ReadFile(filepath.Join(dir, manifest.FileName))
	require.NoError(t, err)
	require.Equal(t, combined, string(got))
}

func TestOpenFolder_KeepsADanglingLink(t *testing.T) {
	link := filepath.Join(t.TempDir(), "out")
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "missing"), link))
	_, err := openFolder(link, io.Discard)
	require.Error(t, err)
	_, err = os.Lstat(link)
	require.False(t, errors.Is(err, os.ErrNotExist))
}

func TestOpenFolder_ARefusedLockRemovesTheCreatedFolder(t *testing.T) {
	for name, cause := range map[string]error{"no locks": fs.ErrLockUnsupported, "other": errors.New("disk"), "held": resume.ErrLocked} {
		for _, existed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, existed %v", name, existed), func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), "out")
				if existed {
					require.NoError(t, os.Mkdir(dir, 0o700))
				}
				lockWith = func(path string, _ io.Writer) (func() error, error) {
					require.NoError(t, os.MkdirAll(dir, 0o700))
					put(t, dir, filepath.Base(resume.LockPath(path)), "")
					return nil, cause
				}
				defer func() { lockWith = resume.LockWith }()
				_, err := openFolder(dir, io.Discard)
				require.ErrorIs(t, err, cause)
				switch {
				case errors.Is(cause, resume.ErrLocked):
					require.Equal(t, []string{"manifest.json.lock"}, names(t, dir), "it belongs to the holder")
				case existed:
					require.DirExists(t, dir)
				default:
					require.NoDirExists(t, dir)
				}
			})
		}
	}
}
