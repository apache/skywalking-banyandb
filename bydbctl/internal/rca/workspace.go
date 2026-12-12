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
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Workspace layout and version.
const (
	WorkspaceVersion = "rca.workspace.v1"
	ManifestFile     = "manifest.json"

	// maxSourceBytes bounds one source entry of the manifest, in its compact JSON form.
	maxSourceBytes = 64 << 10
)

// Values of a source entry's source_status: whether the source gave valid answers, or what
// went wrong. SourceOK says nothing about which nodes were reached.
const (
	SourceOK            = "ok"
	SourceUnknown       = "unknown"
	SourceSchemaMissing = "schema_missing"
	SourceUnreachable   = "unreachable"
	SourceTimeout       = "timeout"
	SourceTooLarge      = "response_too_large"
	SourceError         = "error"
)

// Values of a source entry's collection: did the run finish.
const (
	CollectionSucceeded = "succeeded"
	CollectionFailed    = "failed"
	CollectionCanceled  = "canceled"
)

// ErrOutputExists is returned, before anything is written, when the output path exists.
var ErrOutputExists = errors.New("output path already exists")

// writeManifestFile is a variable only so the package tests can make the write fail.
var writeManifestFile = writeFileAtomic

// Manifest is manifest.json: who wrote the workspace and one entry per collected source. An
// entry is kept as the bytes its collector wrote, so adding a source never rewrites what an
// earlier one recorded, and this file needs to know no collector's own fields.
type Manifest struct {
	Collector        Collector         `json:"collector"`
	WorkspaceVersion string            `json:"workspace_version"`
	CreatedAt        string            `json:"created_at"`
	Sources          []json.RawMessage `json:"sources"`
	Private          bool              `json:"private"`
}

// Collector identifies the build that created the workspace.
type Collector struct {
	Build string `json:"build"`
}

// SourceHeader is the part of a source entry that every collector writes the same way. The
// rest of the entry (request, limits, coverage and so on) belongs to the collector.
type SourceHeader struct {
	ID         string           `json:"id"`
	Type       string           `json:"source"`
	Status     string           `json:"source_status"`
	Collection string           `json:"collection"`
	Artifacts  []ArtifactHeader `json:"artifacts"`
}

// ArtifactHeader is the part of an artifact that every collector writes the same way: enough
// to list, select and verify a file without knowing its format.
type ArtifactHeader struct {
	ID            string `json:"id"`
	Type          string `json:"type"`
	FormatVersion string `json:"format_version"`
	File          string `json:"file"`
	SHA256        string `json:"sha256"`
	Bytes         int64  `json:"bytes"`
	Private       bool   `json:"private"`
}

// Workspace is an evidence directory and its manifest.
type Workspace struct {
	dir string
	// onDisk is the manifest as it was last written or read; nil before the first write.
	onDisk []byte
	m      Manifest
}

// Create makes dir as a new, empty workspace (0700). The manifest is written with the first
// source, so a directory without one is not a finished workspace. It returns ErrOutputExists
// when anything already exists at dir.
func Create(dir, build string, now time.Time) (*Workspace, error) {
	// Mkdir fails on anything that already exists at the path, a dangling symlink included.
	if err := os.Mkdir(dir, 0o700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, ErrOutputExists
		}
		return nil, err
	}
	// Mkdir is subject to the umask; the workspace must be 0700 whatever it is.
	if err := os.Chmod(dir, 0o700); err != nil {
		_ = os.Remove(dir)
		return nil, err
	}
	return &Workspace{dir: dir, m: Manifest{
		WorkspaceVersion: WorkspaceVersion,
		Private:          true,
		Collector:        Collector{Build: build},
		CreatedAt:        now.UTC().Format(time.RFC3339Nano),
		Sources:          []json.RawMessage{},
	}}, nil
}

// Open reads the manifest of an existing workspace.
func Open(dir string) (*Workspace, error) {
	raw, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	if err != nil {
		return nil, err
	}
	w := &Workspace{dir: dir, onDisk: raw}
	if err = json.Unmarshal(raw, &w.m); err != nil {
		return nil, fmt.Errorf("read %s: %w", ManifestFile, err)
	}
	if w.m.WorkspaceVersion != WorkspaceVersion {
		return nil, fmt.Errorf("%s has workspace_version %q, want %q", ManifestFile, w.m.WorkspaceVersion, WorkspaceVersion)
	}
	if _, err = w.Sources(); err != nil {
		return nil, err
	}
	return w, nil
}

// Dir returns the workspace directory.
func (w *Workspace) Dir() string { return w.dir }

// Sources returns the common header of every source entry, in the order they were added.
func (w *Workspace) Sources() ([]SourceHeader, error) {
	out := make([]SourceHeader, 0, len(w.m.Sources))
	for i, raw := range w.m.Sources {
		var h SourceHeader
		if err := json.Unmarshal(raw, &h); err != nil {
			return nil, fmt.Errorf("%s: source %d: %w", ManifestFile, i, err)
		}
		out = append(out, h)
	}
	return out, nil
}

// NewSourceID returns the first free ID of the form "<sourceType>-<n>".
func (w *Workspace) NewSourceID(sourceType string) (string, error) {
	sources, err := w.Sources()
	if err != nil {
		return "", err
	}
	used := make(map[string]bool, len(sources))
	for _, s := range sources {
		used[s.ID] = true
	}
	for n := 1; ; n++ {
		if id := fmt.Sprintf("%s-%d", sourceType, n); !used[id] {
			return id, nil
		}
	}
}

// AddSource appends one source entry and rewrites the manifest through a temporary file.
// entry is any value that marshals to a JSON object with the SourceHeader fields. Its
// artifact files must already be in the workspace. An ID or a file that an earlier source
// uses is refused, so one source can neither replace nor shadow another. If the write fails,
// the manifest on disk is put back to what it was (or removed, when there was none).
func (w *Workspace) AddSource(entry any) error {
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	if len(raw) > maxSourceBytes {
		return fmt.Errorf("source entry is %d bytes, over the %d byte limit", len(raw), maxSourceBytes)
	}
	var h SourceHeader
	if err = json.Unmarshal(raw, &h); err != nil {
		return fmt.Errorf("source entry: %w", err)
	}
	if h.ID == "" || h.Type == "" {
		return errors.New("source entry needs an id and a source type")
	}
	existing, err := w.Sources()
	if err != nil {
		return err
	}
	ids, files := map[string]bool{}, map[string]bool{ManifestFile: true}
	for _, s := range existing {
		ids[s.ID] = true
		for _, a := range s.Artifacts {
			ids[a.ID] = true
			files[a.File] = true
		}
	}
	if ids[h.ID] {
		return fmt.Errorf("source %q is already in the workspace", h.ID)
	}
	ids[h.ID] = true
	for _, a := range h.Artifacts {
		if a.ID == "" || ids[a.ID] {
			return fmt.Errorf("artifact id %q is empty or already in the workspace", a.ID)
		}
		if a.File == "" || a.File != filepath.Base(a.File) || strings.HasPrefix(a.File, ".") {
			return fmt.Errorf("artifact %q: file %q must be a plain file name in the workspace", a.ID, a.File)
		}
		if files[a.File] {
			return fmt.Errorf("artifact %q: file %q already belongs to the workspace", a.ID, a.File)
		}
		if _, err = os.Lstat(filepath.Join(w.dir, a.File)); err != nil {
			return fmt.Errorf("artifact %q: %w", a.ID, err)
		}
		ids[a.ID] = true
		files[a.File] = true
	}

	next := w.m
	next.Sources = append(append(make([]json.RawMessage, 0, len(w.m.Sources)+1), w.m.Sources...), raw)
	b, err := json.MarshalIndent(&next, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if err = writeManifestFile(w.dir, ManifestFile, b); err != nil {
		// The file may already be replaced (renamed, then the directory sync failed).
		path := filepath.Join(w.dir, ManifestFile)
		if w.onDisk == nil {
			_ = os.Remove(path)
		} else {
			_ = os.WriteFile(path, w.onDisk, 0o600)
		}
		return err
	}
	w.m, w.onDisk = next, b
	return nil
}

// writeFileAtomic writes data to dir/name through a temporary file: 0600, fsync, rename, then
// fsync of the directory, so a reader sees either the old file or the whole new one.
func writeFileAtomic(dir, name string, data []byte) error {
	tmp := filepath.Join(dir, "."+name+".tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err = os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	if closeErr := d.Close(); syncErr == nil {
		syncErr = closeErr
	}
	return syncErr
}
