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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/apache/skywalking-banyandb/pkg/fs"
)

// Workspace layout and version.
const (
	WorkspaceVersion = "rca.workspace.v1"
	ManifestFile     = "manifest.json"

	// maxSourceBytes bounds one source entry of the manifest, in its compact JSON form.
	maxSourceBytes = 64 << 10
	// maxManifestBytes bounds the manifest a workspace is opened from.
	maxManifestBytes = 8 << 20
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

// ErrManifestUnknown is returned by AddSource when writing manifest.json failed after the file
// was replaced and the earlier content could not be put back: the file may now list the new
// source, so its artifacts must be left where they are.
var ErrManifestUnknown = errors.New("manifest.json is in an unknown state")

// writeManifestFile is a variable only so the package tests can make the write fail.
var writeManifestFile = writeFileAtomic

var (
	// artifactFileName keeps artifact names portable: one lower-case ASCII spelling, so two names
	// cannot be the same file on a case-insensitive or Unicode-normalizing file system, and no
	// path, hidden file or control character.
	artifactFileName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,127}$`)
	sha256Hex        = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// Manifest is manifest.json: who wrote the workspace and one entry per collected source. An
// entry is kept as the JSON its collector wrote and is never decoded into a type of this
// package, so adding a source keeps every field, key order and number of the earlier ones, and
// this file needs to know no collector's own fields. Only the layout may change on a rewrite:
// indentation, and the escaping of <, > and & that encoding/json applies.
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
// rest of the entry (request, limits, coverage and so on) belongs to the collector. Status and
// Collection use the values above where they fit; a reader must accept values it does not know.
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

// Workspace is an evidence directory and its manifest. It has one writer at a time: there is
// no lock, and AddSource only notices that the manifest changed since this handle read it.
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
		if errors.Is(err, os.ErrExist) {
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

// Open reads the manifest of an existing workspace. It refuses a manifest of another version,
// one with fields this version does not know (rewriting it would drop them), and one whose
// source IDs are empty or repeated.
func Open(dir string) (*Workspace, error) {
	path := filepath.Join(dir, ManifestFile)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", ManifestFile)
	}
	if info.Size() > maxManifestBytes {
		return nil, fmt.Errorf("%s is %d bytes, over the %d byte limit", ManifestFile, info.Size(), maxManifestBytes)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var version struct {
		WorkspaceVersion string `json:"workspace_version"`
	}
	if err = json.Unmarshal(raw, &version); err != nil {
		return nil, fmt.Errorf("read %s: %w", ManifestFile, err)
	}
	if version.WorkspaceVersion != WorkspaceVersion {
		return nil, fmt.Errorf("%s has workspace_version %q, want %q", ManifestFile, version.WorkspaceVersion, WorkspaceVersion)
	}
	w := &Workspace{dir: dir, onDisk: raw}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&w.m); err != nil {
		return nil, fmt.Errorf("read %s: %w", ManifestFile, err)
	}
	sources, err := w.Sources()
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(sources))
	for i, s := range sources {
		if s.ID == "" || seen[s.ID] {
			return nil, fmt.Errorf("%s: source %d has an empty or repeated id %q", ManifestFile, i, s.ID)
		}
		seen[s.ID] = true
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
// artifacts must already be in the workspace as regular files of the stated size, named
// "<source id>/<file>". An ID or a file that an earlier source uses is refused, so one source
// can neither replace nor shadow another. If the write fails, the manifest on disk is what it
// was before the call, unless the error is ErrManifestUnknown.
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
	if h.ID == "" || h.Type == "" || h.Status == "" || h.Collection == "" {
		return errors.New("source entry needs id, source, source_status and collection")
	}
	if err = w.checkUnchanged(); err != nil {
		return err
	}
	existing, err := w.Sources()
	if err != nil {
		return err
	}
	ids, files := map[string]bool{}, map[string]bool{ManifestFile: true}
	for _, s := range existing {
		ids[s.ID] = true
		for _, a := range s.Artifacts {
			files[a.File] = true
		}
	}
	if ids[h.ID] {
		return fmt.Errorf("source %q is already in the workspace", h.ID)
	}
	for _, a := range h.Artifacts {
		if err = w.checkArtifact(h.ID, a, files); err != nil {
			return err
		}
		files[a.File] = true
	}

	next := w.m
	next.Sources = append(append(make([]json.RawMessage, 0, len(w.m.Sources)+1), w.m.Sources...), raw)
	b, err := json.MarshalIndent(&next, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	replaced, err := writeManifestFile(w.dir, ManifestFile, b)
	if err == nil {
		w.m, w.onDisk = next, b
		return nil
	}
	if !replaced {
		// manifest.json was not touched, so there is nothing to put back.
		return err
	}
	// The new file is in place but the write did not finish (the directory sync failed).
	if restoreErr := w.restore(); restoreErr != nil {
		return fmt.Errorf("%w: %w; putting the earlier file back failed too: %w", ErrManifestUnknown, err, restoreErr)
	}
	return err
}

// checkArtifact refuses an artifact that is not a file of its own in the workspace.
func (w *Workspace) checkArtifact(sourceID string, a ArtifactHeader, taken map[string]bool) error {
	if !artifactFileName.MatchString(a.File) {
		return fmt.Errorf("artifact file %q must be a plain lower-case file name (a-z, 0-9, '.', '_', '-')", a.File)
	}
	if a.ID != sourceID+"/"+a.File {
		return fmt.Errorf("artifact id %q must be %q", a.ID, sourceID+"/"+a.File)
	}
	if taken[a.File] {
		return fmt.Errorf("artifact %q: file %q already belongs to the workspace", a.ID, a.File)
	}
	if !sha256Hex.MatchString(a.SHA256) {
		return fmt.Errorf("artifact %q: sha256 must be 64 lower-case hex digits", a.ID)
	}
	info, err := os.Lstat(filepath.Join(w.dir, a.File))
	if err != nil {
		return fmt.Errorf("artifact %q: %w", a.ID, err)
	}
	// Lstat does not follow a link, so a symbolic link, a directory or a device is refused here.
	if !info.Mode().IsRegular() {
		return fmt.Errorf("artifact %q: %s is not a regular file", a.ID, a.File)
	}
	if info.Size() != a.Bytes {
		return fmt.Errorf("artifact %q: %s is %d bytes, the entry says %d", a.ID, a.File, info.Size(), a.Bytes)
	}
	return nil
}

// checkUnchanged refuses to write when manifest.json is no longer what this handle last read
// or wrote. It catches a second handle or process that wrote in between; it is not a lock.
func (w *Workspace) checkUnchanged() error {
	current, err := os.ReadFile(filepath.Join(w.dir, ManifestFile))
	switch {
	case errors.Is(err, os.ErrNotExist):
		if w.onDisk == nil {
			return nil
		}
	case err != nil:
		return err
	case w.onDisk != nil && bytes.Equal(current, w.onDisk):
		return nil
	}
	return fmt.Errorf("%s changed since this workspace was opened; open it again", ManifestFile)
}

// restore puts manifest.json back to what it was before a failed AddSource. A restore whose
// rename happened counts as done even if the directory sync fails again: the earlier content
// is what a reader sees.
func (w *Workspace) restore() error {
	if w.onDisk == nil {
		if err := os.Remove(filepath.Join(w.dir, ManifestFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	if replaced, err := writeFileAtomic(w.dir, ManifestFile, w.onDisk); !replaced {
		return err
	}
	return nil
}

// writeFileAtomic writes data to dir/name through a temporary file of its own: 0600, fsync,
// rename, then fsync of the directory, so a reader sees either the old file or the whole new
// one. replaced reports whether the rename happened; when it is false, dir/name is untouched.
// The temporary name is unique, so one left behind by a killed process blocks nothing.
func writeFileAtomic(dir, name string, data []byte) (replaced bool, err error) {
	f, err := os.CreateTemp(dir, "."+name+".*.tmp")
	if err != nil {
		return false, err
	}
	tmp := f.Name()
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return false, err
	}
	if err = os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		_ = os.Remove(tmp)
		return false, err
	}
	return true, fs.SyncDirIfSupported(dir)
}
