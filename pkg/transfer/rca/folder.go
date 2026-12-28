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
	"time"

	"github.com/apache/skywalking-banyandb/pkg/transfer/exporter"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/importer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
)

const (
	blockVersion = 1
	sourceName   = "fodc_metrics"
)

// lockWith is replaced by tests.
var lockWith = resume.LockWith

// folder is an export folder this run may add to. Its lock is held until close.
type folder struct {
	unlock  func() error
	fields  map[string]json.RawMessage // of the manifest; nil without one
	block   map[string]json.RawMessage // of its rca block
	sources map[string]json.RawMessage // of the block
	dir     string
	created bool
}

// openFolder locks dir and checks that the metrics can be added to it. A missing or an empty
// folder becomes an export folder. The temporary files of a killed run are removed.
func openFolder(dir string, log io.Writer) (*folder, error) {
	_, err := os.Lstat(dir)
	f := &folder{dir: dir, created: errors.Is(err, os.ErrNotExist)}
	path := filepath.Join(dir, manifest.FileName)
	if f.unlock, err = lockWith(path, log); err != nil {
		if f.created {
			if !errors.Is(err, resume.ErrLocked) {
				_ = os.Remove(resume.LockPath(path))
			}
			_ = os.Remove(dir)
		}
		return nil, err
	}
	if err = f.load(); err != nil {
		f.close()
		return nil, fmt.Errorf("cannot add metrics to %s: %w", dir, err)
	}
	return f, nil
}

func (f *folder) load() error {
	if _, err := os.Lstat(filepath.Join(f.dir, importer.ProgressFileName)); !errors.Is(err, os.ErrNotExist) {
		return errors.New("an import of it has started")
	}
	path := filepath.Join(f.dir, manifest.FileName)
	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		err = f.parse(data)
	case errors.Is(err, os.ErrNotExist):
		err = f.checkEmpty()
	}
	if err == nil {
		err = checkSamples(f.dir)
	}
	if err != nil {
		return err
	}
	return resume.RemoveTemps(path)
}

func (f *folder) parse(data []byte) error {
	var known struct {
		ArtifactVersion int `json:"artifactVersion"`
	}
	if err := json.Unmarshal(data, &known); err != nil {
		return fmt.Errorf("parse %s: %w", manifest.FileName, err)
	}
	if known.ArtifactVersion < 1 || known.ArtifactVersion > manifest.ArtifactVersion {
		return fmt.Errorf("its artifactVersion is %d, this bydbctl knows up to %d", known.ArtifactVersion, manifest.ArtifactVersion)
	}
	if err := json.Unmarshal(data, &f.fields); err != nil {
		return err
	}
	raw, ok := f.fields["rca"]
	if !ok {
		return nil
	}
	var version int
	if err := json.Unmarshal(raw, &f.block); err != nil {
		return fmt.Errorf("parse the rca block: %w", err)
	}
	if err := json.Unmarshal(f.block["version"], &version); err != nil || version != blockVersion {
		return fmt.Errorf("the version of its rca block is not %d", blockVersion)
	}
	if s, has := f.block["sources"]; has {
		if err := json.Unmarshal(s, &f.sources); err != nil {
			return fmt.Errorf("parse the rca sources: %w", err)
		}
	}
	if _, has := f.sources[sourceName]; has {
		return errors.New("it already has metrics")
	}
	return nil
}

// checkEmpty accepts a folder without a manifest that holds nothing but lock files and what a
// killed run of this command left.
func (f *folder) checkEmpty() error {
	entries, err := os.ReadDir(f.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		switch name := e.Name(); {
		case name == resume.LockPath(manifest.FileName), resume.IsTemp(manifest.FileName, name):
		// An export refused by our lock has its own for a moment.
		case name == resume.LockPath(exporter.ProgressFileName):
		case name == "rca" && e.IsDir():
			if err = onlySamples(f.dir); err != nil {
				return err
			}
		default:
			return fmt.Errorf("it has no %s and is not empty: %s", manifest.FileName, name)
		}
	}
	return nil
}

// onlySamples refuses anything below rca that is not of this command.
func onlySamples(dir string) error {
	entries, err := os.ReadDir(filepath.Join(dir, "rca"))
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Name() != filepath.Base(samplesDir) {
			return fmt.Errorf("it has no %s and is not empty: rca/%s", manifest.FileName, e.Name())
		}
	}
	return nil
}

// add writes the manifest with the entry; everything else in it stays as it is. replaced says
// whether the manifest at the path has the entry, which it can have despite an error.
func (f *folder) add(started time.Time, value any) (replaced bool, err error) {
	block, err := f.withEntry(value)
	if err != nil {
		return false, err
	}
	path := filepath.Join(f.dir, manifest.FileName)
	if f.fields == nil {
		err = manifest.Write(path, &manifest.Manifest{
			ArtifactVersion: manifest.ArtifactVersion, Format: manifest.FormatCSV, Compress: manifest.CompressNone,
			ExportedAt: started.UTC().Format(time.RFC3339), RCA: block,
		})
	} else {
		f.fields["rca"] = block
		err = resume.WriteFile(path, f.fields)
	}
	switch {
	case err == nil:
		return true, nil
	case hasEntry(path):
		return true, fmt.Errorf("the metrics are saved, but a crash could still lose them: %w", err)
	}
	return false, fmt.Errorf("write %s: %w", manifest.FileName, err)
}

func (f *folder) withEntry(value any) (json.RawMessage, error) {
	if f.sources == nil {
		f.sources = map[string]json.RawMessage{}
	}
	if f.block == nil {
		f.block = map[string]json.RawMessage{}
	}
	var err error
	if f.sources[sourceName], err = json.Marshal(value); err != nil {
		return nil, err
	}
	if f.block["sources"], err = json.Marshal(f.sources); err != nil {
		return nil, err
	}
	if f.block["version"], err = json.Marshal(blockVersion); err != nil {
		return nil, err
	}
	return json.Marshal(f.block)
}

// hasEntry tells whether the manifest at path has the entry: only the sync after the rename failed.
func hasEntry(path string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	var m struct {
		RCA struct {
			Sources map[string]json.RawMessage `json:"sources"`
		} `json:"rca"`
	}
	return json.Unmarshal(data, &m) == nil && m.RCA.Sources[sourceName] != nil
}

// close releases the lock and removes a folder this run created if it is empty.
func (f *folder) close() {
	_ = f.unlock()
	if f.created {
		_ = os.Remove(f.dir)
	}
}
