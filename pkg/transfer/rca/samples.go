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
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path"
	"path/filepath"

	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
)

const (
	samplesDir  = "rca/fodc_metrics"
	samplesPath = samplesDir + "/samples.csv"
)

var samplesHeader = []string{"name", "labels", "pod_name", "agent_id", "timestamp", "value"}

// writeError is a failure to write below the output directory.
type writeError struct{ err error }

func (e *writeError) Error() string { return "write the samples: " + e.err.Error() }

func (e *writeError) Unwrap() error { return e.err }

// samplesFile is samples.csv, written under a temporary name from its first row on.
type samplesFile struct {
	f     *os.File
	w     *bufio.Writer
	dir   string
	path  string
	left  int64
	bytes uint64
	crc   uint32
}

// write appends the rows of r in time order until the next one would go over the limit.
func (s *samplesFile) write(ctx context.Context, pod string, r *reply) (rows int, err error) {
	var buf bytes.Buffer
	enc := csv.NewWriter(&buf)
	for _, v := range r.samples {
		if ctx.Err() != nil {
			return rows, ctx.Err()
		}
		buf.Reset()
		if s.f == nil {
			_ = enc.Write(samplesHeader)
		}
		in := r.series[v.series]
		_ = enc.Write([]string{
			csvfmt.EncodeString(in.name), csvfmt.EncodeString(in.labels), csvfmt.EncodeString(pod),
			csvfmt.EncodeString(in.agentID), csvfmt.EncodeTimestamp(v.unixNano), csvfmt.EncodeFloat(v.value),
		})
		enc.Flush()
		if err = enc.Error(); err != nil {
			return rows, &writeError{err}
		}
		if int64(buf.Len()) > s.left {
			return rows, nil
		}
		if err = s.append(buf.Bytes()); err != nil {
			return rows, &writeError{err}
		}
		rows++
	}
	return rows, nil
}

func (s *samplesFile) append(p []byte) error {
	if s.f == nil {
		dir := filepath.Join(s.dir, filepath.FromSlash(samplesDir))
		if err := resume.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		f, err := os.CreateTemp(dir, resume.TempPattern(samplesPath))
		if err != nil {
			return err
		}
		s.f, s.w, s.path = f, bufio.NewWriter(f), f.Name()
	}
	s.left -= int64(len(p))
	s.bytes += uint64(len(p))
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
	_, err := s.w.Write(p)
	return err
}

// finish gives the file its name and describes it; without a row there is none.
func (s *samplesFile) finish() ([]manifest.File, error) {
	if s.f == nil {
		return []manifest.File{}, nil
	}
	if err := s.w.Flush(); err != nil {
		return nil, &writeError{err}
	}
	err := resume.CommitFile(s.f, s.target())
	if _, statErr := os.Lstat(s.path); errors.Is(statErr, os.ErrNotExist) {
		s.path = s.target() // renamed, also when the sync after it failed
	}
	if err != nil {
		return nil, &writeError{err}
	}
	return []manifest.File{{Path: samplesPath, Bytes: s.bytes, CRC32: manifest.FormatCRC32(s.crc)}}, nil
}

func (s *samplesFile) target() string { return filepath.Join(s.dir, filepath.FromSlash(samplesPath)) }

// keep makes discard leave the file: the manifest names it. An entry without a file makes the
// samples.csv of a killed run useless.
func (s *samplesFile) keep() {
	if s.f == nil {
		_ = os.Remove(s.target())
	}
	s.path = ""
}

// discard removes what a run that ends without a manifest entry wrote, and the directories of
// samples.csv where they are empty.
func (s *samplesFile) discard() {
	if s.path != "" {
		_ = s.f.Close()
		_ = os.Remove(s.path)
	}
	for _, d := range []string{samplesDir, path.Dir(samplesDir)} {
		d = filepath.Join(s.dir, filepath.FromSlash(d))
		if info, err := os.Lstat(d); err == nil && info.IsDir() {
			_ = os.Remove(d)
		}
	}
}

// checkSamples refuses anything below samplesDir but what a killed run left, and removes its
// temporary files.
func checkSamples(dir string) error {
	own := filepath.Join(dir, filepath.FromSlash(samplesDir))
	for _, d := range []string{filepath.Dir(own), own} {
		info, err := os.Lstat(d)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", d)
		}
	}
	entries, err := os.ReadDir(own)
	if err != nil {
		return err
	}
	name := path.Base(samplesPath)
	for _, e := range entries {
		if e.IsDir() || e.Name() != name && !resume.IsTemp(name, e.Name()) {
			return fmt.Errorf("%s holds %s", own, e.Name())
		}
	}
	return resume.RemoveTemps(filepath.Join(own, name))
}
