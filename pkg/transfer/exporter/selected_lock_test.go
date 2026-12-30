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

package exporter

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/config"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
	"github.com/apache/skywalking-banyandb/pkg/transfer/schemasync"
)

// An export that starts while a collection runs is kept out of its directory, wherever that export
// keeps its progress file.
func TestCollectNativeLogs_HoldsTheLockOfItsDirectory(t *testing.T) {
	f := logFake(exampleNodes())
	var output string
	var tries []error
	f.onCreateAttempt = func(*fakeLiaison, int) {
		unlock, err := resume.Lock(filepath.Join(output, manifest.FileName))
		if err == nil {
			_ = unlock()
		}
		tries = append(tries, err)
	}
	r := collectFrom(t, f, func(c *NativeLogCollection, _ *collectionBounds) { output = c.Output })
	require.NoError(t, r.err, "%s", r.log)
	require.NotEmpty(t, tries, "nobody tried to lock the directory")
	for _, err := range tries {
		require.ErrorIs(t, err, resume.ErrLocked, "the directory is locked while the collection runs")
	}
	require.NoFileExists(t, filepath.Join(output, folderLockName), "the lock file goes with the run")
}

// A directory that cannot be locked may have another writer: nothing is asked of the cluster, and
// nothing is left behind.
func TestCollectNativeLogs_DirectoryItCannotLock(t *testing.T) {
	saved := lockWith
	defer func() { lockWith = saved }()
	lockWith = func(path string, _ io.Writer) (func() error, error) {
		return nil, fmt.Errorf("%s cannot be locked: %w", path, errors.New("no locks available"))
	}
	f := logFake(exampleNodes())
	r := collectFrom(t, f, nil)
	requireExit(t, r.err, exitcode.ExitUsage, "cannot be locked: no locks available")
	require.Zero(t, f.createAttempts)
	require.Empty(t, f.schema.calls())
	require.NoDirExists(t, r.c.Output)
}

// A file system without locks is warned about and is no reason to refuse, as for an export.
func TestCollectNativeLogs_GoesOnWhenTheFileSystemHasNoLocks(t *testing.T) {
	saved := lockWith
	defer func() { lockWith = saved }()
	lockWith = func(path string, _ io.Writer) (func() error, error) {
		return nil, fmt.Errorf("%s cannot be locked: %w", path, fs.ErrLockUnsupported)
	}
	r := collectFrom(t, logFake(exampleNodes()), nil)
	require.NoError(t, r.err, "%s", r.log)
	require.Contains(t, r.log.String(), filepath.Join(r.c.Output, manifest.FileName)+" cannot be locked")
}

// The lock file of the directory is a file beside the CSV files, so it counts against their limit
// like the lock file of the progress file: a limit one byte short of the two stops the run before
// it asks the cluster for anything.
func TestCollectNativeLogs_ItsLockFilesCountAgainstTheFileLimit(t *testing.T) {
	f := logFake(exampleNodes())
	var output string
	var locks uint64
	f.onCreateAttempt = func(*fakeLiaison, int) {
		for _, name := range []string{folderLockName, filepath.Base(resume.LockPath(ProgressPath(config.Export{Output: output})))} {
			info, err := os.Stat(filepath.Join(output, name))
			if assert.NoError(t, err) {
				locks += uint64(info.Size())
			}
		}
	}
	r := collectFrom(t, f, func(c *NativeLogCollection, _ *collectionBounds) { output = c.Output })
	require.NoError(t, r.err, "%s", r.log)
	require.Positive(t, locks)

	f = logFake(exampleNodes())
	r = collectFrom(t, f, func(_ *NativeLogCollection, b *collectionBounds) { b.files = locks - 1 })
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, r.err, &exceeded)
	require.Equal(t, "the files beside the CSV files", exceeded.What)
	require.Empty(t, f.schema.calls(), "stopped at the lock files")
}

// An export that starts in the moment after the directory was made takes the lock and writes its
// schema. The collection that loses the lock deletes nothing of it.
func TestCollectNativeLogs_LockHeldByAnotherExportKeepsItsFiles(t *testing.T) {
	saved := lockWith
	defer func() { lockWith = saved }()
	var schemaFile string
	lockWith = func(path string, _ io.Writer) (func() error, error) {
		schemaFile = filepath.Join(filepath.Dir(path), schemasync.Dir, "stream.jsonl")
		require.NoError(t, os.MkdirAll(filepath.Dir(schemaFile), 0o700))
		require.NoError(t, os.WriteFile(schemaFile, []byte("of the other export"), 0o600))
		return nil, fmt.Errorf("another bydbctl is using %s (%w)", path, resume.ErrLocked)
	}
	f := logFake(exampleNodes())
	r := collectFrom(t, f, nil)
	requireExit(t, r.err, exitcode.ExitUsage, "another bydbctl is using")
	require.Zero(t, f.createAttempts)
	require.FileExists(t, schemaFile, "the schema of the export that holds the lock")
	require.DirExists(t, r.c.Output)
}
