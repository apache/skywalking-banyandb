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

package resume

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
)

// The writer keeps 4096 bytes before it writes them. A JSON string of 4094 characters is exactly
// that long, so nothing is written, and nothing is taken from the limit, before the line break
// is added.
func TestWriteFileWithin_LineBreakOverTheLimit(t *testing.T) {
	value := strings.Repeat("a", 4094)
	path := filepath.Join(t.TempDir(), "f.json")
	for _, limit := range []uint64{4095, 4096} {
		disk := allowance.New("the files", limit)
		var exceeded *allowance.ExceededError
		require.ErrorAs(t, WriteFileWithin(t.Context(), path, value, disk), &exceeded, "limit %d", limit)
		require.NoFileExists(t, path)
		require.Zero(t, disk.Used(), "limit %d: what was taken is given back", limit)
	}
	disk := allowance.New("the files", 4097)
	require.NoError(t, WriteFileWithin(t.Context(), path, value, disk))
	require.Equal(t, uint64(4097), disk.Used())
}

// The sync of the directory comes after the new file has replaced the old one. When it fails, the
// file at the path is the new one: the error says so, and the limit counts the file that is there.
func TestWriteFileWithin_FailedDirectorySync(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a directory that can be written and not opened")
	}
	dir := filepath.Join(t.TempDir(), "out")
	require.NoError(t, os.Mkdir(dir, 0o700))
	path := filepath.Join(dir, "f.json")
	disk := allowance.New("the files", 1<<20)
	require.NoError(t, WriteFileWithin(t.Context(), path, "old", disk))
	oldBytes := disk.Used()

	// Files can be made and renamed in the directory, and it cannot be opened to sync it.
	require.NoError(t, os.Chmod(dir, 0o300))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	err := WriteFileWithin(t.Context(), path, "the new one, which is longer", disk)
	require.NoError(t, os.Chmod(dir, 0o700))
	var published *PublishedError
	require.ErrorAs(t, err, &published, "a failure after the rename says that the file is there")
	require.ErrorContains(t, err, "write "+path)
	require.ErrorIs(t, err, os.ErrPermission, "the cause is still there to ask for")

	data, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	require.Contains(t, string(data), "the new one, which is longer")
	require.Equal(t, uint64(len(data)), disk.Used(), "the bytes of the file that is at the path")
	require.NotEqual(t, oldBytes, disk.Used())
	entries, readErr := os.ReadDir(dir)
	require.NoError(t, readErr)
	require.Len(t, entries, 1, "no temporary file is left")
}

// A failure before the rename is no PublishedError, and the old file stays.
func TestWriteFileWithin_FailureBeforeTheRenameLeavesTheOldFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.json")
	disk := allowance.New("the files", 16)
	require.NoError(t, WriteFileWithin(t.Context(), path, "old", disk))
	oldBytes := disk.Used()
	err := WriteFileWithin(t.Context(), path, strings.Repeat("n", 100), disk)
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, err, &exceeded)
	var published *PublishedError
	require.NotErrorAs(t, err, &published)
	data, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	require.Contains(t, string(data), "old")
	require.Equal(t, oldBytes, disk.Used())
}
