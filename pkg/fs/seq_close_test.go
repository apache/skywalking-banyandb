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

package fs

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const seqCloseIOSize = 256 * 1024

func newSeqCloseFS(t *testing.T) *localFileSystem {
	lfs := NewLocalFileSystemWithLoggerAndLimit(logger.GetLogger("test"), seqCloseIOSize*1024*10).(*localFileSystem)
	require.Equal(t, seqCloseIOSize, lfs.ioSize)
	return lfs
}

func TestSeqWriterDoubleCloseReleasesBufferOnce(t *testing.T) {
	lfs := newSeqCloseFS(t)
	dir := t.TempDir()
	// sync.Pool drops some puts under the race detector, so repeat to make a shared buffer show up.
	for round := 0; round < 16; round++ {
		f, err := lfs.CreateFile(filepath.Join(dir, "closed"), 0o600)
		require.NoError(t, err)
		refsBefore := bufWriterPool.RefsCount()
		sw := f.SequentialWrite()
		_, err = sw.Write([]byte("closed"))
		require.NoError(t, err)
		require.NoError(t, sw.Close())
		require.NoError(t, sw.Close(), "a second Close must be a no-op")
		require.Equal(t, refsBefore, bufWriterPool.RefsCount(), "the buffer must go back to the pool once")
		require.NoError(t, f.Close())

		pathA, pathB := filepath.Join(dir, "a"), filepath.Join(dir, "b")
		fa, err := lfs.CreateFile(pathA, 0o600)
		require.NoError(t, err)
		fb, err := lfs.CreateFile(pathB, 0o600)
		require.NoError(t, err)
		wa := fa.SequentialWrite().(*seqWriter)
		wb := fb.SequentialWrite().(*seqWriter)
		require.True(t, wa.writer != wb.writer, "two writers must not share a pooled buffer")
		_, err = wa.Write([]byte("aaaa"))
		require.NoError(t, err)
		_, err = wb.Write([]byte("bbbbbb"))
		require.NoError(t, err)
		require.NoError(t, wa.Close())
		require.NoError(t, wb.Close())
		require.NoError(t, fa.Close())
		require.NoError(t, fb.Close())

		gotA, err := os.ReadFile(pathA)
		require.NoError(t, err)
		require.Equal(t, []byte("aaaa"), gotA)
		gotB, err := os.ReadFile(pathB)
		require.NoError(t, err)
		require.Equal(t, []byte("bbbbbb"), gotB)
	}
}

func TestSeqWriterCloseAfterFailureReleasesBufferOnce(t *testing.T) {
	lfs := newSeqCloseFS(t)
	for _, tc := range []struct {
		writeSize func(bufSize int) int
		name      string
		writeErr  bool
	}{
		{name: "write fails", writeSize: func(bufSize int) int { return bufSize + 1 }, writeErr: true},
		{name: "flush fails", writeSize: func(int) int { return 8 }},
		{name: "sync fails", writeSize: func(int) int { return 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := lfs.CreateFile(filepath.Join(t.TempDir(), "f"), 0o600)
			require.NoError(t, err)
			refsBefore := bufWriterPool.RefsCount()
			sw := f.SequentialWrite().(*seqWriter)
			require.NoError(t, f.(*LocalFile).file.Close())
			if size := tc.writeSize(sw.writer.Size()); size > 0 {
				_, err = sw.Write(bytes.Repeat([]byte{'x'}, size))
				require.Equal(t, tc.writeErr, err != nil)
			}
			require.Error(t, sw.Close())
			require.NoError(t, sw.Close(), "a second Close must be a no-op")
			require.Equal(t, refsBefore, bufWriterPool.RefsCount(), "the buffer must go back to the pool once")
		})
	}
}

func TestSeqReaderDoubleCloseReleasesBufferOnce(t *testing.T) {
	lfs := newSeqCloseFS(t)
	dir := t.TempDir()
	contentA := bytes.Repeat([]byte{'a'}, seqCloseIOSize)
	contentB := bytes.Repeat([]byte{'b'}, seqCloseIOSize)
	pathA, pathB := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	require.NoError(t, os.WriteFile(pathA, contentA, 0o600))
	require.NoError(t, os.WriteFile(pathB, contentB, 0o600))
	fa, err := lfs.OpenFile(pathA)
	require.NoError(t, err)
	defer fa.Close()
	fb, err := lfs.OpenFile(pathB)
	require.NoError(t, err)
	defer fb.Close()

	for round := 0; round < 16; round++ {
		refsBefore := bufReaderPool.RefsCount()
		sr := fa.SequentialRead()
		require.True(t, sr.(*seqReader).pooled)
		require.NoError(t, sr.Close())
		require.NoError(t, sr.Close(), "a second Close must be a no-op")
		require.Equal(t, refsBefore, bufReaderPool.RefsCount(), "the buffer must go back to the pool once")

		ra := fa.SequentialRead().(*seqReader)
		rb := fb.SequentialRead().(*seqReader)
		require.True(t, ra.reader != rb.reader, "two readers must not share a pooled buffer")
		gotA, readErr := io.ReadAll(ra)
		require.NoError(t, readErr)
		gotB, readErr := io.ReadAll(rb)
		require.NoError(t, readErr)
		require.True(t, bytes.Equal(contentA, gotA), "reader a must return the bytes of file a")
		require.True(t, bytes.Equal(contentB, gotB), "reader b must return the bytes of file b")
		require.NoError(t, ra.Close())
		require.NoError(t, rb.Close())
	}
}
