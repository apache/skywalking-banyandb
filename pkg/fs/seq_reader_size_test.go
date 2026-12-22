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

func TestSequentialReadSizesTheBufferByTheFile(t *testing.T) {
	const ioSize = 256 * 1024
	lfs := NewLocalFileSystemWithLoggerAndLimit(logger.GetLogger("test"), ioSize*1024*10).(*localFileSystem)
	require.Equal(t, ioSize, lfs.ioSize)

	for _, tc := range []struct {
		name       string
		fileSize   int
		wantBuffer int
		wantPooled bool
	}{
		{name: "empty", fileSize: 0, wantBuffer: 4096},
		{name: "small", fileSize: 100, wantBuffer: 4096},
		{name: "a few pages", fileSize: 3*4096 + 1, wantBuffer: 4 * 4096},
		{name: "as big as the buffer", fileSize: ioSize, wantBuffer: ioSize, wantPooled: true},
		{name: "bigger", fileSize: ioSize + 1, wantBuffer: ioSize, wantPooled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := bytes.Repeat([]byte{'x'}, tc.fileSize)
			path := filepath.Join(t.TempDir(), "f")
			require.NoError(t, os.WriteFile(path, content, 0o600))
			f, err := lfs.OpenFile(path)
			require.NoError(t, err)
			defer f.Close()

			refsBefore := bufReaderPool.RefsCount()
			sr := f.SequentialRead().(*seqReader)
			require.Equal(t, tc.wantBuffer, sr.reader.Size())
			require.Equal(t, tc.wantPooled, sr.pooled)
			got, err := io.ReadAll(sr)
			require.NoError(t, err)
			require.Equal(t, content, got)
			require.NoError(t, sr.Close())
			require.Equal(t, refsBefore, bufReaderPool.RefsCount(), "Close must return a reader to the pool only if it was taken from it")
		})
	}
}
