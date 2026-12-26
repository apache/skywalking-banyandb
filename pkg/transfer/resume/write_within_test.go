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
	"path/filepath"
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
