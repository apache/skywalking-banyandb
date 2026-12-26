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

package schemasync

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
)

// The groups are kept in memory too, so the first of them can already be over the limit: before
// any call to the server and before any file.
func TestExportWithin_GroupOverTheMemoryLimit(t *testing.T) {
	dir := t.TempDir()
	g := &commonv1.Group{Metadata: &commonv1.Metadata{Name: "sw_record"}, Catalog: commonv1.Catalog_CATALOG_STREAM}
	memory := allowance.New("the metadata", 1)
	_, err := ExportWithin(t.Context(), nil, []*commonv1.Group{g}, dir, memory, nil)
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, err, &exceeded)
	require.Equal(t, "the metadata", exceeded.What)
	require.Zero(t, memory.Used())
	entries, readErr := os.ReadDir(dir)
	require.NoError(t, readErr)
	require.Empty(t, entries)
}
