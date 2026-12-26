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

package manifest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
)

// designExample is the native_log entry of docs/design/0.13.0/rca/README.md, section 9.
const designExample = `{
  "version": 1,
  "scope": {
    "group": "_monitoring_log",
    "stream": "log",
    "start": "2026-12-22T10:00:00Z",
    "end": "2026-12-22T10:05:00Z",
    "producers": ["10.0.0.5:17912"],
    "levels": ["error", "warn"]
  },
  "limits": {"maxRows": 10000, "maxBytes": 33554432},
  "snapshot": {
    "sessionRequestedAt": "2026-12-22T10:06:00.100Z",
    "sessionReadyAt": "2026-12-22T10:06:00.900Z",
    "storageNodes": [{"id": "data-0:17912", "startedAt": "2026-12-22T10:06:00.250Z"}]
  },
  "tool": "bydbctl 0.13.0",
  "fieldsEncoding": "base64",
  "resultCoverage": "partial",
  "coveredUntil": "2026-12-22T10:00:00Z",
  "stoppedBy": "rows",
  "producerCoverage": [
    {"producer": "10.0.0.5:17912", "state": "observed", "rows": {"error": 12, "warn": 9988}}
  ],
  "incompleteUnits": [
    {"storageNode": "data-0:17912", "segment": "20261222", "reason": "limit"},
    {"storageNode": "data-1:17912", "segment": "20261222", "reason": "not_collected"}
  ]
}`

func exampleNativeLog() *NativeLog {
	return &NativeLog{
		Version: NativeLogVersion, Tool: "bydbctl 0.13.0", FieldsEncoding: "base64",
		Scope: NativeLogScope{
			Group: "_monitoring_log", Stream: "log", Start: "2026-12-22T10:00:00Z", End: "2026-12-22T10:05:00Z",
			Producers: []string{"10.0.0.5:17912"}, Levels: []string{"error", "warn"},
		},
		Limits: NativeLogLimits{MaxRows: 10000, MaxBytes: 33554432},
		Snapshot: NativeLogSnapshot{
			SessionRequestedAt: "2026-12-22T10:06:00.100Z", SessionReadyAt: "2026-12-22T10:06:00.900Z",
			StorageNodes: []StorageSnapshot{{ID: "data-0:17912", StartedAt: "2026-12-22T10:06:00.250Z"}},
		},
		ResultCoverage: CoveragePartial, CoveredUntil: "2026-12-22T10:00:00Z", StoppedBy: "rows",
		ProducerCoverage: []ProducerCoverage{{Producer: "10.0.0.5:17912", State: ProducerObserved, Rows: map[string]uint64{"error": 12, "warn": 9988}}},
		IncompleteUnits: []IncompleteUnit{
			{StorageNode: "data-0:17912", Segment: "20261222", Reason: ReasonLimit},
			{StorageNode: "data-1:17912", Segment: "20261222", Reason: ReasonNotCollected},
		},
	}
}

func TestNativeLog_IsTheEntryOfTheDesign(t *testing.T) {
	got, err := json.Marshal(exampleNativeLog())
	require.NoError(t, err)
	require.JSONEq(t, designExample, string(got))
}

// The entry of a collector this version does not know must survive a read and a write unchanged,
// numbers no float64 can hold included.
func TestAddSource_LeavesOtherEntriesAlone(t *testing.T) {
	const foreign = `{"version":7,"samples":18446744073709551615,"nested":{"z":[1,null],"a":"<&>"}}`
	path := filepath.Join(t.TempDir(), FileName)
	m := &Manifest{ArtifactVersion: ArtifactVersion, Format: FormatCSV}
	require.NoError(t, m.AddSource("fodc_metrics", json.RawMessage(foreign)))
	require.NoError(t, Write(path, m))

	m, err := Read(path)
	require.NoError(t, err)
	require.NoError(t, m.AddSource(NativeLogSource, exampleNativeLog()))
	require.NoError(t, WriteWithin(t.Context(), path, m, nil))

	m, err = Read(path)
	require.NoError(t, err)
	block, err := m.RCABlock()
	require.NoError(t, err)
	require.Equal(t, RCAVersion, block.Version)
	require.Len(t, block.Sources, 2)
	require.JSONEq(t, foreign, string(block.Sources["fodc_metrics"]))
	require.Contains(t, string(block.Sources["fodc_metrics"]), "18446744073709551615")
	require.JSONEq(t, designExample, string(block.Sources[NativeLogSource]))

	require.ErrorContains(t, m.AddSource(NativeLogSource, exampleNativeLog()), "already describes a native_log collection")
}

func TestWrite_HasNoRCABlockWithoutASource(t *testing.T) {
	path := filepath.Join(t.TempDir(), FileName)
	require.NoError(t, Write(path, &Manifest{ArtifactVersion: ArtifactVersion}))
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NotContains(t, string(body), "rca")
}

func TestWriteWithin_WritesTheManifestOfWrite(t *testing.T) {
	m := &Manifest{ArtifactVersion: ArtifactVersion, Format: FormatCSV, Compress: CompressNone, ExportedAt: "2026-12-22T10:06:00Z", Warnings: []string{"a <b> & c"}}
	require.NoError(t, m.AddSource(NativeLogSource, exampleNativeLog()))
	for i := range 50 {
		src := UnitSource{Node: "data-0:17912", Shards: []Shard{{Shard: 1, RowCounts: map[string]uint64{"log": 2, "a": 1}, Parts: []Part{{ID: 1}}, Files: []File{}}}}
		m.Units = append(m.Units, Unit{Catalog: "STREAM", Group: "_monitoring_log", Segment: fmt.Sprintf("202612%02d", i), Sources: []UnitSource{src}})
	}
	dir := t.TempDir()
	whole, streamed := filepath.Join(dir, "whole.json"), filepath.Join(dir, "streamed.json")
	require.NoError(t, Write(whole, m))
	want, err := os.ReadFile(whole)
	require.NoError(t, err)

	disk := allowance.New("the files", uint64(len(want)))
	require.NoError(t, WriteWithin(t.Context(), streamed, m, disk), "exactly its size fits")
	got, err := os.ReadFile(streamed)
	require.NoError(t, err)
	require.Equal(t, string(want), string(got))
	require.Equal(t, uint64(len(want)), disk.Used())

	var exceeded *allowance.ExceededError
	short := filepath.Join(t.TempDir(), FileName)
	require.ErrorAs(t, WriteWithin(t.Context(), short, m, allowance.New("the files", uint64(len(want)-1))), &exceeded)
	require.NoFileExists(t, short, "a manifest that does not fit is not published")
}

func TestNativeLog_HasGaps(t *testing.T) {
	found := []ProducerCoverage{
		{Producer: "a", State: ProducerObserved, Rows: map[string]uint64{"error": 1, "warn": 2}},
		{Producer: "b", State: ProducerObserved, Rows: map[string]uint64{"error": 3, "warn": 4}},
	}
	require.False(t, (&NativeLog{ResultCoverage: CoverageComplete, ProducerCoverage: found}).HasGaps())
	require.True(t, (&NativeLog{ResultCoverage: CoveragePartial, ProducerCoverage: found}).HasGaps(), "rows of everything, but some may be missing")
	quietLevel := []ProducerCoverage{found[0], {Producer: "b", State: ProducerObserved, Rows: map[string]uint64{"error": 3, "warn": 0}}}
	require.True(t, (&NativeLog{ResultCoverage: CoverageComplete, ProducerCoverage: quietLevel}).HasGaps())
	require.True(t, (&NativeLog{}).HasGaps(), "an entry that says nothing proves nothing")
}
