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

// What another collector or a later version put into the block, beside the sources and inside
// them, comes back from AddSource as it went in.
func TestAddSource_KeepsWhatItDoesNotKnowOfTheBlock(t *testing.T) {
	const before = `{"version":3,"sources":{"fodc_metrics":{"samples":18446744073709551615}},` +
		`"reviewedBy":{"tool":"later","count":18446744073709551615}}`
	m := &Manifest{RCA: json.RawMessage(before)}
	require.NoError(t, m.AddSource(NativeLogSource, map[string]int{"version": 1}))

	var got map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(m.RCA, &got))
	require.Len(t, got, 3)
	require.Equal(t, "3", string(got["version"]), "the version of the block is not this collector's to change")
	require.Equal(t, `{"tool":"later","count":18446744073709551615}`, string(got["reviewedBy"]))
	block, err := m.RCABlock()
	require.NoError(t, err)
	require.Len(t, block.Sources, 2)
	require.Equal(t, `{"samples":18446744073709551615}`, string(block.Sources["fodc_metrics"]))
	require.JSONEq(t, `{"version":1}`, string(block.Sources[NativeLogSource]))
}

// A block that holds nothing yet, however that is written, gets this version and the one entry.
func TestAddSource_BlockThatHoldsNothing(t *testing.T) {
	for name, before := range map[string]string{"absent": "", "null": "null", "empty": "{}", "null sources": `{"sources":null}`} {
		t.Run(name, func(t *testing.T) {
			m := &Manifest{RCA: json.RawMessage(before)}
			require.NoError(t, m.AddSource(NativeLogSource, map[string]int{"version": 1}))
			block, err := m.RCABlock()
			require.NoError(t, err)
			require.Equal(t, RCAVersion, block.Version)
			require.Len(t, block.Sources, 1)
		})
	}
}

// A block that cannot be read is left as it is: writing over it would destroy evidence.
func TestAddSource_BlockItCannotRead(t *testing.T) {
	for name, tc := range map[string]struct{ before, says string }{
		"the block is not an object":    {`[1]`, "decode the rca block of the manifest"},
		"the sources are not an object": {`{"version":1,"sources":[1]}`, "decode the sources of the rca block"},
	} {
		t.Run(name, func(t *testing.T) {
			m := &Manifest{RCA: json.RawMessage(tc.before)}
			require.ErrorContains(t, m.AddSource(NativeLogSource, map[string]int{"version": 1}), tc.says)
			require.Equal(t, tc.before, string(m.RCA))
		})
	}
}

// A manifest of an ordinary export has no block, and a block that is not an object is an error.
func TestRCABlock_WithoutABlockAndWithOneItCannotRead(t *testing.T) {
	block, err := (&Manifest{}).RCABlock()
	require.NoError(t, err)
	require.Zero(t, block.Version)
	require.Empty(t, block.Sources)

	_, err = (&Manifest{RCA: json.RawMessage(`[1]`)}).RCABlock()
	require.ErrorContains(t, err, "decode the rca block of the manifest")
}

// manyIncompleteUnits is an entry whose list of units is long and whose names need escaping, so
// that its encoding is much longer than the names.
func manyIncompleteUnits() *NativeLog {
	entry := exampleNativeLog()
	for i := range 2000 {
		entry.IncompleteUnits = append(entry.IncompleteUnits, IncompleteUnit{
			StorageNode: fmt.Sprintf("node \"%d\" <&>\n\u2028", i), Segment: "seg\t2026-12-22", Reason: ReasonNotCollected,
		})
	}
	return entry
}

// The bytes of the encoded entry and of the block that holds it are asked of the metadata limit
// before they are kept. The block stays taken, the entry beside it is given back.
func TestAddSourceWithin_TakesWhatItEncodes(t *testing.T) {
	entry := manyIncompleteUnits()
	unbounded := &Manifest{}
	require.NoError(t, unbounded.AddSource(NativeLogSource, entry))
	block, err := unbounded.RCABlock()
	require.NoError(t, err)
	blockBytes, entryBytes := uint64(len(unbounded.RCA)), uint64(len(block.Sources[NativeLogSource]))
	require.Greater(t, entryBytes, uint64(2000*40), "the escapes are counted as they are written")

	add := func(limit uint64) (*Manifest, *allowance.Allowance, error) {
		m, metadata := &Manifest{}, allowance.New("the metadata", limit)
		return m, metadata, m.AddSourceWithin(NativeLogSource, entry, metadata)
	}
	fails, fits := uint64(0), 4*blockBytes
	for fits-fails > 1 {
		mid := fails + (fits-fails)/2
		if _, _, addErr := add(mid); addErr == nil {
			fits = mid
		} else {
			fails = mid
		}
	}
	require.Equal(t, entryBytes+blockBytes, fits, "the entry and the block are held at the same time")

	m, metadata, err := add(fits)
	require.NoError(t, err)
	require.Equal(t, string(unbounded.RCA), string(m.RCA), "the limit does not change what is written")
	require.Equal(t, blockBytes, metadata.Used())

	var exceeded *allowance.ExceededError
	m, metadata, err = add(fails)
	require.ErrorAs(t, err, &exceeded)
	require.ErrorContains(t, err, "encode the rca block: the metadata: over the limit")
	require.Empty(t, m.RCA, "a block that does not fit is not kept")
	require.Zero(t, metadata.Used())

	m, metadata, err = add(entryBytes - 1)
	require.ErrorAs(t, err, &exceeded)
	require.ErrorContains(t, err, "encode the native_log entry: the metadata: over the limit")
	require.Empty(t, m.RCA)
	require.Zero(t, metadata.Used())
}

// A block that was there stays when the new one does not fit.
func TestAddSourceWithin_KeepsTheBlockThatWasThere(t *testing.T) {
	const before = `{"version":1,"sources":{"fodc_metrics":{"samples":1}}}`
	m, metadata := &Manifest{RCA: json.RawMessage(before)}, allowance.New("the metadata", 100)
	var exceeded *allowance.ExceededError
	require.ErrorAs(t, m.AddSourceWithin(NativeLogSource, manyIncompleteUnits(), metadata), &exceeded)
	require.Equal(t, before, string(m.RCA))
	require.Zero(t, metadata.Used())
}
