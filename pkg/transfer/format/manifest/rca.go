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
	jsonv2 "encoding/json/v2"
	"fmt"

	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
)

// The versions of the rca block and of the entry of native logs in it. They change independently
// of each other and of ArtifactVersion.
const (
	RCAVersion       = 1
	NativeLogVersion = 1
)

// NativeLogSource is the name of the entry of native logs.
const NativeLogSource = "native_log"

// RCA is the rca block of a manifest. It describes evidence that was collected for an incident:
// one entry per kind of source, each written by its own collector. An entry is kept as it is, so
// that a collector leaves the others alone, the ones it does not know included.
type RCA struct {
	Sources map[string]json.RawMessage `json:"sources"`
	Version int                        `json:"version"`
}

// RCABlock decodes the rca block of the manifest. A manifest without one gives an empty block,
// whose version is zero.
func (m *Manifest) RCABlock() (*RCA, error) {
	block := &RCA{}
	if len(m.RCA) == 0 {
		return block, nil
	}
	if err := json.Unmarshal(m.RCA, block); err != nil {
		return nil, fmt.Errorf("decode the rca block of the manifest: %w", err)
	}
	return block, nil
}

// The keys of the rca block that this version reads.
const (
	rcaSources = "sources"
	rcaVersion = "version"
)

// AddSource adds the entry of a source to the rca block and refuses to replace one. Whatever else
// the block holds, beside its sources and in the entries of other sources, is written back as it
// was read: another collector or a later version may have put it there.
func (m *Manifest) AddSource(name string, entry any) error {
	return m.AddSourceWithin(name, entry, nil)
}

// AddSourceWithin is AddSource that takes from metadata every byte it encodes before it keeps the
// byte: those of the entry, and those of the block with the entry in it. An entry lists what the
// cluster reported, so its size is not the caller's to decide. The bytes of the entry are given
// back once the block holds them, and those of the block stay taken, because the manifest keeps
// the block. When they do not fit, the manifest is as it was and nothing stays taken.
func (m *Manifest) AddSourceWithin(name string, entry any, metadata *allowance.Allowance) error {
	var block map[string]json.RawMessage
	if len(m.RCA) != 0 {
		if err := json.Unmarshal(m.RCA, &block); err != nil {
			return fmt.Errorf("decode the rca block of the manifest: %w", err)
		}
	}
	var sources map[string]json.RawMessage
	if raw, found := block[rcaSources]; found {
		if err := json.Unmarshal(raw, &sources); err != nil {
			return fmt.Errorf("decode the sources of the rca block: %w", err)
		}
	}
	if _, exists := sources[name]; exists {
		return fmt.Errorf("the manifest already describes a %s collection", name)
	}
	raw := &allowedBuffer{metadata: metadata}
	defer raw.giveBack()
	// The options are those of json.Marshal, which holds the whole encoding before it is counted.
	if err := jsonv2.MarshalWrite(raw, entry, json.DefaultOptionsV1()); err != nil {
		return fmt.Errorf("encode the %s entry: %w", name, err)
	}
	// A block or sources that were absent or null are nil maps here, so both are built anew.
	out := make(map[string]any, len(block)+2)
	for key, value := range block {
		out[key] = value
	}
	if _, found := out[rcaVersion]; !found {
		out[rcaVersion] = RCAVersion
	}
	merged := make(map[string]json.RawMessage, len(sources)+1)
	for key, value := range sources {
		merged[key] = value
	}
	merged[name] = raw.data
	out[rcaSources] = merged
	encoded := &allowedBuffer{metadata: metadata}
	if err := jsonv2.MarshalWrite(encoded, out, json.DefaultOptionsV1()); err != nil {
		encoded.giveBack()
		return fmt.Errorf("encode the rca block: %w", err)
	}
	m.RCA = encoded.data
	return nil
}

// allowedBuffer keeps what is written to it and asks metadata before each write.
type allowedBuffer struct {
	metadata *allowance.Allowance
	data     []byte
}

func (b *allowedBuffer) Write(p []byte) (int, error) {
	if err := b.metadata.Take(uint64(len(p))); err != nil {
		return 0, err
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

// giveBack gives back what the buffer took, of bytes that are no longer kept.
func (b *allowedBuffer) giveBack() {
	b.metadata.Give(uint64(len(b.data)))
	b.data = nil
}

// Coverage tells whether every row that was asked for and that the snapshots held is in the files.
type Coverage string

// The result coverages.
const (
	CoverageComplete Coverage = "complete"
	CoveragePartial  Coverage = "partial"
)

// ProducerState tells whether rows of a producer were found. Neither value says that the producer
// was up.
type ProducerState string

// The producer states.
const (
	ProducerObserved ProducerState = "observed"
	ProducerUnknown  ProducerState = "unknown"
)

// IncompleteReason is why a unit is not proven complete.
type IncompleteReason string

// The reasons of an incomplete unit.
const (
	ReasonLimit        IncompleteReason = "limit"
	ReasonUndecidable  IncompleteReason = "undecidable_rows"
	ReasonNotCollected IncompleteReason = "not_collected"
)

// NativeLog is the entry of a collection of native logs. Times are RFC 3339 in UTC.
type NativeLog struct {
	Scope          NativeLogScope `json:"scope"`
	Tool           string         `json:"tool"`
	FieldsEncoding string         `json:"fieldsEncoding"`
	ResultCoverage Coverage       `json:"resultCoverage"`
	// CoveredUntil is set for a partial result only: every selected row of the snapshots before it
	// is in the files. Rows after it may be there too.
	CoveredUntil string `json:"coveredUntil,omitempty"`
	// StoppedBy is the limit that left rows out: rows or bytes.
	StoppedBy        string             `json:"stoppedBy,omitempty"`
	Snapshot         NativeLogSnapshot  `json:"snapshot"`
	ProducerCoverage []ProducerCoverage `json:"producerCoverage"`
	IncompleteUnits  []IncompleteUnit   `json:"incompleteUnits"`
	Limits           NativeLogLimits    `json:"limits"`
	Version          int                `json:"version"`
}

// HasGaps reports whether the evidence leaves something open: rows may be missing, or nothing was
// found of a producer in a level that was asked for.
func (n *NativeLog) HasGaps() bool {
	if n.ResultCoverage != CoverageComplete {
		return true
	}
	for _, pc := range n.ProducerCoverage {
		for _, rows := range pc.Rows {
			if rows == 0 {
				return true
			}
		}
	}
	return false
}

// NativeLogScope is what was asked for: the rows of a stream in [Start, End) of every producer in
// every level.
type NativeLogScope struct {
	Group     string   `json:"group"`
	Stream    string   `json:"stream"`
	Start     string   `json:"start"`
	End       string   `json:"end"`
	Producers []string `json:"producers"`
	Levels    []string `json:"levels"`
}

// NativeLogLimits are the hard limits of the collection.
type NativeLogLimits struct {
	MaxRows  uint64 `json:"maxRows"`
	MaxBytes uint64 `json:"maxBytes"`
}

// NativeLogSnapshot is what is known of when the snapshots were taken. Every storage node takes its
// own, so there is no time of the whole.
type NativeLogSnapshot struct {
	// SessionRequestedAt and SessionReadyAt are times of the client's clock.
	SessionRequestedAt string            `json:"sessionRequestedAt"`
	SessionReadyAt     string            `json:"sessionReadyAt"`
	StorageNodes       []StorageSnapshot `json:"storageNodes"`
}

// StorageSnapshot is when a storage node began its snapshot, by its own clock.
type StorageSnapshot struct {
	ID        string `json:"id"`
	StartedAt string `json:"startedAt"`
}

// ProducerCoverage is what was found of one producer, with its rows per level, zeros included.
type ProducerCoverage struct {
	Rows     map[string]uint64 `json:"rows"`
	Producer string            `json:"producer"`
	State    ProducerState     `json:"state"`
}

// IncompleteUnit is a unit that is not proven complete.
type IncompleteUnit struct {
	StorageNode string           `json:"storageNode"`
	Segment     string           `json:"segment"`
	Reason      IncompleteReason `json:"reason"`
}
