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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"iter"
	"os"
	"strings"

	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
)

// ArtifactVersion is the artifact layout version written by this package.
const ArtifactVersion = 1

// FileName is the manifest file name at the artifact root.
const FileName = "manifest.json"

// The artifact formats, as Manifest.Format spells them.
const (
	// FormatCSV is an artifact of logical rows in CSV files.
	FormatCSV = "csv"
	// FormatNative is an artifact of engine files packed into .bnc containers.
	FormatNative = "native"
)

// The file compressions, as Manifest.Compress spells them.
const (
	CompressNone = "none"
	CompressGzip = "gzip"
)

// Manifest is the content of manifest.json.
type Manifest struct {
	Format     string  `json:"format"`
	Compress   string  `json:"compress"`
	ExportedAt string  `json:"exportedAt"`
	Source     Source  `json:"source"`
	Groups     []Group `json:"groups"`
	Units      []Unit  `json:"units"`
	// RCA describes evidence collected for an incident; nil in an ordinary export.
	RCA             *RCA     `json:"rca,omitempty"`
	SchemaFiles     []File   `json:"schemaFiles"`
	Warnings        []string `json:"warnings"`
	ArtifactVersion int      `json:"artifactVersion"`
	SchemaOnly      bool     `json:"schemaOnly,omitempty"`
}

// Source describes the exported cluster.
type Source struct {
	Nodes []Node `json:"nodes"`
}

// Node pairs a source node identity with its artifact directory name.
type Node struct {
	// ID is the raw node id, e.g. "10.0.0.5:17912".
	ID string `json:"id"`
	// Dir is the directory under nodes/, derived by NodeDir.
	Dir string `json:"dir"`
	// Timezone is the IANA time zone of the node at export time.
	Timezone string `json:"timezone"`
}

// Group describes an exported group. Stages[0] is always the group's own opts, named hot; the
// lifecycle stages follow in order, and one of them may also be named hot.
type Group struct {
	Name      string  `json:"name"`
	Catalog   string  `json:"catalog"`
	Stages    []Stage `json:"stages"`
	IndexMode bool    `json:"indexMode"`
}

// Stage describes one lifecycle stage of a group.
type Stage struct {
	Name            string `json:"name"`
	SegmentInterval string `json:"segmentInterval"`
	TTL             string `json:"ttl"`
	ShardNum        uint32 `json:"shardNum"`
	Replicas        uint32 `json:"replicas"`
}

// Unit is one exported unit: (catalog, group, stage, segment) with its sources.
type Unit struct {
	Catalog        string       `json:"catalog"`
	Group          string       `json:"group"`
	Stage          string       `json:"stage"`
	Segment        string       `json:"segment,omitempty"`
	SegmentVersion string       `json:"segmentVersion,omitempty"`
	Sources        []UnitSource `json:"sources"`
	MinTimestamp   int64        `json:"minTimestamp"`
	MaxTimestamp   int64        `json:"maxTimestamp"`
}

// UnitSource is the contribution of one source node to a unit. RowCounts and TotalCount count
// the rows of SegmentFiles; the rows of a shard's files are counted on the shard.
// For a native artifact, TotalCount is the document count of an index-mode series index from
// the Plan (0 for a group without index-mode measures), an upper bound of its rows.
type UnitSource struct {
	RowCounts    map[string]uint64 `json:"rowCounts,omitempty"`
	Node         string            `json:"node"`
	SegmentFiles []File            `json:"segmentFiles,omitempty"`
	Shards       []Shard           `json:"shards"`
	TotalCount   uint64            `json:"totalCount,omitempty"`
}

// Shard is the contribution of one source node to one shard of a unit. For a native artifact,
// TotalCount is the Plan's aggregate total count of the shard (ShardStat.total_count), or the
// document count of a property shard, which includes superseded versions and tombstones.
type Shard struct {
	RowCounts                  map[string]uint64 `json:"rowCounts"`
	Parts                      []Part            `json:"parts"`
	Files                      []File            `json:"files"`
	MinTimestamp               int64             `json:"minTimestamp"`
	MaxTimestamp               int64             `json:"maxTimestamp"`
	TotalCount                 uint64            `json:"totalCount"`
	DocCount                   uint64            `json:"docCount,omitempty"`
	EstimatedCompressedBytes   uint64            `json:"estimatedCompressedBytes"`
	EstimatedUncompressedBytes uint64            `json:"estimatedUncompressedBytes"`
	Shard                      uint32            `json:"shard"`
}

// Part describes one source part of a shard.
type Part struct {
	ID           uint64 `json:"id"`
	MinTimestamp int64  `json:"minTimestamp"`
	MaxTimestamp int64  `json:"maxTimestamp"`
	TotalCount   uint64 `json:"totalCount"`
}

// File registers one artifact file. Path is relative to the artifact root. EntryCount is
// required (above 0) for a .bnc volume and omitted for plain and CSV files.
type File struct {
	Path       string `json:"path"`
	CRC32      string `json:"crc32"`
	Bytes      uint64 `json:"bytes"`
	EntryCount uint32 `json:"entryCount,omitempty"`
}

// FileSets yields the data file sets of the manifest: the segment files of every unit source,
// then the files of each of its shards.
func (m *Manifest) FileSets() iter.Seq[[]File] {
	return func(yield func([]File) bool) {
		for _, u := range m.Units {
			for _, src := range u.Sources {
				if !yield(src.SegmentFiles) {
					return
				}
				for _, sh := range src.Shards {
					if !yield(sh.Files) {
						return
					}
				}
			}
		}
	}
}

// nodeDirPrefixLen bounds the readable prefix of a node directory name.
const nodeDirPrefixLen = 32

// NodeDir derives the artifact directory name of a node id: a readable prefix (lower-cased,
// runs of bytes outside [a-z0-9] collapsed into '-', trimmed of '-', "node" when empty, cut
// to 32 bytes), then '-' and the first 8 hex digits of the SHA-256 of the raw id, which keeps
// ids that differ only in case or punctuation apart.
func NodeDir(nodeID string) string {
	lower := strings.ToLower(nodeID)
	b := make([]byte, 0, len(lower))
	for i := 0; i < len(lower); i++ {
		c := lower[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			b = append(b, c)
			continue
		}
		if len(b) > 0 && b[len(b)-1] != '-' {
			b = append(b, '-')
		}
	}
	if len(b) > nodeDirPrefixLen {
		b = b[:nodeDirPrefixLen]
	}
	prefix := strings.Trim(string(b), "-")
	if prefix == "" {
		prefix = "node"
	}
	sum := sha256.Sum256([]byte(nodeID))
	return prefix + "-" + hex.EncodeToString(sum[:4])
}

// FormatCRC32 renders a CRC-32 as in the manifest, e.g. "0x1f4a03bb".
func FormatCRC32(v uint32) string {
	return fmt.Sprintf("0x%08x", v)
}

// Write atomically writes m as indented JSON to path with mode 0600: it writes a temp file
// in the same directory, fsyncs it, renames it over path and fsyncs the directory.
// Nil top-level slices are written as empty arrays.
func Write(path string, m *Manifest) error {
	return resume.WriteFile(path, withoutNilLists(m))
}

// WriteWithin is Write that takes every byte from disk before it writes it and does not hold the
// encoded manifest in memory. The files are the same. When ctx ends before the manifest is written
// there is none.
func WriteWithin(ctx context.Context, path string, m *Manifest, disk *allowance.Allowance) error {
	return resume.WriteFileWithin(ctx, path, withoutNilLists(m), disk)
}

// withoutNilLists is a copy of m whose lists are written as [] instead of null.
func withoutNilLists(m *Manifest) *Manifest {
	out := *m
	if out.Groups == nil {
		out.Groups = []Group{}
	}
	if out.Units == nil {
		out.Units = []Unit{}
	}
	if out.SchemaFiles == nil {
		out.SchemaFiles = []File{}
	}
	if out.Warnings == nil {
		out.Warnings = []string{}
	}
	if out.Source.Nodes == nil {
		out.Source.Nodes = []Node{}
	}
	return &out
}

// Read loads a manifest written by Write.
func Read(path string) (*Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read manifest: %w", err)
	}
	m := &Manifest{}
	if err = json.Unmarshal(data, m); err != nil {
		return nil, fmt.Errorf("parse manifest %s: %w", path, err)
	}
	return m, nil
}
