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

package main

import (
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
)

func TestConflictSchemaKeepsSourceLifetimesForImportedRows(t *testing.T) {
	created := timestamppb.New(time.Date(2026, 11, 30, 10, 25, 0, 0, time.UTC))
	updated := timestamppb.New(created.AsTime().Add(time.Minute))
	group := &commonv1.Group{
		Metadata:  &commonv1.Metadata{Name: conflictGroup, Id: 7, CreateRevision: 10, ModRevision: 20},
		Catalog:   commonv1.Catalog_CATALOG_STREAM,
		CreatedAt: timestamppb.New(created.AsTime().Add(-time.Hour)),
		UpdatedAt: updated,
	}
	stream := &databasev1.Stream{
		Metadata: &commonv1.Metadata{Group: conflictGroup, Name: conflictStream, Id: 8, CreateRevision: 11, ModRevision: 21},
		TagFamilies: []*databasev1.TagFamilySpec{{Name: "searchable", Tags: []*databasev1.TagSpec{
			{Name: "uuid", Type: databasev1.TagType_TAG_TYPE_STRING},
		}}},
		CreatedAt: created,
		UpdatedAt: updated,
	}
	dir, out := t.TempDir(), t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "schema"), 0o700))
	m := &manifest.Manifest{Format: manifest.FormatCSV, ArtifactVersion: manifest.ArtifactVersion, SchemaOnly: true}
	for kind, msg := range map[string]proto.Message{"group": group, "stream": stream} {
		raw, err := protojson.Marshal(msg)
		require.NoError(t, err)
		path := "schema/" + kind + ".jsonl"
		require.NoError(t, os.WriteFile(filepath.Join(dir, path), raw, 0o600))
		m.SchemaFiles = append(m.SchemaFiles, manifest.File{Path: path, Bytes: uint64(len(raw)), CRC32: manifest.FormatCRC32(crc32.ChecksumIEEE(raw))})
	}
	require.NoError(t, manifest.Write(filepath.Join(dir, manifest.FileName), m))

	require.Zero(t, runConflictSchema([]string{dir, out}))
	gotGroup, gotStream := &commonv1.Group{}, &databasev1.Stream{}
	for name, msg := range map[string]proto.Message{"group": gotGroup, "stream": gotStream} {
		raw, err := os.ReadFile(filepath.Join(out, name+".json"))
		require.NoError(t, err)
		require.NoError(t, protojson.Unmarshal(raw, msg))
	}
	assert.True(t, proto.Equal(group.GetCreatedAt(), gotGroup.GetCreatedAt()), "the deliberately precreated group covers the source rows")
	assert.True(t, proto.Equal(created, gotStream.GetCreatedAt()), "OVERWRITE preserves this boundary when importing the older events")
	assert.Nil(t, gotGroup.GetUpdatedAt())
	assert.Nil(t, gotStream.GetUpdatedAt())
	assert.Zero(t, gotGroup.GetMetadata().GetId())
	assert.Zero(t, gotGroup.GetMetadata().GetModRevision())
	assert.Zero(t, gotStream.GetMetadata().GetId())
	assert.Zero(t, gotStream.GetMetadata().GetCreateRevision())
	assert.Equal(t, conflictTag, gotStream.GetTagFamilies()[0].GetTags()[1].GetName())
}
