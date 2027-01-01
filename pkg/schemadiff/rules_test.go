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

package schemadiff

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

func coreStream() *databasev1.Stream {
	return &databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: "requests", Group: "sw"},
		Entity:   &databasev1.Entity{TagNames: []string{"service"}},
		TagFamilies: []*databasev1.TagFamilySpec{{Name: "default", Tags: []*databasev1.TagSpec{
			{Name: "service", Type: databasev1.TagType_TAG_TYPE_STRING}, {Name: "host", Type: databasev1.TagType_TAG_TYPE_STRING},
		}}},
	}
}

func TestLocalChangesPositionalOrderAndNames(t *testing.T) {
	before := coreStream()
	after := proto.Clone(before).(*databasev1.Stream)
	after.TagFamilies[0].Tags[0], after.TagFamilies[0].Tags[1] = after.TagFamilies[0].Tags[1], after.TagFamilies[0].Tags[0]
	got := localChanges("stream", before, after)
	require.Len(t, got, 1)
	require.Equal(t, "positional-layout-changed", got[0].Rule)
	require.Equal(t, "tagFamilies[default].tags", got[0].Path)
	require.Equal(t, []string{"old-writes"}, got[0].Effects)
	require.Equal(t, "service", before.TagFamilies[0].Tags[0].Name)
}

func TestLocalChangesInsertionAndAppend(t *testing.T) {
	for _, insert := range []bool{false, true} {
		before := coreStream()
		after := proto.Clone(before).(*databasev1.Stream)
		tag := &databasev1.TagSpec{Name: "region", Type: databasev1.TagType_TAG_TYPE_STRING}
		if insert {
			after.TagFamilies[0].Tags = append([]*databasev1.TagSpec{tag}, after.TagFamilies[0].Tags...)
		} else {
			after.TagFamilies[0].Tags = append(after.TagFamilies[0].Tags, tag)
		}
		changes := localChanges("stream", before, after)
		require.NotEmpty(t, changes)
		reorder := false
		for _, c := range changes {
			reorder = reorder || c.Rule == "positional-layout-changed"
			if insert {
				require.Equal(t, ResultBreaking, c.Result)
			} else {
				require.Equal(t, ResultCompatible, c.Result)
			}
		}
		require.Equal(t, insert, reorder)
	}
}

func TestLocalChangesRemoveEntityRejected(t *testing.T) {
	before := coreStream()
	after := proto.Clone(before).(*databasev1.Stream)
	after.TagFamilies[0].Tags = after.TagFamilies[0].Tags[1:]
	changes := localChanges("stream", before, after)
	rejected := false
	for _, c := range changes {
		rejected = rejected || c.Rule == "registry-rejected"
	}
	require.True(t, rejected)
}

func TestLocalChangesPropertyOrderIgnored(t *testing.T) {
	before := &databasev1.Property{Metadata: &commonv1.Metadata{Name: "p", Group: "g"}, Tags: coreStream().TagFamilies[0].Tags}
	after := proto.Clone(before).(*databasev1.Property)
	after.Tags[0], after.Tags[1] = after.Tags[1], after.Tags[0]
	require.Empty(t, localChanges("property", before, after))
}

func TestLocalChangesMetadataAndIndexID(t *testing.T) {
	before := coreStream()
	after := proto.Clone(before).(*databasev1.Stream)
	after.Metadata.ModRevision = 123
	after.CreatedAt = timestamppb.Now()
	require.Empty(t, localChanges("stream", before, after))
	oldRule := &databasev1.IndexRule{Metadata: &commonv1.Metadata{Name: "r", Group: "g", Id: 42}, Tags: []string{"host"}, Type: databasev1.IndexRule_TYPE_INVERTED}
	newRule := proto.Clone(oldRule).(*databasev1.IndexRule)
	newRule.Metadata.Id = 0
	require.Empty(t, localChanges("indexRule", oldRule, newRule))
	newRule.Metadata.Id = 43
	changes := localChanges("indexRule", oldRule, newRule)
	require.Len(t, changes, 1)
	require.Equal(t, "metadata.id", changes[0].Path)
	require.Equal(t, uint32(42), oldRule.Metadata.Id)
}

func TestValidateKnownRejectsNestedUnknownEnumAndWireFields(t *testing.T) {
	m := coreStream()
	m.TagFamilies[0].Tags[0].Type = databasev1.TagType(98765)
	require.ErrorContains(t, ValidateKnown(m), "unknown enum")
	m = coreStream()
	m.TagFamilies[0].Tags[0].ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	require.ErrorContains(t, ValidateKnown(m), "unknown fields")
	m = coreStream()
	m.TagFamilies[0].Tags = append(m.TagFamilies[0].Tags, m.TagFamilies[0].Tags[0])
	require.ErrorContains(t, ValidateKnown(m), "duplicate name")
	var missing *databasev1.Stream
	require.ErrorContains(t, ValidateKnown(missing), "nil schema")
}

func TestValidateSpecDoesNotAssignIndexID(t *testing.T) {
	rule := &databasev1.IndexRule{Metadata: &commonv1.Metadata{Name: "r", Group: "g"}, Tags: []string{"host"}, Type: databasev1.IndexRule_TYPE_INVERTED}
	require.NoError(t, ValidateSpec(rule))
	require.Zero(t, rule.Metadata.Id)
}

func TestSharedSchemasKinds(t *testing.T) {
	schemas := NewSchemas()
	for _, kind := range []string{"group", "stream", "measure", "trace", "property", "indexRule", "indexRuleBinding", "topn"} {
		m, err := NewResource(kind)
		require.NoError(t, err)
		md := m.ProtoReflect().Descriptor().Fields().ByName("metadata")
		m.ProtoReflect().Set(md, protoreflect.ValueOfMessage((&commonv1.Metadata{Name: "r", Group: "g"}).ProtoReflect()))
		require.NoError(t, schemas.Add(kind, m))
	}
	require.Len(t, schemas.All(), 8)
	_, err := NewResource("nonesuch")
	require.Error(t, err)
}

func TestIndexDescriptorCoverage(t *testing.T) {
	for kind, message := range map[string]proto.Message{"indexRule": &databasev1.IndexRule{}, "indexRuleBinding": &databasev1.IndexRuleBinding{}} {
		fields := message.ProtoReflect().Descriptor().Fields()
		for i := 0; i < fields.Len(); i++ {
			field := fields.Get(i)
			if field.Name() == "created_at" || field.Name() == "updated_at" {
				continue
			}
			require.True(t, indexDefinitionPath(kind, field.JSONName()), "%s.%s needs an explicit dependency rule", kind, field.Name())
		}
	}
	change := classifyLocal("indexRuleBinding", "futureUnknownField", "add", nil, true)
	require.Equal(t, ResultBreaking, change.Result)
	require.Equal(t, "unknown", change.Certainty)
}
