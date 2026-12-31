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

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

func dependencyFixture() map[ResourceID]proto.Message {
	return map[ResourceID]proto.Message{
		{Kind: "group", Group: "sw", Name: "sw"}:           &commonv1.Group{Metadata: &commonv1.Metadata{Name: "sw"}, Catalog: commonv1.Catalog_CATALOG_STREAM},
		{Kind: "stream", Group: "sw", Name: "requests"}:    coreStream(),
		{Kind: "indexRule", Group: "sw", Name: "host_idx"}: &databasev1.IndexRule{Metadata: &commonv1.Metadata{Group: "sw", Name: "host_idx"}, Tags: []string{"host"}},
		{Kind: "indexRuleBinding", Group: "sw", Name: "bind"}: &databasev1.IndexRuleBinding{
			Metadata: &commonv1.Metadata{Group: "sw", Name: "bind"},
			Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_STREAM, Name: "requests"}, Rules: []string{"host_idx"},
		},
	}
}

func dependencyEntries(resources map[ResourceID]proto.Message) map[ResourceID]*ResourceReport {
	out := map[ResourceID]*ResourceReport{}
	for id := range resources {
		out[id] = &ResourceReport{ResourceID: id, Status: "unchanged", Result: ResultCompatible}
	}
	return out
}

func TestDependenciesMissingContextVersusRepresentedRemoval(t *testing.T) {
	before := dependencyFixture()
	require.NoError(t, validateDependencies(before))
	after := dependencyFixture()
	subject := ResourceID{Kind: "stream", Group: "sw", Name: "requests"}
	delete(after, subject)
	require.ErrorContains(t, validateDependencies(after), "binding subject is missing")
	entries := dependencyEntries(before)
	require.NoError(t, checkProposedDependencies(before, after, entries))
	binding := entries[ResourceID{Kind: "indexRuleBinding", Group: "sw", Name: "bind"}]
	require.NotEmpty(t, binding.Changes)
	require.Equal(t, "dependency-invalidated", binding.Changes[0].Rule)
	after = dependencyFixture()
	after[ResourceID{Kind: "indexRuleBinding", Group: "sw", Name: "bind"}].(*databasev1.IndexRuleBinding).Rules = []string{"never_existed"}
	require.ErrorContains(t, checkProposedDependencies(before, after, dependencyEntries(before)), "rule is missing")
}

func TestDependenciesRemovedTagAffectsRetainedBinding(t *testing.T) {
	before, after := dependencyFixture(), dependencyFixture()
	stream := after[ResourceID{Kind: "stream", Group: "sw", Name: "requests"}].(*databasev1.Stream)
	stream.TagFamilies[0].Tags = stream.TagFamilies[0].Tags[:1]
	entries := dependencyEntries(before)
	require.NoError(t, checkProposedDependencies(before, after, entries))
	binding := entries[ResourceID{Kind: "indexRuleBinding", Group: "sw", Name: "bind"}]
	require.NotEmpty(t, binding.Changes)
	require.Equal(t, "stream", binding.Changes[0].CausedBy.Kind)
}

func TestDependenciesCatalogAndTopN(t *testing.T) {
	resources := dependencyFixture()
	resources[ResourceID{Kind: "group", Group: "sw", Name: "sw"}].(*commonv1.Group).Catalog = commonv1.Catalog_CATALOG_PROPERTY
	require.ErrorContains(t, validateDependencies(resources), "catalog")
	resources = map[ResourceID]proto.Message{
		{Kind: "group", Group: "metrics", Name: "metrics"}: &commonv1.Group{Metadata: &commonv1.Metadata{Name: "metrics"}, Catalog: commonv1.Catalog_CATALOG_MEASURE},
		{Kind: "measure", Group: "metrics", Name: "latency"}: &databasev1.Measure{
			Metadata:    &commonv1.Metadata{Group: "metrics", Name: "latency"},
			TagFamilies: coreStream().TagFamilies, Entity: coreStream().Entity, Fields: []*databasev1.FieldSpec{{Name: "duration"}},
		},
		{Kind: "topn", Group: "metrics", Name: "slow"}: &databasev1.TopNAggregation{
			Metadata:      &commonv1.Metadata{Group: "metrics", Name: "slow"},
			SourceMeasure: &commonv1.Metadata{Group: "metrics", Name: "latency"}, FieldName: "duration", GroupByTagNames: []string{"host"},
			Criteria: &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{Name: "host"}}},
		},
	}
	require.NoError(t, validateDependencies(resources))
	resources[ResourceID{Kind: "topn", Group: "metrics", Name: "slow"}].(*databasev1.TopNAggregation).Criteria.GetCondition().Name = "missing"
	require.ErrorContains(t, validateDependencies(resources), "missing")
}
