// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/importer"
)

func TestFixtureStartsUseEarliestRowsAndRecordedSegmentTimeZone(t *testing.T) {
	oldest := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	m := &manifest.Manifest{Source: manifest.Source{Nodes: []manifest.Node{{ID: "hot", Timezone: "America/Los_Angeles"}}}, Units: []manifest.Unit{
		{Group: "sw_metricsMinute", MinTimestamp: oldest.Add(time.Hour).UnixNano()},
		{Group: "sw_metricsMinute", MinTimestamp: oldest.UnixNano()},
		{Group: "sw_metadata", Segment: "20261118", Sources: []manifest.UnitSource{{Node: "hot"}}},
		{Group: "other", MinTimestamp: oldest.Add(-time.Hour).UnixNano()},
	}}
	starts, err := fixtureStarts(m)
	require.NoError(t, err)
	assert.Equal(t, map[string]time.Time{
		"sw_metricsMinute": oldest,
		"sw_metadata":      oldest.Add(8 * time.Hour),
	}, starts)
}

func TestFixtureStartsRejectUnknownHistoricalBoundary(t *testing.T) {
	_, err := fixtureStarts(&manifest.Manifest{Units: []manifest.Unit{{Group: "sw_metadata", Segment: "20261118"}}})
	require.ErrorContains(t, err, "no source node")
}

func TestFixturePreparationBeforeDataSelectsAllowedSchemaGroups(t *testing.T) {
	art := &importer.Artifact{Manifest: &manifest.Manifest{SchemaOnly: true}, Schemas: importer.NewSchemas()}
	allowed := []string{"sw_records", "sw_trace", "sw_metadata", "sw_metricsMinute", "sw_metricsHour", "sw_metricsDay"}
	for _, group := range append(allowed, "sw_property", "sw_recordsAIAgent", "other") {
		art.Groups[group] = &commonv1.Group{Metadata: &commonv1.Metadata{Name: group}}
	}
	explicitStart := "2026-11-18T08:00:00.123456789+08:00"
	starts, err := fixturePreparationStarts(art, &explicitStart)
	require.NoError(t, err)
	require.Len(t, starts, len(allowed))
	for _, group := range allowed {
		assert.Equal(t, time.Date(2026, 11, 18, 0, 0, 0, 123456789, time.UTC), starts[group])
	}
}

func TestFixturePreparationRejectsInvalidExplicitTime(t *testing.T) {
	art := &importer.Artifact{Manifest: &manifest.Manifest{SchemaOnly: true}}
	for _, value := range []string{"", "yesterday", "2026-11-18", "2026-02-29T00:00:00Z", "0000-01-01T00:00:00Z"} {
		t.Run(value, func(t *testing.T) {
			starts, err := fixturePreparationStarts(art, &value)
			require.ErrorContains(t, err, "invalid fixture created_at")
			require.Nil(t, starts)
		})
	}
}

func TestFixturePreparationRejectsExplicitTimeOnDataArtifact(t *testing.T) {
	explicitStart := "2026-11-18T00:00:00Z"
	art := &importer.Artifact{Manifest: &manifest.Manifest{Units: []manifest.Unit{{Group: "sw_trace", MinTimestamp: 1794960000000000000}}}}
	starts, err := fixturePreparationStarts(art, &explicitStart)
	require.ErrorContains(t, err, "requires a schema-only artifact")
	require.Nil(t, starts)

	starts, err = fixturePreparationStarts(art, nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]time.Time{"sw_trace": time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)}, starts)
}
