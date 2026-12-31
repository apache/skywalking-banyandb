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
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

func comparisonFixture(t *testing.T) Schemas {
	t.Helper()
	schemas := NewSchemas()
	group := &commonv1.Group{Metadata: &commonv1.Metadata{Name: "sw"}, Catalog: commonv1.Catalog_CATALOG_STREAM, ResourceOpts: &commonv1.ResourceOpts{
		ShardNum:        1,
		SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
		Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7},
	}}
	require.NoError(t, schemas.Add("group", group))
	require.NoError(t, schemas.Add("stream", coreStream()))
	return schemas
}

func comparisonOptions() Options {
	return Options{TargetVersion: TargetVersion, Mode: ModeSnapshot, EvaluatedAt: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)}
}

func TestCompareMetadataAndStableOutput(t *testing.T) {
	before := comparisonFixture(t)
	after := comparisonFixture(t)
	after.Streams[ResourceKey{Group: "sw", Name: "requests"}].Metadata.ModRevision = 99
	after.Streams[ResourceKey{Group: "sw", Name: "requests"}].UpdatedAt = timestamppb.Now()
	report, err := Compare(&before, &after, comparisonOptions())
	require.NoError(t, err)
	require.Equal(t, 0, report.ExitCode())
	require.Empty(t, report.Resources)
	first, err := json.Marshal(report)
	require.NoError(t, err)
	again, err := Compare(&before, &after, comparisonOptions())
	require.NoError(t, err)
	second, err := json.Marshal(again)
	require.NoError(t, err)
	require.Equal(t, string(first), string(second))
	require.Equal(t, int64(99), after.Streams[ResourceKey{Group: "sw", Name: "requests"}].Metadata.ModRevision)
}

func TestCompareOverlayRetainsServerOnly(t *testing.T) {
	before := comparisonFixture(t)
	desired := NewSchemas()
	require.NoError(t, desired.Add("group", proto.Clone(before.Groups["sw"])))
	opts := comparisonOptions()
	opts.Mode = ModeServer
	opts.CollectionConsistency = "double-read"
	report, err := Compare(&before, &desired, opts)
	require.NoError(t, err)
	require.Equal(t, 0, report.ExitCode())
	require.Equal(t, 1, report.Summary["only-in-server"])
	require.Equal(t, "only-in-server", report.Resources[0].Status)
	require.Equal(t, "stream", report.Resources[0].Kind)
}

func TestCompareOfflineRemovalAndWholeResourceReplacement(t *testing.T) {
	before := comparisonFixture(t)
	after := NewSchemas()
	require.NoError(t, after.Add("group", proto.Clone(before.Groups["sw"])))
	report, err := Compare(&before, &after, comparisonOptions())
	require.NoError(t, err)
	require.Equal(t, 10, report.ExitCode())
	require.Equal(t, 1, report.Summary["removed"])
	desired := NewSchemas()
	stream := proto.Clone(coreStream()).(*databasev1.Stream)
	stream.TagFamilies[0].Tags = stream.TagFamilies[0].Tags[:1]
	require.NoError(t, desired.Add("stream", stream))
	opts := comparisonOptions()
	opts.Mode = ModeServer
	opts.CollectionConsistency = "double-read"
	report, err = Compare(&before, &desired, opts)
	require.NoError(t, err)
	require.Equal(t, 10, report.ExitCode())
	require.Len(t, before.Streams[ResourceKey{Group: "sw", Name: "requests"}].TagFamilies[0].Tags, 2)
}

func TestCompareNewResourcesAndIncompleteContext(t *testing.T) {
	empty := NewSchemas()
	desired := comparisonFixture(t)
	report, err := Compare(&empty, &desired, comparisonOptions())
	require.NoError(t, err)
	require.Equal(t, 9, report.ExitCode())
	require.Equal(t, 2, report.Summary["created"])
	delete(desired.Groups, "sw")
	report, err = Compare(&empty, &desired, comparisonOptions())
	require.Error(t, err)
	require.Equal(t, ResultError, report.Result)
	require.Empty(t, report.Resources)
}

func TestCompareRejectsUnsupportedEvidence(t *testing.T) {
	fixtures := comparisonFixture(t)
	for _, change := range []func(*Options){
		func(o *Options) { o.TargetVersion = "0.13.0" },
		func(o *Options) { o.EvaluatedAt = time.Time{} },
		func(o *Options) { o.Mode = "unknown" },
		func(o *Options) { o.Mode = ModeServer; o.CollectionConsistency = "" },
	} {
		opts := comparisonOptions()
		change(&opts)
		report, err := Compare(&fixtures, &fixtures, opts)
		require.Error(t, err)
		require.Equal(t, ResultError, report.Result)
		require.Equal(t, 3, report.ExitCode())
	}
	invalid := comparisonFixture(t)
	invalid.Streams[ResourceKey{Group: "sw", Name: "requests"}].TagFamilies[0].Tags[0].Type = databasev1.TagType(87654)
	report, err := Compare(&fixtures, &invalid, comparisonOptions())
	require.Error(t, err)
	require.Equal(t, "unknown-schema", report.Errors[0].Code)
}

func TestFingerprintRetainsOrderAndSourceRevisions(t *testing.T) {
	baseline := comparisonFixture(t)
	changed := comparisonFixture(t)
	opts := comparisonOptions()
	a, err := Fingerprint(&baseline, opts, true)
	require.NoError(t, err)
	changed.Streams[ResourceKey{Group: "sw", Name: "requests"}].Metadata.ModRevision = 123
	b, err := Fingerprint(&changed, opts, true)
	require.NoError(t, err)
	require.NotEqual(t, a, b)
	a, err = Fingerprint(&baseline, opts, false)
	require.NoError(t, err)
	b, err = Fingerprint(&changed, opts, false)
	require.NoError(t, err)
	require.Equal(t, a, b)
	tags := changed.Streams[ResourceKey{Group: "sw", Name: "requests"}].TagFamilies[0].Tags
	tags[0], tags[1] = tags[1], tags[0]
	b, err = Fingerprint(&changed, opts, false)
	require.NoError(t, err)
	require.NotEqual(t, a, b)
}
