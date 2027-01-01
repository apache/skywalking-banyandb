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
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

func timelineFixture(now time.Time) (map[ResourceID]proto.Message, ResourceID, ResourceID, ResourceID) {
	subject := ResourceID{Kind: "stream", Group: "g", Name: "s"}
	rule := ResourceID{Kind: "indexRule", Group: "g", Name: "host-index"}
	binding := ResourceID{Kind: "indexRuleBinding", Group: "g", Name: "host-binding"}
	resources := map[ResourceID]proto.Message{
		subject: &databasev1.Stream{Metadata: &commonv1.Metadata{Group: "g", Name: "s"}, TagFamilies: []*databasev1.TagFamilySpec{
			{Name: "default", Tags: []*databasev1.TagSpec{{Name: "host", Type: databasev1.TagType_TAG_TYPE_STRING}}},
		}},
		rule: &databasev1.IndexRule{Metadata: &commonv1.Metadata{Group: "g", Name: rule.Name, Id: 1}, Tags: []string{"host"}, Type: databasev1.IndexRule_TYPE_INVERTED},
		binding: &databasev1.IndexRuleBinding{
			Metadata: &commonv1.Metadata{Group: "g", Name: binding.Name}, Rules: []string{rule.Name},
			Subject: &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_STREAM, Name: subject.Name},
			BeginAt: timestamppb.New(now.Add(-time.Hour)), ExpireAt: timestamppb.New(now.Add(2 * time.Hour)),
		},
	}
	return resources, subject, rule, binding
}

func cloneTimelineResources(resources map[ResourceID]proto.Message) map[ResourceID]proto.Message {
	result := make(map[ResourceID]proto.Message)
	for id, message := range resources {
		result[id] = proto.Clone(message)
	}
	return result
}

func timelineReport(before, after map[ResourceID]proto.Message, now time.Time) map[ResourceID]*ResourceReport {
	entries := make(map[ResourceID]*ResourceReport)
	for id := range unionResources(before, after) {
		status := "unchanged"
		if before[id] == nil {
			status = "created"
		} else if after[id] == nil {
			status = "removed"
		}
		entries[id] = &ResourceReport{ResourceID: id, Status: status, Changes: []Change{}}
	}
	compareIndexTimelines(before, after, entries, now)
	return entries
}

func TestIndexTimelineNewBinding(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	after, subject, _, binding := timelineFixture(now)
	before := cloneTimelineResources(after)
	delete(before, binding)
	t.Run("current inverted index breaks historical filters", func(t *testing.T) {
		report := timelineReport(before, after, now)
		require.NotEmpty(t, report[subject].Changes)
		finding := report[subject].Changes[0]
		require.Equal(t, "existing-tag-gains-inverted-index", finding.Rule)
		require.Equal(t, "known", finding.Certainty)
		require.Equal(t, []string{"T"}, finding.Basis)
		require.Equal(t, binding, finding.CausedBy.ResourceID)
		require.True(t, report[subject].Affected)
		require.NotEmpty(t, report[binding].Changes)
	})
	t.Run("future activation is blocking before it starts", func(t *testing.T) {
		future := cloneTimelineResources(after)
		future[binding].(*databasev1.IndexRuleBinding).BeginAt = timestamppb.New(now.Add(time.Hour))
		report := timelineReport(before, future, now)
		require.NotEmpty(t, report[subject].Changes)
		finding := report[subject].Changes[0]
		require.Equal(t, ResultBreaking, finding.Result)
		require.Equal(t, "scheduled-index-safety-unknown", finding.Rule)
		require.Equal(t, now.Add(time.Hour).Format(time.RFC3339Nano), finding.EffectiveAt)
		require.Equal(t, "at", finding.Phase)
	})
}

func TestIndexTimelineNoIntroducedEffect(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	before, subject, rule, binding := timelineFixture(now)
	t.Run("unchanged future expiry is not a new difference", func(t *testing.T) {
		report := timelineReport(before, cloneTimelineResources(before), now)
		require.Empty(t, report[subject].Changes)
	})
	t.Run("overlapping binding for identical rule does not duplicate its effect", func(t *testing.T) {
		after := cloneTimelineResources(before)
		duplicate := proto.Clone(after[binding]).(*databasev1.IndexRuleBinding)
		duplicate.Metadata.Name = "duplicate"
		duplicate.BeginAt = timestamppb.New(now.Add(time.Minute))
		duplicate.ExpireAt = timestamppb.New(now.Add(time.Hour))
		after[ResourceID{Kind: "indexRuleBinding", Group: "g", Name: "duplicate"}] = duplicate
		report := timelineReport(before, after, now)
		require.Empty(t, report[subject].Changes)
	})
	t.Run("server-managed metadata does not change an effective rule", func(t *testing.T) {
		after := cloneTimelineResources(before)
		after[rule].(*databasev1.IndexRule).UpdatedAt = timestamppb.New(now)
		after[rule].(*databasev1.IndexRule).Metadata.ModRevision = 5
		report := timelineReport(before, after, now)
		require.Empty(t, report[subject].Changes)
	})
	t.Run("changed expired binding has no current or future effect", func(t *testing.T) {
		expired := cloneTimelineResources(before)
		expired[binding].(*databasev1.IndexRuleBinding).ExpireAt = timestamppb.New(now.Add(-time.Minute))
		after := cloneTimelineResources(expired)
		after[binding].(*databasev1.IndexRuleBinding).BeginAt = timestamppb.New(now.Add(-2 * time.Hour))
		report := timelineReport(expired, after, now)
		require.Empty(t, report[subject].Changes)
	})
}

func TestIndexTimelineInterveningWrites(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	after, subject, rule, binding := timelineFixture(now)
	t.Run("new subject can write indexed data before expiry", func(t *testing.T) {
		report := timelineReport(map[ResourceID]proto.Message{}, after, now)
		require.NotEmpty(t, report[subject].Changes)
		finding := report[subject].Changes[0]
		require.Equal(t, now.Add(2*time.Hour).Format(time.RFC3339Nano), finding.EffectiveAt)
		require.Equal(t, "after", finding.Phase)
		require.Equal(t, ResultBreaking, finding.Result)
	})
	t.Run("new tag is not permanently exempt from expiry", func(t *testing.T) {
		before := cloneTimelineResources(after)
		before[subject].(*databasev1.Stream).TagFamilies[0].Tags = nil
		delete(before, rule)
		delete(before, binding)
		report := timelineReport(before, after, now)
		require.NotEmpty(t, report[subject].Changes)
		require.Equal(t, "after", report[subject].Changes[0].Phase)
	})
	t.Run("same final states do not erase a changed intermediate timeline", func(t *testing.T) {
		before := cloneTimelineResources(after)
		before[binding].(*databasev1.IndexRuleBinding).BeginAt = timestamppb.New(now.Add(30 * time.Minute))
		proposed := cloneTimelineResources(before)
		proposed[binding].(*databasev1.IndexRuleBinding).BeginAt = timestamppb.New(now.Add(time.Hour))
		report := timelineReport(before, proposed, now)
		require.NotEmpty(t, report[subject].Changes)
		found := false
		for _, finding := range report[subject].Changes {
			if finding.EffectiveAt == now.Add(time.Hour).Format(time.RFC3339Nano) && finding.Phase == "at" {
				found = true
			}
		}
		require.True(t, found, "the later activation affects intervening writes despite an identical final rule set")
	})
}

func TestIndexTimelineSharedRuleAffectsRetainedSubject(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	before, subject, rule, binding := timelineFixture(now)
	after := cloneTimelineResources(before)
	after[rule].(*databasev1.IndexRule).Analyzer = "keyword"
	entries := make(map[ResourceID]*ResourceReport)
	for id := range before {
		entries[id] = &ResourceReport{ResourceID: id, Status: "only-in-server", Changes: []Change{}}
	}
	entries[rule].Status = "changed"
	entries[rule].Changes = []Change{{Path: "analyzer", Op: "update"}}
	compareIndexTimelines(before, after, entries, now)
	require.Equal(t, "only-in-server", entries[subject].Status)
	require.True(t, entries[subject].Affected)
	require.NotEmpty(t, entries[subject].Changes)
	require.Equal(t, rule, entries[subject].Changes[0].CausedBy.ResourceID)
	require.Equal(t, "analyzer", entries[subject].Changes[0].CausedBy.Path)
	require.Empty(t, entries[binding].Changes, "an unchanged binding is context, not the cause")
}

func TestIndexTimelineInclusiveBoundaries(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	resources, subject, _, binding := timelineFixture(now)
	spec := resources[binding].(*databasev1.IndexRuleBinding)
	spec.BeginAt = timestamppb.New(now)
	spec.ExpireAt = timestamppb.New(now.Add(time.Hour))
	timeline := newIndexTimeline(resources)
	require.Empty(t, timeline.effective(subject, now.Add(-time.Nanosecond)))
	require.NotEmpty(t, timeline.effective(subject, now))
	require.NotEmpty(t, timeline.effective(subject, now.Add(time.Hour)))
	require.Empty(t, timeline.effective(subject, now.Add(time.Hour+time.Nanosecond)))
	points := timelinePoints(timeline, timeline, subject, now)
	require.Len(t, points, 4, "each simultaneous boundary is evaluated only once at and after")
}
