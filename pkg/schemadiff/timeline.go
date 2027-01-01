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
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

type (
	indexRules       map[ResourceID]*databasev1.IndexRule
	effectiveIndexes map[string]indexRules
)

type indexTimeline struct {
	rules    indexRules
	bindings map[ResourceID]map[ResourceID]*databasev1.IndexRuleBinding
}

type timelinePoint struct {
	at    time.Time
	phase string
}

func bindingSubject(group string, binding *databasev1.IndexRuleBinding) ResourceID {
	kind := ""
	switch binding.GetSubject().GetCatalog() {
	case commonv1.Catalog_CATALOG_STREAM:
		kind = "stream"
	case commonv1.Catalog_CATALOG_MEASURE:
		kind = "measure"
	case commonv1.Catalog_CATALOG_TRACE:
		kind = "trace"
	default:
	}
	return ResourceID{Kind: kind, Group: group, Name: binding.GetSubject().GetName()}
}

func tagPaths(message proto.Message) map[string]string {
	result := make(map[string]string)
	var families []*databasev1.TagFamilySpec
	switch typed := message.(type) {
	case *databasev1.Stream:
		families = typed.GetTagFamilies()
	case *databasev1.Measure:
		families = typed.GetTagFamilies()
	case *databasev1.Trace:
		for _, tag := range typed.GetTags() {
			result[tag.GetName()] = "tags[" + tag.GetName() + "]"
		}
	case *databasev1.Property:
		for _, tag := range typed.GetTags() {
			result[tag.GetName()] = "tags[" + tag.GetName() + "]"
		}
	default:
	}
	for _, family := range families {
		for _, tag := range family.GetTags() {
			result[tag.GetName()] = "tagFamilies[" + family.GetName() + "].tags[" + tag.GetName() + "]"
		}
	}
	return result
}

func newIndexTimeline(resources map[ResourceID]proto.Message) indexTimeline {
	result := indexTimeline{rules: make(indexRules), bindings: make(map[ResourceID]map[ResourceID]*databasev1.IndexRuleBinding)}
	for id, message := range resources {
		switch typed := message.(type) {
		case *databasev1.IndexRule:
			result.rules[id] = normalize(typed, false).(*databasev1.IndexRule)
		case *databasev1.IndexRuleBinding:
			subject := bindingSubject(id.Group, typed)
			if result.bindings[subject] == nil {
				result.bindings[subject] = make(map[ResourceID]*databasev1.IndexRuleBinding)
			}
			result.bindings[subject][id] = typed
		default:
		}
	}
	return result
}

func (timeline indexTimeline) effective(subject ResourceID, at time.Time) effectiveIndexes {
	result := make(effectiveIndexes)
	for _, binding := range timeline.bindings[subject] {
		if binding.GetBeginAt().AsTime().After(at) || binding.GetExpireAt().AsTime().Before(at) {
			continue
		}
		for _, name := range binding.GetRules() {
			id := ResourceID{Kind: "indexRule", Group: subject.Group, Name: name}
			rule := timeline.rules[id]
			if rule == nil {
				continue
			} // Dependency validation reports missing definitions separately.
			for _, tag := range rule.GetTags() {
				if result[tag] == nil {
					result[tag] = make(indexRules)
				}
				result[tag][id] = rule
			}
		}
	}
	return result
}

func timelinePoints(before, after indexTimeline, subject ResourceID, now time.Time) []timelinePoint {
	boundaries := make(map[time.Time]struct{})
	for _, state := range []indexTimeline{before, after} {
		for _, binding := range state.bindings[subject] {
			for _, boundary := range []time.Time{binding.GetBeginAt().AsTime(), binding.GetExpireAt().AsTime()} {
				boundary = boundary.UTC()
				if !boundary.Before(now) {
					boundaries[boundary] = struct{}{}
				}
			}
		}
	}
	result := []timelinePoint{{at: now, phase: "at"}}
	for boundary := range boundaries {
		if boundary.After(now) {
			result = append(result, timelinePoint{at: boundary, phase: "at"})
		}
		result = append(result, timelinePoint{at: boundary, phase: "after"})
	}
	slices.SortFunc(result, func(a, b timelinePoint) int {
		if ordering := a.at.Compare(b.at); ordering != 0 {
			return ordering
		}
		if a.phase == b.phase {
			return 0
		}
		if a.phase == "at" {
			return -1
		}
		return 1
	})
	return result
}

func equalIndexRules(left, right indexRules) bool {
	if len(left) != len(right) {
		return false
	}
	for id, rule := range left {
		other, exists := right[id]
		if !exists || !proto.Equal(rule, other) {
			return false
		}
	}
	return true
}

func changedIndexResources(before, after map[ResourceID]proto.Message) map[ResourceID]proto.Message {
	changes := make(map[ResourceID]proto.Message)
	for id, message := range unionResources(before, after) {
		old, next := before[id], after[id]
		if old == nil || next == nil || !proto.Equal(normalize(old, false), normalize(next, false)) {
			changes[id] = message
		}
	}
	return changes
}

func compareIndexTimelines(before, after map[ResourceID]proto.Message, entries map[ResourceID]*ResourceReport, now time.Time) {
	oldTimeline, nextTimeline := newIndexTimeline(before), newIndexTimeline(after)
	changes := changedIndexResources(before, after)
	if len(changes) == 0 {
		return
	}
	for _, subject := range sortedIDs(after) {
		if subject.Kind != "stream" && subject.Kind != "measure" && subject.Kind != "trace" {
			continue
		}
		if !subjectTimelineChanged(subject, changes, oldTimeline, nextTimeline) {
			continue
		}
		compareSubjectTimeline(before, after, entries, changes, oldTimeline, nextTimeline, subject, now.UTC())
	}
}

func compareSubjectTimeline(before, after map[ResourceID]proto.Message, entries map[ResourceID]*ResourceReport,
	changes map[ResourceID]proto.Message, oldTimeline, nextTimeline indexTimeline, subject ResourceID, now time.Time,
) {
	previousOld, previousNew := make(effectiveIndexes), make(effectiveIndexes)
	historyChanged := make(map[string]bool)
	oldPaths, nextPaths := tagPaths(before[subject]), tagPaths(after[subject])
	for index, point := range timelinePoints(oldTimeline, nextTimeline, subject, now) {
		instant := point.at
		if point.phase == "after" {
			instant = instant.Add(time.Nanosecond)
		}
		old, next := oldTimeline.effective(subject, instant), nextTimeline.effective(subject, instant)
		for _, tag := range timelineTags(previousOld, previousNew, old, next) {
			different := !equalIndexRules(old[tag], next[tag])
			oldTransition := !equalIndexRules(previousOld[tag], old[tag])
			newTransition := !equalIndexRules(previousNew[tag], next[tag])
			introduced := (different && (index == 0 || oldTransition || newTransition)) || (index > 0 && newTransition && historyChanged[tag])
			if introduced && (index != 0 || oldPaths[tag] != "") {
				path := nextPaths[tag]
				if path == "" {
					path = oldPaths[tag]
				}
				finding := indexFinding(subject, path, old[tag], next[tag], point, index == 0)
				for _, cause := range timelineCauses(changes, oldTimeline, nextTimeline, subject, tag) {
					addEffect(entries, subject, cause, finding)
				}
			}
			historyChanged[tag] = historyChanged[tag] || different
		}
		previousOld, previousNew = old, next
	}
}

func timelineTags(states ...effectiveIndexes) []string {
	seen := make(map[string]bool)
	for _, state := range states {
		for tag := range state {
			seen[tag] = true
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func indexFinding(subject ResourceID, path string, old, next indexRules, point timelinePoint, current bool) Change {
	result := Change{
		Path: path, Op: "effect", Result: ResultBreaking, Certainty: "unknown", Rule: "index-safety-unknown",
		Reason:  "Historical coverage and query compatibility are not established for this effective index change.",
		Effects: []string{}, Basis: []string{"C"},
	}
	if !current {
		result.Rule = "scheduled-index-safety-unknown"
		result.Reason = "A changed index schedule can alter reads of retained data, including writes before this transition; safety is not established."
		result.EffectiveAt = point.at.Format(time.RFC3339Nano)
		result.Phase = point.phase
		return result
	}
	if subject.Kind == "stream" && len(old) == 0 && len(next) > 0 {
		for _, rule := range next {
			if rule.GetType() == databasev1.IndexRule_TYPE_INVERTED {
				result.Rule = "existing-tag-gains-inverted-index"
				result.Certainty = "known"
				result.Effects = []string{"old-queries"}
				result.Basis = []string{"T"}
				result.Reason = "The new inverted index omits historical rows from indexed filters although unfiltered reads retain them."
				break
			}
		}
	}
	return result
}

func timelineCauses(changes map[ResourceID]proto.Message, before, after indexTimeline, subject ResourceID, tag string) []ResourceID {
	causes := make(map[ResourceID]proto.Message)
	for _, state := range []indexTimeline{before, after} {
		for bindingID, binding := range state.bindings[subject] {
			for _, name := range binding.GetRules() {
				ruleID := ResourceID{Kind: "indexRule", Group: subject.Group, Name: name}
				rule := state.rules[ruleID]
				if rule == nil || !slices.Contains(rule.GetTags(), tag) {
					continue
				}
				if message, changed := changes[bindingID]; changed {
					causes[bindingID] = message
				}
				if message, changed := changes[ruleID]; changed {
					causes[ruleID] = message
				}
				if message, changed := changes[subject]; changed {
					causes[subject] = message
				}
			}
		}
	}
	return sortedIDs(causes)
}

func addEffect(entries map[ResourceID]*ResourceReport, subject, cause ResourceID, change Change) {
	target, origin := entries[subject], entries[cause]
	if target == nil || origin == nil {
		return
	}
	sourcePath := "$"
	for _, direct := range origin.Changes {
		if direct.Op != "effect" {
			sourcePath = direct.Path
			break
		}
	}
	change.CausedBy = &Cause{ResourceID: cause, Path: sourcePath}
	appendUniqueEffect(target, change)
	if subject != cause {
		target.Affected = true
		caused := change
		caused.Path = subject.String() + "/" + change.Path
		caused.Reason = fmt.Sprintf("%s: %s", subject.String(), change.Reason)
		appendUniqueEffect(origin, caused)
	}
}

func appendUniqueEffect(entry *ResourceReport, change Change) {
	for _, existing := range entry.Changes {
		if existing.Op == change.Op && existing.Path == change.Path && existing.Rule == change.Rule &&
			existing.EffectiveAt == change.EffectiveAt && existing.Phase == change.Phase && causeKey(existing.CausedBy) == causeKey(change.CausedBy) {
			return
		}
	}
	entry.Changes = append(entry.Changes, change)
}

func subjectTimelineChanged(subject ResourceID, changes map[ResourceID]proto.Message, before, after indexTimeline) bool {
	if _, changed := changes[subject]; changed {
		return true
	}
	for _, state := range []indexTimeline{before, after} {
		for id, binding := range state.bindings[subject] {
			if _, changed := changes[id]; changed {
				return true
			}
			for _, name := range binding.GetRules() {
				if _, changed := changes[ResourceID{Kind: "indexRule", Group: subject.Group, Name: name}]; changed {
					return true
				}
			}
		}
	}
	return false
}
