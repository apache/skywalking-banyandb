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
)

// Compare reports direct and induced changes without mutating either input.
func Compare(from, to *Schemas, opts Options) (*Report, error) {
	report := newReport(opts)
	if from == nil || to == nil {
		return failedReport(report, "missing-snapshot", "both schema sets are required")
	}
	if opts.TargetVersion != TargetVersion {
		return failedReport(report, "unsupported-target", "unsupported target version %q; tested rules require %s", opts.TargetVersion, TargetVersion)
	}
	if opts.Mode != ModeSnapshot && opts.Mode != ModeServer {
		return failedReport(report, "invalid-mode", "unknown comparison mode %q", opts.Mode)
	}
	if opts.EvaluatedAt.IsZero() {
		return failedReport(report, "missing-time", "evaluation time is required")
	}
	if opts.Mode == ModeServer && opts.CollectionConsistency != "double-read" {
		return failedReport(report, "missing-collection-evidence", "server comparison requires double-read collection evidence")
	}
	before, desired := scopedResources(from, to, opts.Mode)
	after := make(map[ResourceID]proto.Message)
	if opts.Mode == ModeServer {
		for id, msg := range before {
			after[id] = proto.Clone(msg)
		}
	}
	for id, msg := range desired {
		after[id] = proto.Clone(msg)
	}
	for _, resources := range []map[ResourceID]proto.Message{before, after} {
		for _, id := range sortedIDs(resources) {
			if err := ValidateKnown(resources[id]); err != nil {
				return failedReport(report, "unknown-schema", "%s: %v", id, err)
			}
			if !identityMatches(id, resources[id]) {
				return failedReport(report, "invalid-schema", "%s: map identity does not match resource metadata", id)
			}
		}
	}
	for _, id := range sortedIDs(before) {
		if err := ValidateSpec(before[id]); err != nil {
			return failedReport(report, "invalid-baseline", "%s: %v", id, err)
		}
	}
	fillRuleIDs(before, nil)
	fillRuleIDs(after, before)
	if err := validateDependencies(before); err != nil {
		return failedReport(report, "incomplete-baseline", "%v", err)
	}
	entries, entryErr := compareResources(before, after, desired, opts.Mode)
	if entryErr != nil {
		return failedReport(report, "invalid-schema", "%v", entryErr)
	}
	union := unionResources(before, after)
	if err := checkProposedDependencies(before, after, entries); err != nil {
		return failedReport(report, "incomplete-proposal", "%v", err)
	}
	compareIndexTimelines(before, after, entries, opts.EvaluatedAt)
	finishReport(report, entries, union)
	var err error
	report.SourceFingerprint, err = fingerprintResources(before, opts, true)
	if err != nil {
		return failedReport(report, "fingerprint-failed", "%v", err)
	}
	report.DesiredFingerprint, err = fingerprintResources(desired, opts, false)
	if err != nil {
		return failedReport(report, "fingerprint-failed", "%v", err)
	}
	return report, nil
}

func finishReport(report *Report, entries map[ResourceID]*ResourceReport, resources map[ResourceID]proto.Message) {
	scopeSet := map[string]bool{}
	for id := range resources {
		scopeSet[id.Group] = true
	}
	for group := range scopeSet {
		report.Scope = append(report.Scope, group)
	}
	slices.Sort(report.Scope)
	for _, id := range sortedIDs(resources) {
		entry := entries[id]
		if entry.Status == "unchanged" && len(entry.Changes) == 0 {
			continue
		}
		sortChanges(entry.Changes)
		for _, change := range entry.Changes {
			if change.Result == ResultBreaking {
				entry.Result = ResultBreaking
				break
			}
			entry.Result = ResultCompatible
		}
		if entry.Result == ResultBreaking {
			report.Result = ResultBreaking
		} else if entry.Result == ResultCompatible && report.Result == ResultUnchanged {
			report.Result = ResultCompatible
		}
		report.Summary[entry.Status]++
		if entry.Affected {
			report.Summary["affected"]++
		}
		report.Resources = append(report.Resources, *entry)
	}
}

func newReport(opts Options) *Report {
	consistency := opts.CollectionConsistency
	if opts.Mode == ModeSnapshot {
		consistency = "offline"
	}
	return &Report{
		ReportVersion: "1", RulesetVersion: RulesetVersion, Result: ResultUnchanged,
		EvaluatedAt: opts.EvaluatedAt.UTC().Format(time.RFC3339Nano), TargetVersion: opts.TargetVersion,
		VersionSource: "declared", Mode: opts.Mode, CollectionConsistency: consistency,
		Scope: []string{}, Resources: []ResourceReport{}, Errors: []Diagnostic{}, Summary: map[string]int{},
		Assumptions: []string{
			"Target implementation is homogeneous and matches the declared version.",
			"Clients use named projections and handle schema refresh/retry responses.",
			"Inputs include complete dependency context; historical names have not been incompatibly reused.",
			"Schema installers are serialized; this is not an atomic snapshot or an installation plan.",
			"Physical index coverage and application-specific contracts are not inspected.",
		},
	}
}

func failedReport(report *Report, code, format string, args ...any) (*Report, error) {
	err := fmt.Errorf(format, args...)
	report.Result = ResultError
	report.Errors = append(report.Errors, Diagnostic{Code: code, Message: err.Error()})
	report.Resources = []ResourceReport{}
	report.Summary = map[string]int{}
	return report, err
}

func compareResources(before, after, desired map[ResourceID]proto.Message, mode string) (map[ResourceID]*ResourceReport, error) {
	entries := make(map[ResourceID]*ResourceReport)
	for _, id := range sortedIDs(unionResources(before, after)) {
		entry, err := compareResource(id, before[id], after[id])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", id, err)
		}
		if mode == ModeServer && desired[id] == nil && entry.Status == "unchanged" {
			entry.Status = "only-in-server"
		}
		entries[id] = entry
	}
	return entries, nil
}

func compareResource(id ResourceID, old, next proto.Message) (*ResourceReport, error) {
	entry := &ResourceReport{ResourceID: id, Status: "unchanged", Result: ResultUnchanged, Changes: []Change{}}
	switch {
	case old == nil:
		if err := ValidateSpec(next); err != nil {
			return nil, err
		}
		entry.Status = "created"
		entry.Changes = append(entry.Changes, Change{
			Path: "$", Op: "add", Result: ResultCompatible, Certainty: "known", Rule: "resource-created",
			Effects: []string{}, Basis: []string{"V"}, Reason: "New resource; dependency and scheduled effects are evaluated separately.",
		})
	case next == nil:
		entry.Status = "removed"
		effect := Change{
			Path: "$", Op: "remove", Result: ResultBreaking, Certainty: "known", Rule: "resource-removed",
			Effects: []string{"stored-data", "old-queries", "old-writes"}, Basis: []string{"D"}, Reason: "The complete target snapshot removes this resource.",
		}
		if isIndexKind(id.Kind) {
			effect.Result = ResultCompatible
			effect.Effects = []string{}
			effect.Reason = "Rule resource removed; all dependent subjects and transitions are checked separately."
		}
		entry.Changes = append(entry.Changes, effect)
	default:
		entry.Changes = localChanges(id.Kind, old, next)
		if err := ValidateSpec(next); err != nil {
			entry.Changes = append(entry.Changes, Change{
				Path: "$", Op: "change", Result: ResultBreaking, Certainty: "known", Rule: "update-rejected",
				Effects: []string{"rejected"}, Basis: []string{"V"}, Reason: err.Error(),
			})
		}
		if len(entry.Changes) > 0 {
			entry.Status = "changed"
		}
	}
	return entry, nil
}
