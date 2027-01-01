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

// Package schemadiff compares schema snapshots without changing a database.
package schemadiff

import "time"

const (
	// ModeSnapshot compares complete snapshots.
	ModeSnapshot = "snapshot"
	// ModeServer overlays supplied resources on the live schema.
	ModeServer = "server-overlay"
	// ResultUnchanged denotes no semantic difference.
	ResultUnchanged = "unchanged"
	// ResultCompatible denotes compatible differences only.
	ResultCompatible = "compatible"
	// ResultBreaking denotes known or unproven incompatibility.
	ResultBreaking = "breaking"
	// ResultError denotes an incomplete comparison.
	ResultError = "error"
	// TargetVersion pins the initial rules to the implementation that was examined.
	TargetVersion = "07dc3507"
	// RulesetVersion identifies this version's conservative rules.
	RulesetVersion = "schema-diff-1"
)

// ResourceID identifies a resource across all schema kinds.
type ResourceID struct {
	Kind  string `json:"kind"`
	Group string `json:"group"`
	Name  string `json:"name"`
}

// Cause locates the source of an indirect effect.
type Cause struct {
	ResourceID
	Path string `json:"path"`
}

// Change describes a direct difference or an induced effect.
type Change struct {
	Old         any      `json:"old,omitempty"`
	New         any      `json:"new,omitempty"`
	CausedBy    *Cause   `json:"caused_by,omitempty"`
	Path        string   `json:"path"`
	Op          string   `json:"op"`
	Result      string   `json:"result"`
	Certainty   string   `json:"certainty"`
	Rule        string   `json:"rule"`
	Reason      string   `json:"reason"`
	EffectiveAt string   `json:"effective_at,omitempty"`
	Phase       string   `json:"phase,omitempty"`
	Effects     []string `json:"effects"`
	Basis       []string `json:"basis"`
}

// ResourceReport includes direct status and indirect findings separately.
type ResourceReport struct {
	ResourceID
	Status   string   `json:"status"`
	Result   string   `json:"result"`
	Changes  []Change `json:"changes"`
	Affected bool     `json:"affected"`
}

// Diagnostic explains why a comparison could not complete.
type Diagnostic struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Report is the versioned, deterministic comparison output.
type Report struct {
	ReportVersion         string           `json:"report_version"`
	RulesetVersion        string           `json:"ruleset_version"`
	Result                string           `json:"result"`
	EvaluatedAt           string           `json:"evaluated_at"`
	TargetVersion         string           `json:"target_version"`
	VersionSource         string           `json:"version_source"`
	Mode                  string           `json:"mode"`
	CollectionConsistency string           `json:"collection_consistency"`
	SourceFingerprint     string           `json:"source_fingerprint"`
	DesiredFingerprint    string           `json:"desired_fingerprint"`
	Scope                 []string         `json:"scope"`
	Assumptions           []string         `json:"assumptions"`
	Summary               map[string]int   `json:"summary"`
	Resources             []ResourceReport `json:"resources"`
	Errors                []Diagnostic     `json:"errors"`
}

// Options supplies all environmental inputs; comparison never reads a clock.
type Options struct {
	EvaluatedAt           time.Time
	TargetVersion         string
	Mode                  string
	CollectionConsistency string
}

// ExitCode returns the command's documented comparison outcome.
func (r *Report) ExitCode() int {
	switch r.Result {
	case ResultUnchanged:
		return 0
	case ResultCompatible:
		return 9
	case ResultBreaking:
		return 10
	default:
		return 3
	}
}
