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

package rca

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"unicode/utf8"
)

// The native-log source and its artifact. The CSV column order is part of NativeLogVersion.
const (
	NativeLogSourceType = "native-log"
	NativeLogVersion    = "rca.native-log.csv.v1"
	NativeLogFile       = "native-logs.csv"

	maxErrors       = 20
	maxWarnings     = 100
	maxMessageBytes = 512
	maxWarnLogIDLen = 128
)

// Values of Artifact.ResultCoverage and NodeCoverage.Status.
const (
	CoverageComplete = "complete"
	CoveragePartial  = "partial"
	NodeObserved     = "observed"
	NodeUnknown      = "unknown"
)

// NativeLogSource is the manifest entry of one native-log collection: what was asked, what
// the source answered and how much of it the artifact covers. ID, Type, SourceStatus,
// Collection and the first fields of each artifact are the SourceHeader every collector
// shares; the rest is specific to native logs.
type NativeLogSource struct {
	Observed        *TimeRange `json:"observed,omitempty"`
	ID              string     `json:"id"`
	Type            string     `json:"source"`
	StartedAt       string     `json:"started_at"`
	FinishedAt      string     `json:"finished_at"`
	SourceStatus    string     `json:"source_status"`
	Collection      string     `json:"collection"`
	Origin          Origin     `json:"origin"`
	Request         Request    `json:"request"`
	Artifacts       []Artifact `json:"artifacts"`
	Errors          []Message  `json:"errors"`
	Limits          Limits     `json:"limits"`
	ErrorsTruncated int        `json:"errors_truncated"`
}

// TimeRange is the time of the first and the last record in the artifact, both inclusive.
// It is what was observed, as opposed to the requested window.
type TimeRange struct {
	First string `json:"first"`
	Last  string `json:"last"`
}

// Origin is where the evidence came from. Addr never carries userinfo or a query string.
type Origin struct {
	Addr              string `json:"addr"`
	Group             string `json:"group"`
	Stream            string `json:"stream"`
	StreamModRevision string `json:"stream_mod_revision,omitempty"`
}

// Request is the scope that was asked for, after normalization: UTC times, sorted and
// deduplicated nodes and levels. The window is [Start, End).
type Request struct {
	Start  string   `json:"start"`
	End    string   `json:"end"`
	Nodes  []string `json:"nodes"`
	Levels []string `json:"levels"`
}

// Limits are the bounds the collection ran with.
type Limits struct {
	Timeout    string `json:"timeout"`
	MaxBytes   int64  `json:"max_bytes"`
	MaxRows    int    `json:"max_rows"`
	MaxORPairs int    `json:"max_or_pairs"`
}

// Artifact is the native-log evidence file. ID is "<source id>/<file>".
type Artifact struct {
	NodeCoverage      map[string]NodeCoverage `json:"node_coverage"`
	ID                string                  `json:"id"`
	Type              string                  `json:"type"`
	FormatVersion     string                  `json:"format_version"`
	File              string                  `json:"file"`
	SHA256            string                  `json:"sha256"`
	ResultCoverage    string                  `json:"result_coverage"`
	CoveredUntil      string                  `json:"covered_until,omitempty"`
	Warnings          []Warning               `json:"warnings"`
	Bytes             int64                   `json:"bytes"`
	Records           int                     `json:"records"`
	FetchedRecords    int                     `json:"fetched_records"`
	WarningsTruncated int                     `json:"warnings_truncated"`
	Private           bool                    `json:"private"`
}

// NodeCoverage says whether a requested node answered. Status is counted on fetched rows, so a
// node cut off by the byte cap is still observed; Records is how many of its rows are in the
// artifact. NodeUnknown means no row came back: the node may have nothing to log in the window,
// or may not have been reached; the API cannot tell.
type NodeCoverage struct {
	Status         string `json:"status"`
	FetchedRecords int    `json:"fetched_records"`
	Records        int    `json:"records"`
}

// Warning is a record that was kept but needs attention when it is read back.
type Warning struct {
	LogID  string `json:"log_id"`
	Code   string `json:"code"`
	Detail string `json:"detail"`
}

// Message is an error, already scrubbed of credentials.
type Message struct {
	Message string `json:"message"`
}

func (s *NativeLogSource) addError(text string) {
	if len(s.Errors) >= maxErrors {
		s.ErrorsTruncated++
		return
	}
	s.Errors = append(s.Errors, Message{Message: truncate(text, maxMessageBytes)})
}

func (a *Artifact) addWarning(w Warning) {
	if len(a.Warnings) >= maxWarnings {
		a.WarningsTruncated++
		return
	}
	w.LogID = truncate(w.LogID, maxWarnLogIDLen)
	a.Warnings = append(a.Warnings, w)
}

// truncate cuts s to at most n bytes without splitting a character.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// fit keeps the entry under maxSourceBytes by dropping trailing warnings, then errors, and
// counting what was dropped.
func (s *NativeLogSource) fit() error {
	for {
		b, err := json.Marshal(s)
		if err != nil {
			return err
		}
		if len(b) <= maxSourceBytes {
			return nil
		}
		switch {
		case len(s.Artifacts) > 0 && len(s.Artifacts[0].Warnings) > 0:
			a := &s.Artifacts[0]
			a.Warnings = a.Warnings[:len(a.Warnings)-1]
			a.WarningsTruncated++
		case len(s.Errors) > 0:
			s.Errors = s.Errors[:len(s.Errors)-1]
			s.ErrorsTruncated++
		default:
			return fmt.Errorf("source entry is %d bytes, over the %d byte limit", len(b), maxSourceBytes)
		}
	}
}

// DisplayAddr returns addr without userinfo, query string or fragment, for the manifest and
// for messages.
func DisplayAddr(addr string) string {
	u, err := url.Parse(addr)
	if err != nil {
		return "<unparsable address>"
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

// AddrSecrets returns the credential-like values carried in addr: the userinfo password and
// user, and every query value.
func AddrSecrets(addr string) []string {
	u, err := url.Parse(addr)
	if err != nil {
		return nil
	}
	var out []string
	if u.User != nil {
		user := u.User.Username()
		pass, _ := u.User.Password()
		// net/http turns userinfo into this Basic auth header, which a server may echo back.
		out = append(out, user, pass, base64.StdEncoding.EncodeToString([]byte(user+":"+pass)))
	}
	for _, values := range u.Query() {
		out = append(out, values...)
	}
	return out
}

// scrubber removes secrets from text before it is printed or recorded, in raw and
// URL-encoded form; callers add other encodings (such as a Basic auth header) themselves.
type scrubber struct {
	secrets []string
}

func newScrubber(values []string) scrubber {
	seen := map[string]bool{}
	var s scrubber
	for _, v := range values {
		for _, form := range []string{v, url.QueryEscape(v), url.PathEscape(v)} {
			if form == "" || seen[form] {
				continue
			}
			seen[form] = true
			s.secrets = append(s.secrets, form)
		}
	}
	// Longer values first, so a secret that contains another is replaced whole.
	sort.Slice(s.secrets, func(i, j int) bool { return len(s.secrets[i]) > len(s.secrets[j]) })
	return s
}

func (s scrubber) apply(text string) string {
	for _, v := range s.secrets {
		text = strings.ReplaceAll(text, v, "***")
	}
	return text
}
