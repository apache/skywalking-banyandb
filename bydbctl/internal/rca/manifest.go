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
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Workspace layout and versions. The CSV column order is part of NativeLogVersion.
const (
	WorkspaceVersion = "rca.workspace.v1"
	NativeLogVersion = "rca.native-log.csv.v1"
	ManifestFile     = "manifest.json"
	NativeLogFile    = "native-logs.csv"

	maxManifestBytes = 64 << 10
	maxErrors        = 20
	maxWarnings      = 100
	maxMessageBytes  = 512
	maxWarnLogIDLen  = 128
)

// Values of Manifest.SourceStatus: whether the server gave valid answers, or what went wrong.
// SourceOK says nothing about which nodes were reached.
const (
	SourceOK            = "ok"
	SourceUnknown       = "unknown"
	SourceSchemaMissing = "schema_missing"
	SourceUnreachable   = "unreachable"
	SourceTimeout       = "timeout"
	SourceTooLarge      = "response_too_large"
	SourceError         = "error"
)

// Values of Manifest.Collection: did the run finish.
const (
	CollectionSucceeded = "succeeded"
	CollectionFailed    = "failed"
	CollectionCanceled  = "canceled"
)

// Values of Artifact.ResultCoverage and NodeCoverage.Status.
const (
	CoverageComplete = "complete"
	CoveragePartial  = "partial"
	NodeObserved     = "observed"
	NodeUnknown      = "unknown"
)

// Manifest describes one collection: what was asked, what the source answered and how much
// of it the artifacts cover. It is written last, so a workspace without it is incomplete.
type Manifest struct {
	Collector        Collector  `json:"collector"`
	Source           Source     `json:"source"`
	WorkspaceVersion string     `json:"workspace_version"`
	StartedAt        string     `json:"started_at"`
	FinishedAt       string     `json:"finished_at"`
	SourceStatus     string     `json:"source_status"`
	Collection       string     `json:"collection"`
	Request          Request    `json:"request"`
	Artifacts        []Artifact `json:"artifacts"`
	Errors           []Message  `json:"errors"`
	Limits           Limits     `json:"limits"`
	ErrorsTruncated  int        `json:"errors_truncated"`
	Private          bool       `json:"private"`
}

// Collector identifies the build that wrote the workspace.
type Collector struct {
	Build string `json:"build"`
}

// Source is where the evidence came from. Addr never carries userinfo or a query string.
type Source struct {
	Addr              string `json:"addr"`
	Group             string `json:"group"`
	Stream            string `json:"stream"`
	StreamModRevision string `json:"stream_mod_revision,omitempty"`
}

// Request is the scope that was asked for, after normalization: UTC times, sorted and
// deduplicated nodes and levels. The window is [Start, End).
type Request struct {
	Source string   `json:"source"`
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

// Artifact is one evidence file in the workspace.
type Artifact struct {
	NodeCoverage      map[string]NodeCoverage `json:"node_coverage"`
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

func (m *Manifest) addError(text string) {
	if len(m.Errors) >= maxErrors {
		m.ErrorsTruncated++
		return
	}
	m.Errors = append(m.Errors, Message{Message: truncate(text, maxMessageBytes)})
}

func (a *Artifact) addWarning(w Warning) {
	if len(a.Warnings) >= maxWarnings {
		a.WarningsTruncated++
		return
	}
	w.LogID = truncate(w.LogID, maxWarnLogIDLen)
	a.Warnings = append(a.Warnings, w)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// encodeManifest keeps the manifest under maxManifestBytes by dropping trailing warnings,
// then errors, and counting what was dropped.
func encodeManifest(m *Manifest) ([]byte, error) {
	for {
		b, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			return nil, err
		}
		if len(b) <= maxManifestBytes {
			return append(b, '\n'), nil
		}
		switch {
		case len(m.Artifacts) > 0 && len(m.Artifacts[0].Warnings) > 0:
			a := &m.Artifacts[0]
			a.Warnings = a.Warnings[:len(a.Warnings)-1]
			a.WarningsTruncated++
		case len(m.Errors) > 0:
			m.Errors = m.Errors[:len(m.Errors)-1]
			m.ErrorsTruncated++
		default:
			return nil, fmt.Errorf("manifest is %d bytes, over the %d byte limit", len(b), maxManifestBytes)
		}
	}
}

// writeFileAtomic writes data to dir/name through a temporary file: 0600, fsync, rename, then
// fsync of the directory, so a reader sees either no file or the whole file.
func writeFileAtomic(dir, name string, data []byte) error {
	tmp := filepath.Join(dir, "."+name+".tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err = os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	if closeErr := d.Close(); syncErr == nil {
		syncErr = closeErr
	}
	return syncErr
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
