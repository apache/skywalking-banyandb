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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/go-resty/resty/v2"
)

// The response limits are variables only so the package tests can lower them; nothing else
// changes them.
var (
	maxSchemaResponseBytes = 1 << 20
	maxQueryResponseBytes  = 64 << 20
)

const (
	groupSchemaPath  = "/api/v1/group/schema/" + NativeLogGroup
	streamSchemaPath = "/api/v1/stream/schema/" + NativeLogGroup + "/" + NativeLogStream
	streamQueryPath  = "/api/v1/stream/data"

	coveredUntilLayout = "2006-01-02T15:04:05.000Z07:00"

	// maxRows is the largest row limit a request may carry.
	maxRows = 100000
)

// ErrInvalidOptions is returned by Collect, before anything is written, for a request it
// cannot run.
var ErrInvalidOptions = errors.New("invalid rca options")

// Options is a validated collection request. Nodes and Levels are deduplicated and sorted.
type Options struct {
	Start      time.Time
	End        time.Time
	Now        func() time.Time
	Client     *resty.Client
	Addr       string
	AuthHeader string
	OutputDir  string
	Build      string
	Nodes      []string
	Levels     []string
	Secrets    []string
	MaxBytes   int64
	Timeout    time.Duration
	MaxRows    int
	MaxORPairs int
}

// Result is a finished collection. Source is the entry that went into the manifest. Err is
// set when it failed or was canceled; Incomplete lists why a successful collection is not
// complete evidence (empty when it is).
type Result struct {
	Err        error
	Source     *NativeLogSource
	Incomplete []string
}

// validate refuses what Collect cannot run. A CLI checks the same things first to name the
// flag; this is for every other caller.
func (o *Options) validate() error {
	var reason string
	switch {
	case o.Client == nil:
		reason = "no HTTP client"
	case !o.Start.Before(o.End):
		reason = "start must be before end"
	case len(o.Nodes) == 0 || len(o.Levels) == 0:
		reason = "at least one node and one level are needed"
	case o.MaxRows < 1 || o.MaxRows > maxRows:
		reason = fmt.Sprintf("max rows must be 1 to %d", maxRows)
	case o.MaxBytes < 1 || o.Timeout <= 0:
		reason = "max bytes and timeout must be greater than 0"
	case o.MaxORPairs > 0 && len(o.Nodes)*len(o.Levels) > o.MaxORPairs:
		reason = fmt.Sprintf("more than %d (node, level) pairs", o.MaxORPairs)
	default:
		// The node names go into the manifest entry twice (request and node_coverage) and are
		// the one part of it that cannot be trimmed, so they must leave room for the rest.
		names, err := json.Marshal(o.Nodes)
		if err != nil || len(names) > maxSourceBytes/3 {
			reason = "the node names are too long for the manifest"
		}
	}
	if reason == "" {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrInvalidOptions, reason)
}

// statusError carries the source status an error maps to.
type statusError struct {
	err    error
	status string
}

func (e *statusError) Error() string { return e.err.Error() }

func (e *statusError) Unwrap() error { return e.err }

// Collect runs one bounded native log collection into the new workspace o.OutputDir. It
// returns an error only for an invalid request (ErrInvalidOptions) or when the directory
// cannot be created; nothing is written then. Every later outcome, including failure, is in
// the Result and in manifest.json.
func Collect(ctx context.Context, o Options) (Result, error) {
	if err := o.validate(); err != nil {
		return Result{}, err
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	ws, err := Create(o.OutputDir, o.Build, o.Now())
	if err != nil {
		return Result{}, err
	}
	c := &collector{o: o, ws: ws, scrub: newScrubber(o.Secrets)}
	return c.run(ctx), nil
}

type collector struct {
	ws    *Workspace
	scrub scrubber
	o     Options
}

func (c *collector) run(parent context.Context) Result {
	s := &NativeLogSource{
		Type:   NativeLogSourceType,
		Origin: Origin{Addr: DisplayAddr(c.o.Addr), Group: NativeLogGroup, Stream: NativeLogStream},
		Request: Request{
			Start:  c.o.Start.UTC().Format(time.RFC3339Nano),
			End:    c.o.End.UTC().Format(time.RFC3339Nano),
			Nodes:  c.o.Nodes,
			Levels: c.o.Levels,
		},
		Limits: Limits{
			MaxRows: c.o.MaxRows, MaxBytes: c.o.MaxBytes,
			Timeout: c.o.Timeout.String(), MaxORPairs: c.o.MaxORPairs,
		},
		StartedAt:    c.o.Now().UTC().Format(time.RFC3339Nano),
		SourceStatus: SourceUnknown,
		Artifacts:    []Artifact{},
		Errors:       []Message{},
	}
	id, err := c.ws.NewSourceID(NativeLogSourceType)
	if err != nil {
		return Result{Source: s, Err: errors.New(c.scrub.apply(err.Error()))}
	}
	s.ID = id
	ctx, cancel := context.WithTimeout(parent, c.o.Timeout)
	defer cancel()

	dir := c.ws.Dir()
	csvPath := filepath.Join(dir, NativeLogFile)
	tmpCSV := filepath.Join(dir, "."+NativeLogFile+".tmp")
	art, incomplete, err := c.collect(ctx, s, tmpCSV, csvPath)
	s.FinishedAt = c.o.Now().UTC().Format(time.RFC3339Nano)
	if err != nil {
		_ = os.Remove(tmpCSV)
		_ = os.Remove(csvPath)
		s.Observed = nil
		s.Collection = CollectionFailed
		if errors.Is(err, context.Canceled) || errors.Is(parent.Err(), context.Canceled) {
			s.Collection = CollectionCanceled
		}
		var se *statusError
		if errors.As(err, &se) {
			s.SourceStatus = se.status
		}
		msg := c.scrub.apply(err.Error())
		s.addError(msg)
		err = errors.New(msg)
		if werr := c.writeManifest(s); werr != nil {
			err = fmt.Errorf("%w; writing manifest.json also failed: %s", err, c.scrub.apply(werr.Error()))
		}
		return Result{Source: s, Err: err}
	}
	s.Collection = CollectionSucceeded
	art.ID = s.ID + "/" + art.File
	art.Private = true
	s.Artifacts = []Artifact{*art}
	if werr := c.writeManifest(s); werr != nil {
		// Without its manifest entry the CSV would look like evidence nobody vouched for, and
		// the workspace has put manifest.json back to what it was before this source. Only when
		// it could not (ErrManifestUnknown) the entry may still be there, and the CSV stays.
		if !errors.Is(werr, ErrManifestUnknown) {
			_ = os.Remove(csvPath)
		}
		return Result{Source: s, Err: fmt.Errorf("write %s: %s", ManifestFile, c.scrub.apply(werr.Error()))}
	}
	return Result{Source: s, Incomplete: incomplete}
}

func (c *collector) collect(ctx context.Context, s *NativeLogSource, tmpCSV, csvPath string) (*Artifact, []string, error) {
	if _, err := c.get(ctx, groupSchemaPath); err != nil {
		return nil, nil, err
	}
	streamBody, err := c.get(ctx, streamSchemaPath)
	if err != nil {
		return nil, nil, err
	}
	var stream struct {
		Stream struct {
			Metadata struct {
				ModRevision json.RawMessage `json:"modRevision"`
			} `json:"metadata"`
		} `json:"stream"`
	}
	if err = json.Unmarshal(streamBody, &stream); err != nil {
		return nil, nil, &statusError{status: SourceError, err: fmt.Errorf("decode stream schema: %w", err)}
	}
	// protojson writes an int64 as a JSON string; accept a bare number too.
	if rev := strings.Trim(string(stream.Stream.Metadata.ModRevision), `"`); rev != "null" {
		s.Origin.StreamModRevision = rev
	}

	// MaxRows is at most maxRows, checked by validate.
	query, err := buildQuery(c.o.Start, c.o.End, c.o.Nodes, c.o.Levels, uint32(c.o.MaxRows)) // #nosec G115
	if err != nil {
		return nil, nil, &statusError{status: SourceError, err: fmt.Errorf("build query: %w", err)}
	}
	body, err := c.do(ctx, c.request(ctx, maxQueryResponseBytes).SetHeader("Content-Type", "application/json").SetBody(query), http.MethodPost, streamQueryPath)
	if err != nil {
		return nil, nil, err
	}
	recs, err := parseRecords(body, c.o.Start, c.o.End, c.o.Nodes, c.o.Levels)
	if err != nil {
		return nil, nil, &statusError{status: SourceError, err: err}
	}
	if len(recs) > c.o.MaxRows {
		return nil, nil, &statusError{status: SourceError, err: fmt.Errorf("the server returned %d rows for a limit of %d", len(recs), c.o.MaxRows)}
	}
	s.SourceStatus = SourceOK

	written, err := writeCSV(ctx, tmpCSV, recs, c.o.MaxBytes)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, nil, &statusError{status: SourceTimeout, err: errors.New("--timeout reached while writing the artifact")}
		}
		if errors.Is(err, context.Canceled) {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("write %s: %w", NativeLogFile, err)
	}
	if err = os.Rename(tmpCSV, csvPath); err != nil {
		return nil, nil, fmt.Errorf("write %s: %w", NativeLogFile, err)
	}
	if err = ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, nil, &statusError{status: SourceTimeout, err: errors.New("--timeout reached while writing the artifact")}
		}
		return nil, nil, err
	}
	if written.records > 0 {
		s.Observed = &TimeRange{
			First: recs[0].ts.UTC().Format(coveredUntilLayout),
			Last:  recs[written.records-1].ts.UTC().Format(coveredUntilLayout),
		}
	}
	art, incomplete := c.artifact(recs, written)
	return art, incomplete, nil
}

// artifact works out coverage. covered_until is exclusive: rows at that millisecond may be
// missing, because ties are common and the cut can fall between them.
func (c *collector) artifact(recs []record, w csvResult) (*Artifact, []string) {
	art := &Artifact{
		Type:           NativeLogSourceType,
		FormatVersion:  NativeLogVersion,
		File:           NativeLogFile,
		Bytes:          w.bytes,
		SHA256:         w.sha256,
		Records:        w.records,
		FetchedRecords: len(recs),
		ResultCoverage: CoverageComplete,
		NodeCoverage:   map[string]NodeCoverage{},
		Warnings:       []Warning{},
	}
	for _, warn := range w.warnings {
		art.addWarning(warn)
	}
	var incomplete []string
	rowCap := len(recs) >= c.o.MaxRows
	switch {
	case w.stoppedAt != nil:
		art.ResultCoverage = CoveragePartial
		art.CoveredUntil = w.stoppedAt.UTC().Format(coveredUntilLayout)
		incomplete = append(incomplete, fmt.Sprintf("--max-bytes %d reached after %d of %d rows; rows from %s on are not in %s",
			c.o.MaxBytes, w.records, len(recs), art.CoveredUntil, NativeLogFile))
	case rowCap:
		art.ResultCoverage = CoveragePartial
		art.CoveredUntil = recs[len(recs)-1].ts.UTC().Format(coveredUntilLayout)
		incomplete = append(incomplete, fmt.Sprintf("--max-rows %d reached; rows from %s on may be missing",
			c.o.MaxRows, art.CoveredUntil))
	}
	if w.stoppedAt != nil && rowCap {
		incomplete = append(incomplete, fmt.Sprintf("--max-rows %d was reached too", c.o.MaxRows))
	}
	counts, written := map[string]int{}, map[string]int{}
	for i := range recs {
		counts[recs[i].str[tagNodeID]]++
		if i < w.records {
			written[recs[i].str[tagNodeID]]++
		}
	}
	var unknown []string
	for _, n := range c.o.Nodes {
		status := NodeObserved
		if counts[n] == 0 {
			status = NodeUnknown
			unknown = append(unknown, n)
		}
		art.NodeCoverage[n] = NodeCoverage{Status: status, FetchedRecords: counts[n], Records: written[n]}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		incomplete = append(incomplete, fmt.Sprintf("no rows from %s: the node may have no logs in the window, or the liaison may not have reached it",
			strings.Join(unknown, ", ")))
	}
	return art, incomplete
}

func (c *collector) request(ctx context.Context, limit int) *resty.Request {
	r := c.o.Client.R().SetContext(ctx).SetResponseBodyLimit(limit)
	if c.o.AuthHeader != "" {
		r.SetHeader("Authorization", c.o.AuthHeader)
	}
	return r
}

func (c *collector) get(ctx context.Context, path string) ([]byte, error) {
	return c.do(ctx, c.request(ctx, maxSchemaResponseBytes), http.MethodGet, path)
}

// do sends one request and maps the outcome to a source status. A missing group or stream
// is a 404 on the schema GET; a query on a missing stream would only give a generic 500.
func (c *collector) do(ctx context.Context, r *resty.Request, method, path string) ([]byte, error) {
	resp, err := r.Execute(method, c.o.Addr+path)
	if err != nil {
		switch {
		case errors.Is(err, resty.ErrAutoRedirectDisabled):
			// The redirect target is not named: it is server-supplied text.
			return nil, &statusError{status: SourceError, err: fmt.Errorf("%s %s: the server answered with a redirect, which rca collect does not follow", method, path)}
		case errors.Is(err, resty.ErrResponseBodyTooLarge):
			return nil, &statusError{status: SourceTooLarge, err: fmt.Errorf("%s %s: response over its size limit", method, path)}
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			return nil, &statusError{status: SourceTimeout, err: fmt.Errorf("%s %s: --timeout reached", method, path)}
		case errors.Is(ctx.Err(), context.Canceled):
			return nil, fmt.Errorf("%s %s: %w", method, path, context.Canceled)
		default:
			return nil, &statusError{status: SourceUnreachable, err: fmt.Errorf("%s %s: %w", method, path, err)}
		}
	}
	switch resp.StatusCode() {
	case http.StatusOK:
		return resp.Body(), nil
	case http.StatusNotFound:
		if method == http.MethodGet {
			return nil, &statusError{status: SourceSchemaMissing, err: fmt.Errorf("%s %s: not found; native logs are not stored on this cluster", method, path)}
		}
	}
	return nil, &statusError{status: SourceError, err: fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode(), c.errorBody(resp.Body()))}
}

// errorBody is the start of an error response, for a message. It is scrubbed before it is cut:
// cut first, a credential lying across the cut would leave a prefix the scrubber cannot match.
func (c *collector) errorBody(body []byte) string {
	return truncate(c.scrub.apply(string(body)), maxMessageBytes)
}

// writeManifest adds the entry to the workspace, which rewrites manifest.json; it is the last
// thing a collection does.
func (c *collector) writeManifest(s *NativeLogSource) error {
	if err := s.fit(); err != nil {
		return err
	}
	return c.ws.AddSource(s)
}
