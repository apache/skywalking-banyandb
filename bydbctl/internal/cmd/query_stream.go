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

package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"google.golang.org/grpc/codes"
	"sigs.k8s.io/yaml"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

const withoutStreamHint = "run the query without --stream"

// streamLine is one line of the gateway's response: an event, or the error that ended the stream.
type streamLine struct {
	Result *streamEvent `json:"result"`
	Error  *streamError `json:"error"`
}

type streamError struct {
	Message string     `json:"message"`
	Code    codes.Code `json:"code"`
}

// streamEvent is a BydbQL stream event. The rows stay as the server encoded them, as in a query without --stream.
type streamEvent struct {
	Header *struct {
		ResultType string `json:"resultType"`
		Header     struct {
			ResultSemantics string          `json:"resultSemantics"`
			GroupStatuses   json.RawMessage `json:"groupStatuses"`
		} `json:"header"`
	} `json:"header"`
	StreamChunk *struct {
		Elements []json.RawMessage `json:"elements"`
	} `json:"streamChunk"`
	TraceChunk *struct {
		Traces []json.RawMessage `json:"traces"`
	} `json:"traceChunk"`
	Progress *json.RawMessage `json:"progress"`
	Trailer  *struct {
		Completion       string          `json:"completion"`
		TraceQueryResult json.RawMessage `json:"traceQueryResult"`
	} `json:"trailer"`
}

func (e *streamEvent) rows(result streamedResult) ([]json.RawMessage, bool) {
	switch {
	case e.TraceChunk != nil && result == traceResult:
		return e.TraceChunk.Traces, true
	case e.StreamChunk != nil && result == streamResult:
		return e.StreamChunk.Elements, true
	default:
		return nil, false
	}
}

// streamedResult holds the field names that a query without --stream gives to a model's response.
type streamedResult struct {
	name           string
	rows           string
	executionTrace string
}

var (
	traceResult  = streamedResult{name: "traceResult", rows: "traces", executionTrace: "traceQueryResult"}
	streamResult = streamedResult{name: "streamResult", rows: "elements", executionTrace: "trace"}
)

// streamQuery runs one request and prints its rows while they arrive. It returns nil only for a complete result.
func streamQuery(ctx context.Context, w, errW io.Writer, index int, query []byte, output string) error {
	body, err := json.Marshal(map[string]json.RawMessage{"query": query})
	if err != nil {
		return err
	}
	req, err := newRequest(enableTLS, insecure, cert)
	if err != nil {
		return err
	}
	resp, err := req.SetContext(ctx).SetDoNotParseResponse(true).
		SetHeader("Content-Type", "application/json").SetBody(body).Post(getPath(bydbqlStreamQueryPath))
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("the query was canceled: %w", ctx.Err())
		}
		return err
	}
	defer func() { _ = resp.RawBody().Close() }()
	if resp.StatusCode() != http.StatusOK {
		return streamRefused(resp.StatusCode(), resp.RawBody())
	}
	out := &streamPrinter{w: w, index: index, output: output}
	if err = out.relay(resp.RawBody(), errW); err == nil {
		return nil
	}
	if ctx.Err() != nil {
		err = fmt.Errorf("the query was canceled: %w", ctx.Err())
	}
	if out.rows > 0 {
		return fmt.Errorf("%w; the %d rows already printed are an incomplete result", err, out.rows)
	}
	return err
}

// streamRefused explains a request that failed before the first event.
func streamRefused(statusCode int, body io.Reader) error {
	const maxErrorBody = 64 << 10
	raw, _ := io.ReadAll(io.LimitReader(body, maxErrorBody))
	var line streamLine
	if json.Unmarshal(raw, &line) == nil && line.Error != nil {
		return line.Error.asError()
	}
	if statusCode == http.StatusNotFound {
		return fmt.Errorf("the server has no %s: it is older than 0.13.0 and cannot stream a BydbQL query, %s", bydbqlStreamQueryPath, withoutStreamHint)
	}
	return fmt.Errorf("unexpected HTTP status code: %d %s", statusCode, strings.TrimSpace(string(raw)))
}

func (e *streamError) asError() error {
	if e.Code == codes.Unimplemented {
		return fmt.Errorf("the server cannot stream this query (%s): %s", e.Message, withoutStreamHint)
	}
	return fmt.Errorf("%s: %s", e.Code, e.Message)
}

// streamPrinter prints the rows of one stream. As YAML, its output is the document that the query without --stream
// prints, written piece by piece.
type streamPrinter struct {
	w             io.Writer
	result        streamedResult
	output        string
	groupStatuses json.RawMessage
	index         int
	rows          int
	opened        bool
}

// relay reads the events one at a time, so it holds no more than one of them.
func (p *streamPrinter) relay(body io.Reader, errW io.Writer) error {
	var started, ended, repeated bool
	for lines := json.NewDecoder(body); ; {
		var line streamLine
		if err := lines.Decode(&line); err != nil {
			switch {
			case !errors.Is(err, io.EOF):
				return fmt.Errorf("the stream broke: %w", err)
			case !ended:
				return errors.New("the stream ended without a trailer")
			default:
				return nil
			}
		}
		if line.Error != nil {
			return line.Error.asError()
		}
		event := line.Result
		if event == nil || ended || started == (event.Header != nil) {
			return errors.New("the server sent an unexpected event")
		}
		switch {
		case event.Header != nil:
			started = true
			p.groupStatuses = event.Header.Header.GroupStatuses
			switch event.Header.ResultType {
			case bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_TRACE.String():
				p.result = traceResult
			case bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_STREAM.String():
				p.result = streamResult
			default:
				return fmt.Errorf("this bydbctl cannot print the result type %q: %s", event.Header.ResultType, withoutStreamHint)
			}
			switch semantics := event.Header.Header.ResultSemantics; {
			case semantics == modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT.String():
			case semantics == modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS.String() && p.result == traceResult:
				repeated = true
			default:
				return fmt.Errorf("this bydbctl does not know the result semantics %q", semantics)
			}
		case event.Trailer != nil:
			completion, known := strings.CutPrefix(event.Trailer.Completion, "STREAM_COMPLETION_")
			if value := modelv1.StreamCompletion_value[event.Trailer.Completion]; !known || value == 0 {
				return fmt.Errorf("this bydbctl does not know the completion %q", event.Trailer.Completion)
			}
			ended = true
			if err := p.finish(event.Trailer.TraceQueryResult); err != nil {
				return err
			}
			fmt.Fprintf(errW, "stream complete: %d rows, %s\n", p.rows, strings.ToLower(completion))
			if repeated {
				fmt.Fprintln(errW, "a trace may be in more than one row of this result: join the rows by trace ID")
			}
		case event.Progress != nil:
		default:
			rows, ok := event.rows(p.result)
			if !ok {
				return errors.New("the server sent an unexpected event")
			}
			if err := p.printRows(rows); err != nil {
				return err
			}
		}
	}
}

// open prints what comes before the rows.
func (p *streamPrinter) open(rows string) error {
	if p.opened || p.output != outputYAML {
		return nil
	}
	p.opened = true
	separator := ""
	if p.index > 0 {
		separator = "---\n"
	}
	statuses, err := yamlField("groupStatuses", p.groupStatuses)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(p.w, "%s%s:\n%s  %s:%s\n", separator, p.result.name, statuses, p.result.rows, rows)
	return err
}

// yamlField renders a field at depth 1 so the YAML library indents continuation lines,
// including after Unicode line separators (U+2028, U+2029). An absent value is null.
func yamlField(name string, value json.RawMessage) ([]byte, error) {
	if len(value) == 0 {
		value = json.RawMessage("null")
	}
	object, err := json.Marshal(map[string]map[string]json.RawMessage{"r": {name: value}})
	if err != nil {
		return nil, err
	}
	text, err := yaml.JSONToYAML(object)
	if err != nil {
		return nil, err
	}
	return bytes.TrimPrefix(text, []byte("r:\n")), nil
}

func (p *streamPrinter) printRows(rows []json.RawMessage) error {
	if err := p.open(""); err != nil {
		return err
	}
	for _, row := range rows {
		var text bytes.Buffer
		if p.output == outputNDJSON {
			if err := json.Compact(&text, row); err != nil {
				return err
			}
			text.WriteByte('\n')
		} else {
			// Marshal at real depth so the YAML library handles indentation after U+2028/U+2029.
			item, err := yaml.JSONToYAML(bytes.Join([][]byte{[]byte(`{"r":{"e":[`), row, []byte(`]}}`)}, nil))
			if err != nil {
				return err
			}
			text.Write(bytes.TrimPrefix(item, []byte("r:\n  e:\n")))
		}
		if _, err := p.w.Write(text.Bytes()); err != nil {
			return err
		}
		p.rows++
	}
	return nil
}

// finish prints what comes after the rows. The execution trace is not a row, so ndjson has no place for it.
func (p *streamPrinter) finish(executionTrace json.RawMessage) error {
	if p.output != outputYAML {
		return nil
	}
	if err := p.open(" []"); err != nil {
		return err
	}
	text, err := yamlField(p.result.executionTrace, executionTrace)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(p.w, "%s\n", text)
	return err
}
