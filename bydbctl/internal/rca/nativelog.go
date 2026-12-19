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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
)

// The native log stream, as banyand/observability/logging/schema.go creates it.
const (
	NativeLogGroup  = "_monitoring_log"
	NativeLogStream = "log"

	searchableFamily = "searchable"
	dataFamily       = "data"
	tagNodeID        = "node_id"
	tagLevel         = "level"
	tagLogID         = "log_id"
	tagFields        = "fields"
)

var searchableTags = []string{
	tagNodeID, "node_type", "module", tagLevel,
	"grpc_address", "http_address", "message", tagLogID,
}

// csvHeader is the fixed column order of NativeLogVersion.
var csvHeader = []string{
	tagLogID, "timestamp_unix_nano", tagNodeID, "node_type", "module", tagLevel,
	"grpc_address", "http_address", "message", tagFields, "fields_encoding",
}

// Values of the fields_encoding column.
const (
	fieldsJSON   = "json"
	fieldsBase64 = "base64"
	fieldsEmpty  = "empty"
	fieldsNone   = "none"
)

// record is one native log row as it came back, checked.
type record struct {
	ts        time.Time
	str       map[string]string
	fields    []byte
	hasFields bool
}

// buildQuery builds the single query: an OR of (node_id = n AND level = l) pairs, because a
// multi-value IN on both entity tags combined with AND is refused by the server.
func buildQuery(start, end time.Time, nodes, levels []string, limit uint32) ([]byte, error) {
	var crit *modelv1.Criteria
	for _, n := range nodes {
		for _, l := range levels {
			pair := logical(modelv1.LogicalExpression_LOGICAL_OP_AND, eq(tagNodeID, n), eq(tagLevel, l))
			if crit == nil {
				crit = pair
				continue
			}
			crit = logical(modelv1.LogicalExpression_LOGICAL_OP_OR, crit, pair)
		}
	}
	req := &streamv1.QueryRequest{
		Groups:    []string{NativeLogGroup},
		Name:      NativeLogStream,
		TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(start), End: timestamppb.New(end)},
		Limit:     limit,
		OrderBy:   &modelv1.QueryOrder{Sort: modelv1.Sort_SORT_ASC},
		Criteria:  crit,
		Projection: &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{
			{Name: searchableFamily, Tags: searchableTags},
			{Name: dataFamily, Tags: []string{tagFields}},
		}},
	}
	return protojson.Marshal(req)
}

func eq(tag, value string) *modelv1.Criteria {
	return &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
		Name:  tag,
		Op:    modelv1.Condition_BINARY_OP_EQ,
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: value}}},
	}}}
}

func logical(op modelv1.LogicalExpression_LogicalOp, left, right *modelv1.Criteria) *modelv1.Criteria {
	return &modelv1.Criteria{Exp: &modelv1.Criteria_Le{Le: &modelv1.LogicalExpression{Op: op, Left: left, Right: right}}}
}

// parseRecords decodes the query response and checks every row: a timestamp inside
// [start, end) that never goes backwards, string node_id, level and log_id, a requested
// node and level, and the declared types for the other tags.
func parseRecords(body []byte, start, end time.Time, nodes, levels []string) ([]record, error) {
	var resp streamv1.QueryResponse
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode query response: %w", err)
	}
	wantNode, wantLevel := toSet(nodes), toSet(levels)
	out := make([]record, 0, len(resp.GetElements()))
	var prev time.Time
	for i, e := range resp.GetElements() {
		rec, err := toRecord(e)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", i, err)
		}
		id := rec.str[tagLogID]
		switch {
		case rec.ts.Before(start) || !rec.ts.Before(end):
			return nil, fmt.Errorf("row %d (log_id %s): timestamp %s is outside the requested window", i, id, rec.ts.Format(time.RFC3339Nano))
		case i > 0 && rec.ts.Before(prev):
			return nil, fmt.Errorf("row %d (log_id %s): timestamp goes backwards", i, id)
		case !wantNode[rec.str[tagNodeID]] || !wantLevel[rec.str[tagLevel]]:
			return nil, fmt.Errorf("row %d (log_id %s): node %q, level %q was not requested", i, id, rec.str[tagNodeID], rec.str[tagLevel])
		}
		prev = rec.ts
		out = append(out, rec)
	}
	return out, nil
}

func toRecord(e *streamv1.Element) (record, error) {
	if e.GetTimestamp() == nil || e.GetTimestamp().CheckValid() != nil {
		return record{}, errors.New("missing or invalid timestamp")
	}
	rec := record{ts: e.GetTimestamp().AsTime().UTC(), str: map[string]string{}}
	searchable := toSet(searchableTags)
	for _, tf := range e.GetTagFamilies() {
		for _, t := range tf.GetTags() {
			switch {
			case tf.GetName() == searchableFamily && searchable[t.GetKey()]:
				switch v := t.GetValue().GetValue().(type) {
				case nil, *modelv1.TagValue_Null:
				case *modelv1.TagValue_Str:
					rec.str[t.GetKey()] = v.Str.GetValue()
				default:
					return record{}, fmt.Errorf("tag %s.%s is not a string", tf.GetName(), t.GetKey())
				}
			case tf.GetName() == dataFamily && t.GetKey() == tagFields:
				switch v := t.GetValue().GetValue().(type) {
				case nil, *modelv1.TagValue_Null:
				case *modelv1.TagValue_BinaryData:
					rec.fields, rec.hasFields = v.BinaryData, true
				default:
					return record{}, fmt.Errorf("tag %s.%s is not binary data", tf.GetName(), t.GetKey())
				}
			}
		}
	}
	for _, required := range []string{tagNodeID, tagLevel, tagLogID} {
		if rec.str[required] == "" {
			return record{}, fmt.Errorf("required tag %s.%s is missing", searchableFamily, required)
		}
	}
	return rec, nil
}

func toSet(values []string) map[string]bool {
	m := make(map[string]bool, len(values))
	for _, v := range values {
		m[v] = true
	}
	return m
}

// cells returns the CSV cells of r in csvHeader order, and a warning when data.fields had to
// be kept as base64.
func (r record) cells() ([]string, *Warning) {
	str := func(tag string) string {
		if v, ok := r.str[tag]; ok {
			return csvfmt.EncodeString(v)
		}
		return csvfmt.NullCell
	}
	fields, encoding, warn := r.fieldsCell()
	return []string{
		str(tagLogID), csvfmt.EncodeTimestamp(r.ts.UnixNano()),
		str(tagNodeID), str("node_type"), str("module"), str(tagLevel),
		str("grpc_address"), str("http_address"), str("message"),
		fields, encoding,
	}, warn
}

// fieldsCell keeps the stored data.fields bytes exactly: valid UTF-8 JSON as text, anything
// else as standard base64 with a warning, empty bytes as "", and no tag as NullCell. "json"
// means any valid JSON value; the sink writes an object, but that is not checked here.
func (r record) fieldsCell() (string, string, *Warning) {
	switch {
	case !r.hasFields:
		return csvfmt.NullCell, fieldsNone, nil
	case len(r.fields) == 0:
		return "", fieldsEmpty, nil
	case utf8.Valid(r.fields) && json.Valid(r.fields):
		return csvfmt.EncodeString(string(r.fields)), fieldsJSON, nil
	default:
		return csvfmt.EncodeString(base64.StdEncoding.EncodeToString(r.fields)), fieldsBase64,
			&Warning{LogID: r.str[tagLogID], Code: "fields_not_json", Detail: "data.fields kept as base64"}
	}
}

// csvResult is what writeCSV wrote.
type csvResult struct {
	stoppedAt *time.Time
	sha256    string
	warnings  []Warning
	bytes     int64
	records   int
}

// writeCSV writes the header and whole records to path, never more than maxBytes in total
// (header and record separators included). It stops before the first record that would not
// fit and reports that record's timestamp.
func writeCSV(ctx context.Context, path string, recs []record, maxBytes int64) (res csvResult, err error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return res, err
	}
	defer func() {
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
	}()
	h := sha256.New()
	w := io.MultiWriter(f, h)
	var buf bytes.Buffer
	cw := csv.NewWriter(&buf)
	encode := func(cells []string) ([]byte, error) {
		buf.Reset()
		if writeErr := cw.Write(cells); writeErr != nil {
			return nil, writeErr
		}
		cw.Flush()
		return buf.Bytes(), cw.Error()
	}
	header, err := encode(csvHeader)
	if err != nil {
		return res, err
	}
	if int64(len(header)) > maxBytes {
		return res, fmt.Errorf("--max-bytes %d is smaller than the CSV header", maxBytes)
	}
	if _, err = w.Write(header); err != nil {
		return res, err
	}
	res.bytes = int64(len(header))
	for i := range recs {
		// A timeout or Ctrl-C stops the write between records.
		if err = ctx.Err(); err != nil {
			return res, err
		}
		cells, warn := recs[i].cells()
		line, encErr := encode(cells)
		if encErr != nil {
			return res, encErr
		}
		if res.bytes+int64(len(line)) > maxBytes {
			stop := recs[i].ts
			res.stoppedAt = &stop
			break
		}
		if _, err = w.Write(line); err != nil {
			return res, err
		}
		res.bytes += int64(len(line))
		res.records++
		if warn != nil {
			res.warnings = append(res.warnings, *warn)
		}
	}
	if err = f.Sync(); err != nil {
		return res, err
	}
	res.sha256 = hex.EncodeToString(h.Sum(nil))
	return res, nil
}
