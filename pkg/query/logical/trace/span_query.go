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

package trace

import (
	"errors"
	"fmt"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// ErrNotSpanQuery is wrapped by the errors of AnalyzeSpanQuery for a request the span stream cannot serve.
var ErrNotSpanQuery = errors.New("not an exact single trace ID lookup")

// SpanQuerySpec is a trace query proven to be an exact lookup of one trace ID in trace-ID order.
type SpanQuerySpec struct {
	TimeRange timestamp.TimeRange
	TraceID   string
	// Tags are the projected tag names in the requested order, without the trace ID and span ID tags, which the
	// span stream carries as the selected ID and the span IDs.
	Tags        []string
	ExcludeSpan bool
}

// AnalyzeSpanQuery proves that req is an exact lookup of a single trace ID in trace-ID order, and returns what the span
// stream needs. Residual tag or span-ID filters, ordering by an index, an offset and query tracing are not served and
// are rejected. A filter that only restates the trace ID, alone or ANDed with itself, is tautological and is dropped.
// tagTypes maps the tags of the trace schema to their types and validates the projection.
func AnalyzeSpanQuery(req *tracev1.QueryRequest, traceIDTagName, spanIDTagName string, tagTypes map[string]databasev1.TagType) (*SpanQuerySpec, error) {
	if req.GetTrace() {
		return nil, fmt.Errorf("%w: query tracing is not supported", ErrNotSpanQuery)
	}
	if req.GetOrderBy().GetIndexRuleName() != "" {
		return nil, fmt.Errorf("%w: ordering by index rule %q", ErrNotSpanQuery, req.GetOrderBy().GetIndexRuleName())
	}
	if req.GetOffset() != 0 {
		return nil, fmt.Errorf("%w: offset %d", ErrNotSpanQuery, req.GetOffset())
	}
	if req.GetTimeRange().GetBegin() == nil || req.GetTimeRange().GetEnd() == nil {
		return nil, fmt.Errorf("%w: the time range is missing", ErrNotSpanQuery)
	}
	ids, err := pureTraceIDs(req.GetCriteria(), traceIDTagName, nil)
	if err != nil {
		return nil, err
	}
	if len(ids) != 1 {
		return nil, fmt.Errorf("%w: the criteria select %d trace IDs", ErrNotSpanQuery, len(ids))
	}
	spec := &SpanQuerySpec{
		TraceID:     ids[0],
		ExcludeSpan: req.GetExcludeSpan(),
		TimeRange:   timestamp.NewInclusiveTimeRange(req.GetTimeRange().GetBegin().AsTime(), req.GetTimeRange().GetEnd().AsTime()),
	}
	seen := make(map[string]struct{}, min(len(req.GetTagProjection()), len(tagTypes)))
	for _, name := range req.GetTagProjection() {
		if _, known := tagTypes[name]; !known {
			return nil, fmt.Errorf("%w: projected tag %q is not in the trace schema", ErrNotSpanQuery, name)
		}
		if name == traceIDTagName || name == spanIDTagName {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		spec.Tags = append(spec.Tags, name)
	}
	return spec, nil
}

// pureTraceIDs collects the trace IDs of a criteria made only of equality or single-value IN conditions on the trace ID
// tag, joined by AND. It returns the single ID they name, and an error for anything else, including a second distinct ID.
func pureTraceIDs(criteria *modelv1.Criteria, traceIDTagName string, ids []string) ([]string, error) {
	switch exp := criteria.GetExp().(type) {
	case *modelv1.Criteria_Condition:
		cond := exp.Condition
		if cond.GetName() != traceIDTagName {
			return nil, fmt.Errorf("%w: a filter on tag %q remains", ErrNotSpanQuery, cond.GetName())
		}
		var id string
		switch value := cond.GetValue().GetValue().(type) {
		case *modelv1.TagValue_Str:
			id = value.Str.GetValue()
		case *modelv1.TagValue_StrArray:
			if cond.GetOp() != modelv1.Condition_BINARY_OP_IN || len(value.StrArray.GetValue()) != 1 {
				return nil, fmt.Errorf("%w: the trace ID filter is not a single value", ErrNotSpanQuery)
			}
			id = value.StrArray.GetValue()[0]
		default:
			return nil, fmt.Errorf("%w: the trace ID filter has no string value", ErrNotSpanQuery)
		}
		if op := cond.GetOp(); op != modelv1.Condition_BINARY_OP_EQ && op != modelv1.Condition_BINARY_OP_IN {
			return nil, fmt.Errorf("%w: the trace ID filter operator is %s", ErrNotSpanQuery, op)
		}
		if id == "" {
			return nil, fmt.Errorf("%w: the trace ID is empty", ErrNotSpanQuery)
		}
		// A second distinct ID can never be served, so it is rejected at once instead of collected.
		if len(ids) > 0 && ids[0] != id {
			return nil, fmt.Errorf("%w: the criteria select more than one trace ID", ErrNotSpanQuery)
		}
		return append(ids[:0], id), nil
	case *modelv1.Criteria_Le:
		if exp.Le.GetOp() != modelv1.LogicalExpression_LOGICAL_OP_AND {
			return nil, fmt.Errorf("%w: only AND may join trace ID filters", ErrNotSpanQuery)
		}
		left, err := pureTraceIDs(exp.Le.GetLeft(), traceIDTagName, ids)
		if err != nil {
			return nil, err
		}
		return pureTraceIDs(exp.Le.GetRight(), traceIDTagName, left)
	default:
		return nil, fmt.Errorf("%w: the criteria are missing", ErrNotSpanQuery)
	}
}
