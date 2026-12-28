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

package model

import (
	"context"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// TraceSpanQueryOptions selects the spans of exactly one trace to read incrementally.
type TraceSpanQueryOptions struct {
	TimeRange *timestamp.TimeRange
	Name      string
	TraceID   string
	// Tags are the projected tag names in the requested order. They never include the trace ID and span ID tags,
	// which a batch carries as span IDs.
	Tags []string
	// MaxBatchBytes and MaxBatchRows bound one batch; zero selects the default. A single span larger than MaxBatchBytes
	// still goes alone in a batch of its own, as a stored span is never split.
	MaxBatchBytes uint64
	MaxBatchRows  int
	// ExcludeSpan leaves the span bodies out; span IDs and projected tags are still returned.
	ExcludeSpan bool
}

// TraceSpanBatch is a bounded run of spans of the selected trace. The reader owns it until it calls Release.
type TraceSpanBatch struct {
	// Charge is the memory charged to the query for this batch. Release refunds it.
	Charge  *query.HeldCharge
	SpanIDs []string
	// Spans has one entry per span ID, or is nil when span bodies are excluded.
	Spans [][]byte
	// Columns[c][row] is the projected tag c of the span row, with an explicit null for a missing value.
	Columns [][]*modelv1.TagValue
}

// Release gives the batch's charge back. The batch must not be used afterwards.
func (b *TraceSpanBatch) Release() {
	if b == nil {
		return
	}
	b.Charge.Release()
	b.Charge = nil
	b.SpanIDs, b.Spans, b.Columns = nil, nil, nil
}

// TraceSpanEventKind tells the events of a TraceSpanStream apart.
type TraceSpanEventKind int

const (
	// TraceSpanEventBatch carries a batch of spans.
	TraceSpanEventBatch TraceSpanEventKind = iota + 1
	// TraceSpanEventEndTrace marks that no more spans follow. It is delivered exactly once, last.
	TraceSpanEventEndTrace
)

// TraceSpanEvent is one event of a TraceSpanStream.
type TraceSpanEvent struct {
	Batch *TraceSpanBatch
	Kind  TraceSpanEventKind
	// Spans and Batches count what the stream delivered, and are set on the end event.
	Spans   uint64
	Batches uint64
}

// TraceSpanStream reads the spans of one trace incrementally. It is not safe for concurrent use.
type TraceSpanStream interface {
	// Next returns the next event, blocking on storage reads. After the end event it returns io.EOF.
	// It fails with the error of the context or the storage, and an error is final.
	Next(ctx context.Context) (TraceSpanEvent, error)
	// Close releases the storage references and charges the stream still holds. It is idempotent.
	Close()
}
