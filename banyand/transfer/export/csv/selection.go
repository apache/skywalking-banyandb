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

package csv

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

// selective reports whether init carries a selection or a limit.
func selective(init *transferv1.ExportRequest_Init) bool {
	return init.GetSelection() != nil || init.MaxRows != nil || init.MaxTotalBytes != nil
}

// CheckSelection refuses with InvalidArgument a selection or a limit of init that a node cannot
// apply, so that a ready frame confirming them is a promise it can keep. An init without them
// passes.
func CheckSelection(ctx context.Context, meta metadata.Repo, init *transferv1.ExportRequest_Init) error {
	if !selective(init) {
		return nil
	}
	if init.GetFormat() != transferv1.Format_FORMAT_CSV {
		return status.Errorf(codes.InvalidArgument, "a selection or a limit needs the CSV format, got %s", init.GetFormat())
	}
	if init.MaxTotalBytes != nil && init.GetCompress() == transferv1.Compress_COMPRESS_GZIP {
		return status.Error(codes.InvalidArgument, "max_total_bytes needs uncompressed files: the size of a gzip file is not known before it is finished")
	}
	sel := init.GetSelection()
	if sel == nil {
		return nil
	}
	stream, err := meta.StreamRegistry().GetStream(ctx, &commonv1.Metadata{Group: sel.GetGroup(), Name: sel.GetStream()})
	if errors.Is(err, schema.ErrGRPCResourceNotFound) || status.Code(err) == codes.NotFound {
		// Not NotFound: a client takes that for a liaison that cannot see the node.
		return status.Errorf(codes.InvalidArgument, "the selected stream %s/%s does not exist", sel.GetGroup(), sel.GetStream())
	}
	if err != nil {
		return status.Errorf(codes.Internal, "get the selected stream %s/%s: %v", sel.GetGroup(), sel.GetStream(), err)
	}
	if _, err = newMatcher(sel, stream); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return nil
}

// checkUnit refuses a unit the selection and the limits of the stream do not cover.
func (s *streamSettings) checkUnit(catalog commonv1.Catalog, group string) error {
	if !s.selective {
		return nil
	}
	if catalog != commonv1.Catalog_CATALOG_STREAM {
		return status.Errorf(codes.InvalidArgument, "a selection or a limit covers stream units only, got a unit of %s", catalog)
	}
	if s.selection != nil && group != s.selection.GetGroup() {
		return status.Errorf(codes.InvalidArgument, "the selection is for group %s, got a unit of group %s", s.selection.GetGroup(), group)
	}
	return nil
}

// matcher finds the tuple of the selection a row belongs to. A nil matcher selects every row.
type matcher struct {
	// tuples maps the stored form of a series (its subject and entity values) to the index of
	// its tuple.
	tuples    map[string]int
	stream    string
	begin     int64
	end       int64
	entityLen int
}

// matcherFor returns the matcher of the selection for the streams of its group, nil without a
// selection. A stream that left the schema since init fails the unit: its rows could no longer be
// told from rows that do not match.
func (s *streamSettings) matcherFor(streams []*databasev1.Stream) (*matcher, error) {
	if s.selection == nil {
		return nil, nil
	}
	i := slices.IndexFunc(streams, func(st *databasev1.Stream) bool { return st.GetMetadata().GetName() == s.selection.GetStream() })
	if i < 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "the selected stream %s/%s is no longer in the schema registry",
			s.selection.GetGroup(), s.selection.GetStream())
	}
	m, err := newMatcher(s.selection, streams[i])
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "the schema changed since the export stream was opened: %v", err)
	}
	return m, nil
}

// newMatcher checks the selection against the entity of its stream.
func newMatcher(sel *transferv1.Selection, stream *databasev1.Stream) (*matcher, error) {
	if sel.GetBegin() >= sel.GetEnd() {
		return nil, fmt.Errorf("the selection begins at %d, not before its end %d", sel.GetBegin(), sel.GetEnd())
	}
	name, types := sel.GetStream(), entityTypes(stream)
	for j, entityType := range types {
		// Such a tag has no type to hold a value against, so no value of a tuple could be checked.
		if entityType == databasev1.TagType_TAG_TYPE_UNSPECIFIED {
			return nil, fmt.Errorf("entity tag %s of stream %s is not among the tags of the stream", stream.GetEntity().GetTagNames()[j], name)
		}
	}
	m := &matcher{
		tuples: make(map[string]int, len(sel.GetTuples())),
		stream: name, begin: sel.GetBegin(), end: sel.GetEnd(), entityLen: len(types),
	}
	for i, tuple := range sel.GetTuples() {
		values := tuple.GetValues()
		if len(values) != len(types) {
			return nil, fmt.Errorf("tuple %d has %d values, the entity of stream %s has %d", i, len(values), name, len(types))
		}
		for j, v := range values {
			if got := tagTypeOf(v); got != types[j] {
				return nil, fmt.Errorf("value %d of tuple %d is a %s, entity tag %s of stream %s is a %s",
					j, i, got, stream.GetEntity().GetTagNames()[j], name, types[j])
			}
		}
		// The stored form rather than the decoded values: an empty string decodes as null.
		series := pbv1.Series{Subject: name, EntityValues: values}
		if err := series.Marshal(); err != nil {
			return nil, fmt.Errorf("tuple %d: %w", i, err)
		}
		if other, dup := m.tuples[string(series.Buffer)]; dup {
			return nil, fmt.Errorf("tuples %d and %d are the same", other, i)
		}
		m.tuples[string(series.Buffer)] = i
	}
	return m, nil
}

// inRange reports whether a row of time ts lies in the time range.
func (m *matcher) inRange(ts int64) bool {
	return m == nil || ts >= m.begin && ts < m.end
}

// match returns the index of the tuple of a row from its stored series and what that decodes
// to. decidable is false for a row of the selected stream whose entity does not fit the schema:
// it might have matched.
func (m *matcher) match(series []byte, subject string, values []*modelv1.TagValue) (tuple int, matched, decidable bool) {
	if m == nil {
		return -1, true, true
	}
	if i, ok := m.tuples[string(series)]; ok {
		return i, true, true
	}
	return -1, false, subject != m.stream || len(values) == m.entityLen
}

// entityTypes lists the types of the entity tags of a stream, in entity order.
func entityTypes(stream *databasev1.Stream) []databasev1.TagType {
	out := make([]databasev1.TagType, len(stream.GetEntity().GetTagNames()))
	for i, name := range stream.GetEntity().GetTagNames() {
		for _, family := range stream.GetTagFamilies() {
			for _, tag := range family.GetTags() {
				if tag.GetName() == name {
					out[i] = tag.GetType()
				}
			}
		}
	}
	return out
}

// tagTypeOf is the tag type of a value an entity can hold, TAG_TYPE_UNSPECIFIED for any other.
func tagTypeOf(v *modelv1.TagValue) databasev1.TagType {
	switch v.GetValue().(type) {
	case *modelv1.TagValue_Str:
		return databasev1.TagType_TAG_TYPE_STRING
	case *modelv1.TagValue_Int:
		return databasev1.TagType_TAG_TYPE_INT
	case *modelv1.TagValue_BinaryData:
		return databasev1.TagType_TAG_TYPE_DATA_BINARY
	case *modelv1.TagValue_Timestamp:
		return databasev1.TagType_TAG_TYPE_TIMESTAMP
	default:
		return databasev1.TagType_TAG_TYPE_UNSPECIFIED
	}
}

// budget is what is left of the limits of one Export stream, over all its units.
type budget struct {
	rows  uint64
	bytes uint64
	// spent is the limit that refused a row; no later row is let through, even one that would
	// fit, so that what is written is a prefix of the matching rows in reading order.
	spent transferv1.Limit
}

// newBudget returns the limits of init; an absent limit is one that is never reached.
func newBudget(init *transferv1.ExportRequest_Init) *budget {
	b := &budget{rows: math.MaxUint64, bytes: math.MaxUint64}
	if init.MaxRows != nil {
		b.rows = init.GetMaxRows()
	}
	if init.MaxTotalBytes != nil {
		b.bytes = init.GetMaxTotalBytes()
	}
	return b
}

// take takes one row that adds size bytes. It returns the limit that refuses the row, or
// LIMIT_UNSPECIFIED when the row was taken. Rows are checked first.
func (b *budget) take(size uint64) transferv1.Limit {
	switch {
	case b.spent != transferv1.Limit_LIMIT_UNSPECIFIED:
	case b.rows == 0:
		b.spent = transferv1.Limit_LIMIT_ROWS
	case size > b.bytes:
		b.spent = transferv1.Limit_LIMIT_BYTES
	default:
		b.rows--
		b.bytes -= size
	}
	return b.spent
}
