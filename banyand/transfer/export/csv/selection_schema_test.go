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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
)

// listedStreams is a schema whose list of streams differs from the one init saw.
type listedStreams struct {
	metadata.Repo
	list func([]*databasev1.Stream) []*databasev1.Stream
}

func (m listedStreams) StreamRegistry() schema.Stream {
	return listingStreams{Stream: m.Repo.StreamRegistry(), list: m.list}
}

type listingStreams struct {
	schema.Stream
	list func([]*databasev1.Stream) []*databasev1.Stream
}

func (s listingStreams) ListStream(ctx context.Context, opt schema.ListOpt) ([]*databasev1.Stream, error) {
	streams, err := s.Stream.ListStream(ctx, opt)
	if err != nil {
		return nil, err
	}
	clones := make([]*databasev1.Stream, len(streams))
	for i, st := range streams {
		clones[i] = proto.Clone(st).(*databasev1.Stream)
	}
	return s.list(clones), nil
}

// withEntity gives the stream name the entity tags.
func withEntity(name string, tags ...string) func([]*databasev1.Stream) []*databasev1.Stream {
	return func(streams []*databasev1.Stream) []*databasev1.Stream {
		for _, st := range streams {
			if st.GetMetadata().GetName() == name {
				st.Entity = &databasev1.Entity{TagNames: tags}
			}
		}
		return streams
	}
}

func TestNewMatcher_EntityTagWithoutAType(t *testing.T) {
	stream := logStream()
	stream.Entity.TagNames = []string{"node_id", "ghost"}
	_, err := newMatcher(logInit().GetSelection(), stream)
	require.ErrorContains(t, err, "entity tag ghost of stream log is not among the tags of the stream")
}

// A value that holds nothing has no type, so it fits no entity tag.
func TestNewMatcher_ValueWithoutAType(t *testing.T) {
	init := logInit()
	init.Selection.Tuples = []*transferv1.EntityTuple{tuple(StrTV("data-0"), &modelv1.TagValue{})}
	_, err := newMatcher(init.GetSelection(), logStream())
	require.ErrorContains(t, err, "value 1 of tuple 0 is a TAG_TYPE_UNSPECIFIED, entity tag level of stream log is a TAG_TYPE_INT")
}

func TestNewMatcher_BinaryAndTimestampEntity(t *testing.T) {
	stream := &databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: "blob", Group: "g"},
		TagFamilies: []*databasev1.TagFamilySpec{{Name: "searchable", Tags: []*databasev1.TagSpec{
			{Name: "key", Type: databasev1.TagType_TAG_TYPE_DATA_BINARY},
			{Name: "at", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
		}}},
		Entity: &databasev1.Entity{TagNames: []string{"key", "at"}},
	}
	key := func(b ...byte) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_BinaryData{BinaryData: b}}
	}
	at := func(sec int64) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(time.Unix(sec, 7))}}
	}
	sel := &transferv1.Selection{Begin: 100, End: 200, Group: "g", Stream: "blob", Tuples: []*transferv1.EntityTuple{tuple(key(1, 2), at(5))}}
	m, err := newMatcher(sel, stream)
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		values  []*modelv1.TagValue
		tuple   int
		matched bool
	}{
		{name: "the tuple", values: []*modelv1.TagValue{key(1, 2), at(5)}, matched: true},
		{name: "another key", values: []*modelv1.TagValue{key(1, 3), at(5)}, tuple: -1},
		{name: "another time", values: []*modelv1.TagValue{key(1, 2), at(6)}, tuple: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, matched, decidable := m.match(storedSeries(t, "blob", tc.values...), "blob", tc.values)
			require.Equal(t, tc.tuple, got)
			require.Equal(t, tc.matched, matched)
			require.True(t, decidable)
		})
	}
	// The types are held against the schema: a string is not a key.
	sel.Tuples = []*transferv1.EntityTuple{tuple(StrTV("1"), at(5))}
	_, err = newMatcher(sel, stream)
	require.ErrorContains(t, err, "value 0 of tuple 0 is a TAG_TYPE_STRING, entity tag key of stream blob is a TAG_TYPE_DATA_BINARY")
}
