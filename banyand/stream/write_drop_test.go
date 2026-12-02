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

package stream

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
)

const (
	heldGroup     = "default"
	knownStream   = "sw"
	unknownStream = "not_registered"
	unheldGroup   = "any-name-a-writer-sends"
)

// dropRepository holds heldGroup and knownStream in it. A dropped row never reaches the
// group's storage, so the group supplies none.
type dropRepository struct{ resourceSchema.Repository }

func (dropRepository) LoadGroup(name string) (resourceSchema.Group, bool) {
	return nil, name == heldGroup
}

func (dropRepository) LoadResource(metadata *commonv1.Metadata) (resourceSchema.Resource, bool) {
	if metadata.GetGroup() != heldGroup || metadata.GetName() != knownStream {
		return nil, false
	}
	return streamResource{s: &stream{schema: &databasev1.Stream{
		Metadata:    metadata,
		TagFamilies: []*databasev1.TagFamilySpec{{Name: "searchable", Tags: []*databasev1.TagSpec{{Name: "id", Type: databasev1.TagType_TAG_TYPE_STRING}}}},
	}}}, true
}

type streamResource struct {
	resourceSchema.Resource
	s *stream
}

func (r streamResource) Delegated() resourceSchema.IndexListener { return r.s }

func streamWrite(group, name string, ts time.Time) *streamv1.InternalWriteRequest {
	return &streamv1.InternalWriteRequest{Request: &streamv1.WriteRequest{
		Metadata: &commonv1.Metadata{Group: group, Name: name},
		Element:  &streamv1.ElementValue{ElementId: "e1", Timestamp: timestamppb.New(ts)},
	}}
}

// A stream checks the schema after selecting a table. A refused row must preserve
// every column and index document of rows already in that table.
func TestProcessElementsTagsTheRowsItCannotStore(t *testing.T) {
	ts := time.Unix(1_800_000_000, 0)
	for _, c := range []struct {
		repository  resourceSchema.Repository
		name        string
		stream      string
		message     string
		tagFamilies []*modelv1.TagFamilyForWrite
	}{
		{
			name: "schema_not_found", stream: unknownStream, repository: dropRepository{},
			message: "cannot find stream definition",
		},
		{
			name: "no_tag_family", stream: knownStream, repository: dropRepository{},
			message: "has no tag family",
		},
		{
			name: "too_many_tag_families", stream: knownStream, repository: dropRepository{},
			tagFamilies: []*modelv1.TagFamilyForWrite{{}, {}},
			message:     "has more tag families",
		},
		{
			name: "inconsistent_index_schema", stream: knownStream, repository: inconsistentIndexRepository{},
			tagFamilies: []*modelv1.TagFamilyForWrite{{}},
			message:     "metadata crashed, tag family rule length 0, tag family length 1",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			repo := &schemaRepo{Repository: c.repository}
			stored := elements{
				timestamps:  []int64{ts.UnixNano()},
				elementIDs:  []uint64{1},
				seriesIDs:   []common.SeriesID{1},
				tagFamilies: [][]tagValues{{{tag: "stored"}}},
			}
			es := stored
			storedDocs := index.Documents{{DocID: 1, Timestamp: ts.UnixNano()}}
			docs := storedDocs
			storedSeries := seriesDoc{
				docs:        index.Documents{{DocID: 1}},
				docIDsAdded: map[uint64]struct{}{1: {}},
			}
			series := storedSeries
			writeEvent := streamWrite(heldGroup, c.stream, ts.Add(time.Millisecond))
			writeEvent.Request.Element.TagFamilies = c.tagFamilies
			err := processElements(repo, &es, writeEvent, ts.Add(time.Millisecond).UnixNano(), &docs, &series, writeEvent.Request.Metadata, nil)
			require.ErrorContains(t, err, c.message)
			require.Equal(t, stored, es)
			require.Equal(t, storedDocs, docs)
			require.Equal(t, storedSeries.docs, series.docs)
			require.Equal(t, map[uint64]struct{}{1: {}}, series.docIDsAdded)
		})
	}
}

// inconsistentIndexRepository reaches the refusal after series construction.
// Its stream defines a tag family but its index schema has no matching locator.
type inconsistentIndexRepository struct{ dropRepository }

func (r inconsistentIndexRepository) LoadResource(metadata *commonv1.Metadata) (resourceSchema.Resource, bool) {
	resource, ok := r.dropRepository.LoadResource(metadata)
	if ok {
		resource.Delegated().(*stream).indexSchema.Store(indexSchema{})
	}
	return resource, ok
}
