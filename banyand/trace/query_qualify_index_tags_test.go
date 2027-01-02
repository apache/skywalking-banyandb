// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package trace

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// repro57Matcher remembers which tags it was given.
type repro57Matcher struct {
	keys map[string]int
}

func (m *repro57Matcher) Match(tags []*modelv1.Tag) (bool, error) {
	for _, tag := range tags {
		m.keys[tag.GetKey()]++
	}
	return true, nil
}

func (m *repro57Matcher) GetDecoder() model.TagValueDecoder { return mustDecodeTagValueAndArray }

// Qualification returns no tags, so it loads from the index only what the predicate reads, not the response projection.
func TestQualificationLoadsOnlyThePredicateIndexTags(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	addRowWithIndexTags(t, fixture, "big", fixture.boundary.Add(time.Hour), []sidx.Tag{
		{Name: "strTag", Value: []byte("v"), ValueType: pbv1.ValueTypeStr},
		{Name: "duration", Value: convert.Int64ToBytes(5), ValueType: pbv1.ValueTypeInt64},
	}, strTagColumn([]byte("v")))
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	matcher := &repro57Matcher{keys: make(map[string]int)}
	options := fixture.options(orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: matcher})
	options.TagProjection = &model.TagProjection{Names: []string{"strTag", "duration"}}
	source, release := qualificationSource(context.Background(), t, fixture, options)
	defer release()
	_, found, err := qualification(t, source, nil, []string{"strTag"})(context.Background())
	require.NoError(t, err)
	require.True(t, found)
	require.Positive(t, matcher.keys["strTag"])
	require.Zero(t, matcher.keys["duration"], "a response-only tag was loaded to qualify the trace")
}
