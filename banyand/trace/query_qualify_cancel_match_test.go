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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// repro49Matcher cancels the query on the span tagged "cancel" and fails on the one tagged "fail".
type repro49Matcher struct {
	err    error
	cancel context.CancelFunc
	calls  int
}

func (m *repro49Matcher) Match(tags []*modelv1.Tag) (bool, error) {
	m.calls++
	for _, tag := range tags {
		switch tag.GetValue().GetStr().GetValue() {
		case "cancel":
			m.cancel()
			return false, nil
		case "fail":
			return false, m.err
		}
	}
	return true, nil
}

func (m *repro49Matcher) GetDecoder() model.TagValueDecoder { return mustDecodeTagValueAndArray }

// A query canceled during the match of one span does not match the next one.
func TestQualificationStopsMatchingAfterCancellation(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	data := &traces{}
	appendSpan(data, "big", "first", at, strTagColumn([]byte("cancel")))
	appendSpan(data, "big", "second", at, strTagColumn([]byte("fail")))
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: "big", tag: "x", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	matcher := &repro49Matcher{cancel: cancel, err: errors.New("the filter failed on the next span")}
	source, release := openCandidateSource(ctx, t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: matcher}, 0, 1)
	defer release()
	_, found, err := qualification(t, source, []string{"first", "second"}, []string{"strTag"})(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
	require.Equal(t, 2, matcher.calls, "the index row and the span whose match was canceled")
}
