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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// addRowWithIndexTags publishes a span of the trace and its timestamp index row with the given index tags, as one change.
func addRowWithIndexTags(t *testing.T, f *orderedFixture, traceID string, at time.Time, indexTags []sidx.Tag, columns ...*tagValue) {
	t.Helper()
	data := &traces{}
	appendSpan(data, traceID, traceID+"-a", at, columns...)
	addIndexRows(t, f, at, data, []sidx.WriteRequest{
		{Data: encodeTraceIDForTest(traceID), SeriesID: 1, Key: at.UnixNano(), Tags: indexTags},
	})
}

func addIndexRows(t *testing.T, f *orderedFixture, at time.Time, data *traces, rows []sidx.WriteRequest) {
	t.Helper()
	seg, err := f.tsdb.CreateSegmentIfNotExist(at)
	require.NoError(t, err)
	defer seg.DecRef()
	tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
	require.NoError(t, err)
	instance, err := tst.getOrCreateSidx(orderedTimestampIndex)
	require.NoError(t, err)
	segmentRange := seg.GetTimeRange()
	minTS, maxTS := segmentRange.Start.UnixNano(), segmentRange.End.UnixNano()
	indexPart, err := instance.ConvertToMemPart(rows, minTS, &minTS, &maxTS)
	require.NoError(t, err)
	tst.mustAddMemPart(memPartOfTraces(data), map[string]*sidx.MemPart{orderedTimestampIndex: indexPart})
}

// Rows written before a tag was added to the schema have no column for it. The existing query leaves them out and goes on,
// and so does the qualification.
func TestQualificationSkipsIndexRowsWithoutThePredicateTag(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	// The index logs ordinary matcher errors through the trace's logger.
	fixture.tr.l = logger.GetLogger("test-qualification-absent-tag")
	addRowWithIndexTags(t, fixture, "old", fixture.boundary.Add(time.Hour),
		[]sidx.Tag{{Name: "other", Value: []byte("x"), ValueType: pbv1.ValueTypeStr}})
	addRowWithIndexTags(t, fixture, "new", fixture.boundary.Add(25*time.Hour),
		[]sidx.Tag{{Name: "strTag", Value: []byte("error"), ValueType: pbv1.ValueTypeStr}}, strTagColumn([]byte("error")))
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(47*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	// An IN condition is not one the index skips blocks for, so the old rows reach the matcher.
	criteria := condition("strTag", modelv1.Condition_BINARY_OP_IN, strArrTagValue([]string{"error"}))
	require.Equal(t, []string{"new"}, qualify(t, fixture, criteria, nil, []string{"strTag"}, false, timeRange))
	requireReleased(t)
}
