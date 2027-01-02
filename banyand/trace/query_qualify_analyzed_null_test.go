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

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// A null analyzed value must not discard matches elsewhere in the same index block.
func TestQualificationGoesOnAfterANullAnalyzedIndexTag(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	// The index logs ordinary matcher errors through the trace's logger.
	fixture.tr.l = logger.GetLogger("test-qualification-analyzed-null")
	fixture.tr.OnIndexUpdate([]*databasev1.IndexRule{
		{Metadata: &commonv1.Metadata{Name: orderedTimestampIndex}, Tags: []string{"timestamp"}},
		{Metadata: &commonv1.Metadata{Name: orderedDurationIndex}, Tags: []string{"duration"}},
		{Metadata: &commonv1.Metadata{Name: "strTag"}, Tags: []string{"strTag"}, Analyzer: index.AnalyzerSimple},
	})
	at := fixture.boundary.Add(time.Hour)
	later := at.Add(time.Minute)
	data := &traces{}
	appendSpan(data, "old", "old-a", at)
	appendSpan(data, "new", "new-a", later, strTagColumn([]byte("error")))
	addIndexRows(t, fixture, at, data, []sidx.WriteRequest{
		{
			Data: encodeTraceIDForTest("old"), SeriesID: 1, Key: at.UnixNano(),
			Tags: []sidx.Tag{{Name: "strTag", ValueType: pbv1.ValueTypeStr}},
		},
		{
			Data: encodeTraceIDForTest("new"), SeriesID: 1, Key: later.UnixNano(),
			Tags: []sidx.Tag{{Name: "strTag", Value: []byte("error"), ValueType: pbv1.ValueTypeStr}},
		},
	})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(47*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	criteria := condition("strTag", modelv1.Condition_BINARY_OP_MATCH, strTagValue("error"))
	for _, desc := range []bool{false, true} {
		require.Equal(t, []string{"new"}, qualify(t, fixture, criteria, nil, []string{"strTag"}, desc, timeRange))
	}
	requireReleased(t)
}
