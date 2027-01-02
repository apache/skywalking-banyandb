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

// A null value of an analyzed tag fails the filter on its index row. The existing query leaves that block out and goes on,
// and so does the qualification.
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
	addRowWithIndexTags(t, fixture, "old", fixture.boundary.Add(time.Hour), []sidx.Tag{{Name: "strTag", ValueType: pbv1.ValueTypeStr}})
	addRowWithIndexTags(t, fixture, "new", fixture.boundary.Add(25*time.Hour),
		[]sidx.Tag{{Name: "strTag", Value: []byte("error"), ValueType: pbv1.ValueTypeStr}}, strTagColumn([]byte("error")))
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(47*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	criteria := condition("strTag", modelv1.Condition_BINARY_OP_MATCH, strTagValue("error"))
	require.Equal(t, []string{"new"}, qualify(t, fixture, criteria, nil, []string{"strTag"}, false, timeRange))
	requireReleased(t)
}
