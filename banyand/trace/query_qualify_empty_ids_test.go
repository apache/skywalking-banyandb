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

	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// No span can satisfy an empty set of span IDs, so nothing is read and nothing can fail.
func TestQualificationReadsNothingForNoSpanID(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.tr.l = logger.GetLogger("test-qualification-empty-ids")
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: fixture.boundary.Add(time.Hour)}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	filter := &failingAfter{err: errors.New("the filter cannot match an index row")}
	source, release := openCandidateSource(context.Background(), t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter}, 0, 1)
	defer release()
	_, found, err := qualification(t, source, []string{}, []string{"strTag"})(context.Background())
	require.NoError(t, err)
	require.False(t, found)
}
