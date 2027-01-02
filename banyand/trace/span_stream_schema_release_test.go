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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func TestSpanStreamCloseReleasesOwnedSchemaMap(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: fixture.boundary.Add(time.Hour)}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	const extraTags = 1024
	for i := range extraTags {
		fixture.tr.schema.Tags = append(fixture.tr.schema.Tags,
			&databasev1.TraceTagSpec{Name: fmt.Sprintf("wide-%05d", i), Type: databasev1.TagType_TAG_TYPE_STRING})
	}

	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	handle, err := fixture.tr.QuerySpans(ctx, model.TraceSpanQueryOptions{TraceID: "big", TimeRange: &timeRange})
	require.NoError(t, err)
	defer handle.Close()
	stream, ok := handle.(*spanStream)
	require.True(t, ok)
	require.GreaterOrEqual(t, len(stream.schemaTags), extraTags)
	require.GreaterOrEqual(t, lease.Used(), uint64(extraTags*spanStreamSchemaTagBytes))

	handle.Close()
	require.Zero(t, lease.Used())
	require.True(t, stream.schemaTags == nil, "closed stream retains its schema map after refunding its charge (%d entries)", len(stream.schemaTags))
}
