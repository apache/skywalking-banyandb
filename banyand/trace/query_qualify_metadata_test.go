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

	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// wideMetadataPart builds an in-memory part, outside every table, whose one block of the trace has many tags.
func wideMetadataPart(at int64, tags int) *partWrapper {
	values := make([]*tagValue, tags)
	for i := range values {
		values[i] = &tagValue{tag: fmt.Sprintf("t%05d", i), valueType: pbv1.ValueTypeStr, value: []byte("v")}
	}
	mp := generateMemPart()
	mp.mustInitFromTraces(&traces{
		traceIDs: []string{"big"}, timestamps: []int64{at}, spanIDs: []string{"s"}, spans: [][]byte{[]byte("x")}, tags: [][]*tagValue{values},
	})
	mp.partMetadata.ID = 1 << 40
	return newPartWrapper(mp, openMemPart(mp))
}

// The walk materializes the metadata of every block of a candidate, with an entry for every tag of the part. The query budget
// has to pay for that, which is far more than the serialized size of the metadata, also when no block is decoded.
func TestQualificationReservesTheBlockMetadata(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	// The two maps of the block metadata take more than 1 MiB for this many tags; its serialized form takes about 200 KiB.
	wrapper := wideMetadataPart(at.UnixNano(), 20_000)
	defer wrapper.decRef()

	pull := func(limit uint64) (bool, error) {
		lease := &countingLease{limit: limit}
		ctx := query.WithBudgetLease(context.Background(), lease)
		source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
		pinned := source.snapshots
		// The source releases the snapshots it pinned, not the view of the test.
		defer func() {
			source.snapshots = pinned
			release()
		}()
		source.snapshots = []*snapshot{{parts: []*partWrapper{wrapper}, ref: 1}}
		_, found, err := qualification(t, source, nil, nil)(ctx)
		if err != nil {
			require.Zero(t, lease.Used())
		}
		return found, err
	}

	found, err := pull(1 << 20)
	// It is the reservation of the block metadata that does not fit, not one before it.
	require.ErrorContains(t, err, "reserve the metadata of 1 blocks")
	require.ErrorContains(t, err, "over the limit")
	require.False(t, found)
	// The same primary block is read when the lease holds its entries.
	found, err = pull(1 << 30)
	require.NoError(t, err)
	require.True(t, found)
}
