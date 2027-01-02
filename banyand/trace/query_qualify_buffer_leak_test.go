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

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// metadataPanicReader panics on the read of the given number.
type metadataPanicReader struct {
	fs.Reader
	reads  int
	failAt int
}

func (r *metadataPanicReader) Read(offset int64, buffer []byte) (int, error) {
	r.reads++
	if r.reads == r.failAt {
		panic("the storage reader failed")
	}
	return r.Reader.Read(offset, buffer)
}

// A panic while the metadata of a predicate tag is read, to size the decode or to decode, returns every pooled buffer.
func TestQualificationReleasesBuffersOnMetadataPanic(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	for _, tc := range []struct {
		name   string
		failAt int
	}{{name: "sizing read", failAt: 1}, {name: "decode read", failAt: 2}} {
		t.Run(tc.name, func(t *testing.T) {
			data := &traces{}
			appendSpan(data, "big", "span-0", at, strTagColumn([]byte("v")))
			mp := memPartOfTraces(data)
			mp.partMetadata.ID = 1 << 40
			wrapper := newPartWrapper(mp, openMemPart(mp))
			defer wrapper.decRef()
			wrapper.p.tagMetadata["strTag"] = &metadataPanicReader{Reader: wrapper.p.tagMetadata["strTag"], failAt: tc.failAt}

			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithBudgetLease(context.Background(), lease)
			source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
			pinned := source.snapshots
			// The source releases the snapshots it pinned, not the view of the test.
			defer func() {
				source.snapshots = pinned
				release()
			}()
			source.snapshots = []*snapshot{{parts: []*partWrapper{wrapper}, ref: 1}}
			buffers := pool.AllRefsCount()["trace-big-value"]
			_, found, err := qualification(t, source, []string{"span-0"}, []string{"strTag"})(ctx)
			require.ErrorContains(t, err, "the storage reader failed")
			require.False(t, found)
			require.Zero(t, lease.Used())
			require.Equal(t, buffers, pool.AllRefsCount()["trace-big-value"], "a pooled buffer was not returned")
		})
	}
}
