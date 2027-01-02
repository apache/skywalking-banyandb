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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// failingReleaseSegment panics when it is released.
type failingReleaseSegment struct {
	storage.Segment[*tsTable, option]
	releases *int
	tables   []*tsTable
}

func (s failingReleaseSegment) Tables() ([]*tsTable, []storage.Cache) { return s.tables, nil }

func (s failingReleaseSegment) DecRef() {
	*s.releases++
	panic("cannot release the segment")
}

func pinRecovering(ctx context.Context, own *tsTable, tsdb stubTSDB) {
	defer func() { _ = recover() }()
	view, err := (&trace{}).pinTraceView(ctx, nil, []*tsTable{own}, tsdb, nil, timestamp.TimeRange{})
	if err == nil {
		view.release(ctx)
	}
}

// A rollback releases every selected candidate, also when the release of one of them panics.
func TestTraceCompletionRollbackReleasesEveryCandidate(t *testing.T) {
	t.Run("a refused reservation", func(t *testing.T) {
		var releases [3]int
		tsdb := stubTSDB{segments: []storage.Segment[*tsTable, option]{
			failingReleaseSegment{tables: []*tsTable{{}}, releases: &releases[0]},
			stubSegment{tables: []*tsTable{{}}, released: &releases[1]},
			stubSegment{tables: []*tsTable{{}}, released: &releases[2]},
		}}
		lease := &countingLease{limit: 0}
		ctx := query.WithBudgetLease(context.Background(), lease)

		pinRecovering(ctx, &tsTable{}, tsdb)

		require.Equal(t, 1, releases[0], "the failure is injected")
		assert.Equal(t, [3]int{1, 1, 1}, releases, "every candidate is released once")
		assert.Zero(t, lease.Used())
	})

	t.Run("a panic while the candidates are sorted out", func(t *testing.T) {
		var releases [3]int
		// The first candidate is kept, the second panics when asked for its tables, the third is not reached.
		tsdb := stubTSDB{segments: []storage.Segment[*tsTable, option]{
			failingReleaseSegment{tables: []*tsTable{{}}, releases: &releases[0]},
			stubSegment{released: &releases[1]},
			stubSegment{tables: []*tsTable{{}}, released: &releases[2]},
		}}
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)

		pinRecovering(ctx, &tsTable{}, tsdb)

		require.Equal(t, 1, releases[0], "the failure is injected")
		assert.Equal(t, [3]int{1, 1, 1}, releases, "every candidate is released once")
		assert.Zero(t, lease.Used())
	})
}
