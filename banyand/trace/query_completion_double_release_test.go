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

// panicAfterReleaseSegment drops its reference and then panics, the first time it is released.
type panicAfterReleaseSegment struct {
	storage.Segment[*tsTable, option]
	releases *int
	tables   []*tsTable
}

func (s panicAfterReleaseSegment) Tables() ([]*tsTable, []storage.Cache) { return s.tables, nil }

func (s panicAfterReleaseSegment) DecRef() {
	*s.releases++
	if *s.releases == 1 {
		panic("panic after the reference is dropped")
	}
}

// A redundant candidate whose release panics after dropping its reference is not released again by the rollback.
func TestTraceCompletionRollbackDoesNotReleaseTwice(t *testing.T) {
	own := &tsTable{}
	redundant, other := 0, 0
	tsdb := stubTSDB{segments: []storage.Segment[*tsTable, option]{
		panicAfterReleaseSegment{tables: []*tsTable{own}, releases: &redundant},
		stubSegment{tables: []*tsTable{{}}, released: &other},
	}}
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)

	func() {
		defer func() { _ = recover() }()
		view, err := (&trace{}).pinTraceView(ctx, nil, []*tsTable{own}, tsdb, nil, timestamp.TimeRange{})
		if err == nil {
			view.release(ctx)
		}
	}()

	require.NotZero(t, redundant, "the failure is injected")
	assert.Equal(t, 1, redundant, "the redundant candidate is released exactly once")
	assert.Equal(t, 1, other, "the candidate after it is released exactly once")
	assert.Zero(t, lease.Used())
}
