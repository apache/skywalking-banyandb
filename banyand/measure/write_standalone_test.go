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

package measure

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// closedSegment reports the closed state a shutdown leaves behind: the write
// still holds the segment, but its series index is gone.
type closedSegment struct {
	storage.Segment[*tsTable, option]
}

func (closedSegment) IndexDB() storage.IndexDB { return nil }

func (closedSegment) GetTimeRange() (tr timestamp.TimeRange) { return tr }

// TestSegmentIndexDBClosedReturnsError pins that a measure write whose segment
// was closed under it fails with storage.ErrSegmentClosed instead of
// dereferencing a nil series index.
func TestSegmentIndexDBClosedReturnsError(t *testing.T) {
	var indexDB storage.IndexDB
	var err error
	require.NotPanics(t, func() {
		indexDB, err = storage.SegmentIndexDB(closedSegment{})
	})
	require.ErrorIs(t, err, storage.ErrSegmentClosed)
	require.Nil(t, indexDB)
}
