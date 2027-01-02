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

package sidx

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

// A query canceled while the filter reads one row does not filter the next one, and ends as canceled.
func TestQueryCursorStopsFilteringAfterCancellation(t *testing.T) {
	instance := createTestSIDX(t)
	defer closeSIDX(t, instance)
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a"), createTestWriteRequest(1, 2, "b")}, 44, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errFilter := errors.New("the filter failed on the next row")
	calls := 0
	req := createTestQueryRequest(1)
	req.TagFilter = &mockTagFilterMatcher{decoder: testTagValueDecoder, matchFunc: func([]*modelv1.Tag) (bool, error) {
		calls++
		if calls == 1 {
			cancel()
			return true, nil
		}
		return false, errFilter
	}}
	cursor := openTestCursor(ctx, req, instance)
	defer cursor.Close()
	cursor.ReportFilterErrors()
	_, ok, err := cursor.Next(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ok)
	require.Equal(t, 1, calls)
}
