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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// The rows a cursor holds take their keys, the headers of their payloads and the payloads, and all of it is charged.
func TestQueryCursorChargesTheRowsItMaterializes(t *testing.T) {
	instance := createTestSIDX(t)
	defer closeSIDX(t, instance)
	const rows = 4000
	reqs := make([]WriteRequest, 0, rows)
	for row := range rows {
		reqs = append(reqs, createTestWriteRequest(1, int64(row), fmt.Sprintf("%04d", row)))
	}
	writeTestData(t, instance, reqs, 44, 1)

	lease := &refundLease{}
	ctx := query.WithBudgetLease(context.Background(), lease)
	cursor := openTestCursor(ctx, createTestQueryRequest(1), instance)
	defer cursor.Close()
	_, ok, err := cursor.Next(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	// A row takes a key of 8 bytes, a slice header of 24 and a payload of 4.
	require.GreaterOrEqual(t, lease.Used(), uint64(rows*(8+24+4)))
}
