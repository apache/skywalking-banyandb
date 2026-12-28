// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/stretchr/testify/require"

	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestSpanStreamRefundsBatchChargeWhenTagConversionPanics gives the stream a decoded block whose int tag value is too short to
// convert, so the conversion panics inside nextBatch, and checks that Close still refunds everything charged.
func TestSpanStreamRefundsBatchChargeWhenTagConversionPanics(t *testing.T) {
	lease := &spanTestLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	s := &spanStream{
		ctx:        ctx,
		opts:       model.TraceSpanQueryOptions{TraceID: "t", ExcludeSpan: true, Tags: []string{"n"}},
		schemaTags: map[string]pbv1.ValueType{"n": pbv1.ValueTypeInt64},
		decoded: &block{
			spanIDs: []string{"s1"},
			tags:    []tag{{name: "n", valueType: pbv1.ValueTypeInt64, values: [][]byte{{1, 2, 3}}}},
		},
	}
	_, err := s.Next(context.Background())
	require.Error(t, err)
	s.Close()
	require.Zero(t, lease.Used(), "the charge of the unfinished batch must be refunded")
}
