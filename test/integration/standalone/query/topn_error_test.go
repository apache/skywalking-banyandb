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

package query

import (
	"context"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/timestamppb"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

var _ = ginkgo.Describe("A failed TopN query", func() {
	expectError := func(name string, sort modelv1.Sort, want string) {
		for _, traced := range []bool{false, true} {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := measurev1.NewMeasureServiceClient(connection).TopN(ctx, &measurev1.TopNRequest{
				Groups: []string{"sw_metric"}, Name: name, TopN: 3, FieldValueSort: sort,
				Agg:       modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM,
				TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(result.now.Add(-time.Hour)), End: timestamppb.New(result.now)},
				Trace:     traced,
			})
			cancel()
			gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring(want)), "traced: %v", traced)
		}
	}

	ginkgo.It("reports an unknown rule", func() {
		expectError("unknown_rule", modelv1.Sort_SORT_DESC, "unknown_rule")
	})

	ginkgo.It("reports a missing sort direction", func() {
		expectError("topn_agg_test", modelv1.Sort_SORT_UNSPECIFIED, "unspecified requested sort direction")

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := bydbqlv1.NewBydbQLServiceClient(connection).Query(ctx, &bydbqlv1.QueryRequest{
			Query: "SHOW TOP 3 FROM MEASURE topn_agg_test IN sw_metric TIME > '-15m' AGGREGATE BY SUM",
		})
		gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("unspecified requested sort direction")))
	})
})
