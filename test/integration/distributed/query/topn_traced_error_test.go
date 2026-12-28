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

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

var _ = ginkgo.It("fails a TopN query of an unknown rule with or without tracing", func() {
	for _, traced := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := measurev1.NewMeasureServiceClient(connection).TopN(ctx, &measurev1.TopNRequest{
			Groups: []string{"sw_metric"}, Name: "unknown_rule", TopN: 1,
			Agg:            modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM,
			FieldValueSort: modelv1.Sort_SORT_DESC,
			TimeRange:      &modelv1.TimeRange{Begin: timestamppb.New(now.Add(-time.Hour)), End: timestamppb.New(now)},
			Trace:          traced,
		})
		cancel()
		gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("unknown_rule")), "traced: %v", traced)
	}
})
