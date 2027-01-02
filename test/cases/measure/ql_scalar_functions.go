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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package measure_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	g "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	liaisongrpc "github.com/apache/skywalking-banyandb/banyand/liaison/grpc"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	measuredata "github.com/apache/skywalking-banyandb/test/cases/measure/data"
)

func registerQLScalarFunctions(base *time.Time) {
	g.It("preserves raw timestamps alongside scalar fields", func() {
		verifyQLScalarProjection(base.UTC())
	})
	g.It("returns identical UTC minute buckets through native and local aggregation", func() {
		query := "SELECT DATE_TRUNC('minute', time, 'UTC') AS bucket, COUNT(v) AS samples" +
			scalarFixtureRange(*base, "a") + " GROUP BY host, 1"
		var width atomic.Value
		restore := liaisongrpc.SetNativeAggregateHooksForTest(liaisongrpc.NativeAggregateTestHooks{
			BeforeBranch: func(_ context.Context, _ int, request *measurev1.QueryRequest) error {
				width.Store(request.GetGroupBy().GetTimeBucket().GetWidth())
				return nil
			},
		})
		defer restore()
		native := verifyQLScalarBucket(query, *base, true)
		gm.Expect(width.Load()).To(gm.Equal("1m"))

		restoreLocal := liaisongrpc.SetNativeAggregateHooksForTest(liaisongrpc.NativeAggregateTestHooks{Disabled: true})
		defer restoreLocal()
		local := verifyQLScalarBucket(query, *base, false)
		gm.Expect(measuredata.CompareQLResult(local, native, true)).To(gm.Succeed())
	})
	g.It("keeps computed and lowered DISTINCT buckets in timestamp tags", func() {
		source := scalarFixtureRange(*base, "a") + " GROUP BY host, 1"
		zone, err := time.LoadLocation("Asia/Shanghai")
		gm.Expect(err).NotTo(gm.HaveOccurred())
		year, month, day := base.In(zone).Date()
		midnight := time.Date(year, month, day, 0, 0, 0, 0, zone)
		verifyQLScalarBucket("SELECT DISTINCT DATE_TRUNC('day', time, 'Asia/Shanghai') AS bucket, COUNT(v) AS samples"+source, midnight, false)
		verifyQLScalarBucket("SELECT DISTINCT DATE_TRUNC('minute', time) AS bucket, COUNT(v) AS samples"+source, *base, true)
	})
	g.It("rejects invalid scalar options before empty scans and accepts corrected bindings", func() {
		verifyQLScalarBindings(*base)
	})
}

func scalarFixtureRange(base time.Time, host string) string {
	return fmt.Sprintf(" FROM replicated_group.qlb_fixture WHERE host = '%s' AND time >= '%s' AND time < '%s'",
		host, base.UTC().Format(time.RFC3339Nano), base.Add(6*time.Second).UTC().Format(time.RFC3339Nano))
}

func verifyQLScalarProjection(base time.Time) {
	query := "SELECT ROUND(f) AS rounded, ABS(v - 10) AS distance, CONCAT(UPPER(host), '/', zone) AS label, " +
		"DATE_PART('second', time) AS seconds_part, TZ(time, 'UTC') AS stamp" + scalarFixtureRange(base, "c") + " ORDER BY time ASC"
	want := fmt.Sprintf(`dataPoints:
- timestamp: "%[1]s"
  fields:
  - {name: rounded, value: {float: {value: 3}}}
  - {name: distance, value: {int: {value: 4}}}
  - {name: label, value: {str: {value: "C/"}}}
  - {name: seconds_part, value: {int: {value: 4}}}
  - {name: stamp, value: {str: {value: "%[1]s"}}}
- timestamp: "%[2]s"
  fields:
  - {name: rounded, value: {float: {value: 4}}}
  - {name: distance, value: {"null": 0}}
  - {name: label, value: {str: {value: "C/"}}}
  - {name: seconds_part, value: {int: {value: 5}}}
  - {name: stamp, value: {str: {value: "%[2]s"}}}
`, base.Add(4*time.Second).Format(time.RFC3339Nano), base.Add(5*time.Second).Format(time.RFC3339Nano))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := measuredata.VerifyQL(ctx, SharedContext.Connection, query, []byte(want), true)
	gm.Expect(err).NotTo(gm.HaveOccurred())
}

func verifyQLScalarBucket(query string, bucket time.Time, native bool) *measurev1.QueryResponse {
	want := fmt.Sprintf(`dataPoints:
- tagFamilies:
  - name: __ql
    tags: [{key: bucket, value: {timestamp: "%s"}}]
  fields: [{name: samples, value: {int: {value: 2}}}]
`, bucket.UTC().Format(time.RFC3339Nano))
	beforeNative, beforeLocal := ql.NativeAggregateExecutionStats(), ql.AggregateExecutionStats()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := measuredata.VerifyQL(ctx, SharedContext.Connection, query, []byte(want), true)
	gm.Expect(err).NotTo(gm.HaveOccurred(), query)
	point := result.GetDataPoints()[0]
	gm.Expect(point.GetTimestamp()).To(gm.BeNil())
	gm.Expect(point.GetSid()).To(gm.BeZero())
	gm.Expect(point.GetVersion()).To(gm.BeZero())
	afterNative, afterLocal := ql.NativeAggregateExecutionStats(), ql.AggregateExecutionStats()
	if native {
		gm.Expect(afterNative.Executions - beforeNative.Executions).To(gm.Equal(uint64(1)))
		gm.Expect(afterNative.Branches - beforeNative.Branches).To(gm.Equal(uint64(1)))
		gm.Expect(afterLocal.Executions).To(gm.Equal(beforeLocal.Executions))
	} else {
		gm.Expect(afterNative.Executions).To(gm.Equal(beforeNative.Executions))
		gm.Expect(afterLocal.Executions - beforeLocal.Executions).To(gm.Equal(uint64(1)))
		gm.Expect(afterLocal.InputRows - beforeLocal.InputRows).To(gm.Equal(uint64(2)))
	}
	return result
}

func verifyQLScalarBindings(base time.Time) {
	instant := base.UTC().Format(time.RFC3339Nano)
	empty := fmt.Sprintf(" FROM replicated_group.qlb_fixture WHERE time >= '%[1]s' AND time < '%[1]s'", instant)
	for _, tc := range []struct {
		expr, invalid, valid, message string
	}{
		{"DATE_TRUNC(?, time)", `{"str":{"value":"century"}}`, `{"str":{"value":"day"}}`, "invalid unit"},
		{"DATE_PART(?, time)", `{"str":{"value":"timezone"}}`, `{"str":{"value":"hour"}}`, "invalid field"},
		{"TZ(time, ?)", `{"str":{"value":"Local"}}`, `{"str":{"value":"UTC"}}`, "invalid time zone"},
		{"ROUND(f, ?)", `{"int":{"value":"16"}}`, `{"int":{"value":"2"}}`, "digits must be between"},
		{"SUBSTR(host, 1, ?)", `{"int":{"value":"-1"}}`, `{"int":{"value":"1"}}`, "length must not be negative"},
	} {
		query := "SELECT " + tc.expr + " AS result" + empty + "\n#!params: ["
		verifyQLScalarRebind(query+tc.valid+"]", query+tc.invalid+"]", tc.message)
	}
}

func verifyQLScalarRebind(valid, invalid, message string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	before := vmeasure.BatchExecutionStats().NativeLeafCalls
	_, err := measuredata.VerifyQL(ctx, SharedContext.Connection, valid, []byte("{}"), true)
	gm.Expect(err).NotTo(gm.HaveOccurred(), valid)
	gm.Expect(measuredata.VerifyQLError(ctx, SharedContext.Connection, invalid, codes.InvalidArgument, message)).To(gm.Succeed(), invalid)
	_, err = measuredata.VerifyQL(ctx, SharedContext.Connection, valid, []byte("{}"), true)
	gm.Expect(err).NotTo(gm.HaveOccurred(), valid)
	gm.Expect(vmeasure.BatchExecutionStats().NativeLeafCalls).To(gm.Equal(before), invalid)
}
