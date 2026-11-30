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

package measure_test

import (
	"context"
	"fmt"
	"time"

	g "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/timestamppb"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/test/cases/measure/qlgen"
)

// RegisterMeasureIntervalTable checks interval boundaries across native and QL APIs.
func RegisterMeasureIntervalTable() bool {
	return g.Describe("measure query interval boundaries", g.Label("measure-interval"), func() {
		for _, tc := range []struct {
			name, interval string
			width          time.Duration
		}{
			{name: "minute", interval: "1m", width: time.Minute},
			{name: "hour", interval: "1h", width: time.Hour},
			{name: "day", interval: "1d", width: 24 * time.Hour},
		} {
			g.It("retains the first "+tc.name+" bucket in native and QL queries", func() {
				ctx, cancel := context.WithTimeout(context.Background(), flags.EventuallyTimeout)
				defer cancel()
				day := SharedContext.BaseTime.UTC().Add(-24 * time.Hour).Truncate(24 * time.Hour)
				createdAt := day.Add(10*time.Hour + 5*time.Minute + 30*time.Second)
				firstBucket := createdAt.Truncate(tc.width)
				entity := qlgen.FixtureSchema()
				entity.Metadata.Name = "query_interval_" + tc.name
				entity.Interval = tc.interval
				entity.CreatedAt = timestamppb.New(createdAt)
				registry := databasev1.NewMeasureRegistryServiceClient(SharedContext.Connection)
				_, createErr := registry.Create(ctx, &databasev1.MeasureRegistryServiceCreateRequest{Measure: entity})
				gm.Expect(createErr).NotTo(gm.HaveOccurred())
				registered, getErr := registry.Get(ctx, &databasev1.MeasureRegistryServiceGetRequest{Metadata: entity.Metadata})
				gm.Expect(getErr).NotTo(gm.HaveOccurred())
				writes := qlgen.FixtureWrites(firstBucket)[:2]
				for index, row := range writes {
					row.Metadata = registered.GetMeasure().GetMetadata()
					row.DataPoint.Timestamp = timestamppb.New(firstBucket.Add(time.Duration(index-1) * tc.width))
				}
				gm.Eventually(func(inner gm.Gomega) {
					inner.Expect(writeGeneratedQLFixture(ctx, SharedContext.Connection, writes)).To(gm.Succeed())
				}, flags.EventuallyTimeout, 100*time.Millisecond).Should(gm.Succeed())
				client := measurev1.NewMeasureServiceClient(SharedContext.Connection)
				for _, gated := range []bool{false, true} {
					var revisions map[string]int64
					if gated {
						revisions = map[string]int64{entity.Metadata.Group: registered.GetMeasure().GetMetadata().GetModRevision()}
					}
					gm.Eventually(func(inner gm.Gomega) {
						response, queryErr := client.Query(ctx, &measurev1.QueryRequest{
							Groups: []string{entity.Metadata.Group}, Name: entity.Metadata.Name, GroupModRevisions: revisions,
							TimeRange:       &modelv1.TimeRange{Begin: timestamppb.New(createdAt.Add(time.Second)), End: timestamppb.New(createdAt.Add(2 * time.Second))},
							FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"v"}},
						})
						inner.Expect(queryErr).NotTo(gm.HaveOccurred())
						inner.Expect(response.GetDataPoints()).To(gm.HaveLen(1))
						inner.Expect(response.GetDataPoints()[0].GetTimestamp().AsTime()).To(gm.Equal(firstBucket))
						if gated {
							inner.Expect(response.GetGroupStatuses()[entity.Metadata.Group]).To(gm.Equal(modelv1.Status_STATUS_SUCCEED))
						}
					}, flags.EventuallyTimeout, 100*time.Millisecond).Should(gm.Succeed())
				}
				qlClient := bydbqlv1.NewBydbQLServiceClient(SharedContext.Connection)
				gm.Eventually(func(inner gm.Gomega) {
					response, queryErr := qlClient.Query(ctx, &bydbqlv1.QueryRequest{
						Query: fmt.Sprintf("SELECT v FROM %s.%s WHERE time >= ? AND time <= ?", entity.Metadata.Group, entity.Metadata.Name),
						Params: []*modelv1.TagValue{
							{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(firstBucket.Add(-tc.width))}},
							{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(createdAt.Add(2 * time.Second))}},
						},
					})
					inner.Expect(queryErr).NotTo(gm.HaveOccurred())
					inner.Expect(response.GetMeasureResult().GetDataPoints()).To(gm.HaveLen(1))
					inner.Expect(response.GetMeasureResult().GetDataPoints()[0].GetTimestamp().AsTime()).To(gm.Equal(firstBucket))
				}, flags.EventuallyTimeout, 100*time.Millisecond).Should(gm.Succeed())
				strict, strictErr := qlClient.Query(ctx, &bydbqlv1.QueryRequest{
					Query: fmt.Sprintf("SELECT v FROM %s.%s WHERE time > ? AND time <= ?", entity.Metadata.Group, entity.Metadata.Name),
					Params: []*modelv1.TagValue{
						{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(firstBucket)}},
						{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(createdAt.Add(2 * time.Second))}},
					},
				})
				gm.Expect(strictErr).NotTo(gm.HaveOccurred())
				gm.Expect(strict.GetMeasureResult().GetDataPoints()).To(gm.BeEmpty())
			})
		}
	})
}
