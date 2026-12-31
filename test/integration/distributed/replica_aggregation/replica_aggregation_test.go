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

// Package replica_aggregation_test verifies measure aggregates on a cluster whose data nodes hold different shards.
package replica_aggregation_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	g "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	integration_distributed "github.com/apache/skywalking-banyandb/test/integration/distributed"
)

const (
	dataNodes   = 4
	entities    = 40
	measureName = "m"
)

// groups holds the groups by their number of replicas.
var groups = []string{"replicas_0", "replicas_1"}

var indexMeasures = []string{"indexed", "indexed_key"}

func TestReplicaAggregation(t *testing.T) {
	gm.RegisterFailHandler(g.Fail)
	g.RunSpecs(t, "Distributed Replica Aggregation Suite", g.Label(integration_distributed.Labels...))
}

var (
	conn *grpc.ClientConn
	base time.Time
)

var _ = g.BeforeSuite(func() {
	gm.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gm.Succeed())
	dir, releaseSpace, err := test.NewSpace()
	gm.Expect(err).NotTo(gm.HaveOccurred())
	g.DeferCleanup(releaseSpace)
	config := setup.PropertyClusterConfig(setup.NewDiscoveryFileWriter(dir))
	for range dataNodes {
		g.DeferCleanup(setup.DataNode(config))
	}
	setup.PreloadSchemaViaProperty(config, createSchema)
	config.AddLoadedKinds(schema.KindMeasure)
	liaisonAddr, closeLiaison := setup.LiaisonNode(config)
	g.DeferCleanup(closeLiaison)
	conn, err = grpchelper.Conn(liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	gm.Expect(err).NotTo(gm.HaveOccurred())
	g.DeferCleanup(conn.Close)
	gm.Eventually(func(innerGm gm.Gomega) {
		state, stateErr := databasev1.NewClusterStateServiceClient(conn).GetClusterState(context.Background(), &databasev1.GetClusterStateRequest{})
		innerGm.Expect(stateErr).NotTo(gm.HaveOccurred())
		innerGm.Expect(state.GetRouteTables()["tire2"].GetActive()).To(gm.HaveLen(dataNodes))
	}, flags.EventuallyTimeout).Should(gm.Succeed())
	base = timestamp.NowMilli().Truncate(time.Minute).Add(-10 * time.Minute)
	for _, group := range groups {
		write(group, measureName)
		for _, name := range indexMeasures {
			write(group, name)
		}
	}
})

func createSchema(ctx context.Context, registry schema.Registry) error {
	for replicas, group := range groups {
		if _, err := registry.CreateGroup(ctx, &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: group},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum: dataNodes, Replicas: uint32(replicas),
				SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7},
			},
		}); err != nil {
			return err
		}
		if _, err := registry.CreateMeasure(ctx, &databasev1.Measure{
			Metadata: &commonv1.Metadata{Name: measureName, Group: group},
			Entity:   &databasev1.Entity{TagNames: []string{"entity_id"}},
			Interval: "1m",
			TagFamilies: []*databasev1.TagFamilySpec{{Name: "default", Tags: []*databasev1.TagSpec{
				{Name: "entity_id", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "svc", Type: databasev1.TagType_TAG_TYPE_STRING},
			}}},
			Fields: []*databasev1.FieldSpec{{
				Name: "value", FieldType: databasev1.FieldType_FIELD_TYPE_INT,
				EncodingMethod:    databasev1.EncodingMethod_ENCODING_METHOD_GORILLA,
				CompressionMethod: databasev1.CompressionMethod_COMPRESSION_METHOD_ZSTD,
			}},
		}); err != nil {
			return err
		}
		for _, name := range indexMeasures {
			m := &databasev1.Measure{
				Metadata: &commonv1.Metadata{Name: name, Group: group},
				Entity:   &databasev1.Entity{TagNames: []string{"entity_id", "svc"}},
				Interval: "1m", IndexMode: true,
				TagFamilies: []*databasev1.TagFamilySpec{{Name: "default", Tags: []*databasev1.TagSpec{
					{Name: "entity_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "svc", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "value", Type: databasev1.TagType_TAG_TYPE_INT},
				}}},
			}
			if name == "indexed_key" {
				m.ShardingKey = &databasev1.ShardingKey{TagNames: []string{"entity_id"}}
			}
			if _, err := registry.CreateMeasure(ctx, m); err != nil {
				return err
			}
		}
	}
	return nil
}

// write stores one point per entity, with the values 1 to entities.
func write(group, name string) {
	stream, err := measurev1.NewMeasureServiceClient(conn).Write(context.Background())
	gm.Expect(err).NotTo(gm.HaveOccurred())
	strTag := func(value string) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: value}}}
	}
	for i := 1; i <= entities; i++ {
		family := &modelv1.TagFamilyForWrite{Tags: []*modelv1.TagValue{strTag(fmt.Sprintf("entity-%d", i)), strTag("svc")}}
		point := &measurev1.DataPointValue{
			Timestamp:   timestamppb.New(base.Add(time.Duration(i%2) * time.Minute)),
			TagFamilies: []*modelv1.TagFamilyForWrite{family},
		}
		value := &modelv1.Int{Value: int64(i)}
		if name == measureName {
			point.Fields = []*modelv1.FieldValue{{Value: &modelv1.FieldValue_Int{Int: value}}}
		} else {
			family.Tags = append(family.Tags, &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: value}})
		}
		gm.Expect(stream.Send(&measurev1.WriteRequest{
			Metadata: &commonv1.Metadata{Name: name, Group: group}, MessageId: uint64(i), DataPoint: point,
		})).To(gm.Succeed())
	}
	gm.Expect(stream.CloseSend()).To(gm.Succeed())
	for {
		resp, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return
		}
		gm.Expect(recvErr).NotTo(gm.HaveOccurred())
		gm.Expect(resp.GetStatus()).To(gm.Equal(modelv1.Status_STATUS_SUCCEED.String()))
	}
}

func values(innerGm gm.Gomega, group string, function modelv1.AggregationFunction, groupBy *measurev1.QueryRequest_GroupBy) []int64 {
	return queryValues(innerGm, &measurev1.QueryRequest{
		Groups: []string{group}, Name: measureName, TagProjection: svcProjection(),
		TimeRange:       &modelv1.TimeRange{Begin: timestamppb.New(base.Add(-time.Hour)), End: timestamppb.New(base.Add(time.Hour))},
		FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"value"}},
		GroupBy:         groupBy, Agg: &measurev1.QueryRequest_Aggregation{Function: function, FieldName: "value"},
	})
}

func queryValues(innerGm gm.Gomega, req *measurev1.QueryRequest) []int64 {
	resp, err := measurev1.NewMeasureServiceClient(conn).Query(context.Background(), req)
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	var got []int64
	for _, point := range resp.GetDataPoints() {
		got = append(got, point.GetFields()[0].GetValue().GetInt().GetValue())
	}
	return got
}

func svcProjection() *modelv1.TagProjection {
	return &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: "default", Tags: []string{"svc"}}}}
}

var _ = g.Describe("Measure aggregates over shards spread across nodes", func() {
	for _, group := range groups {
		for _, name := range indexMeasures {
			g.It("counts each series once in "+group+"/"+name, func() {
				bySvc := &measurev1.QueryRequest_GroupBy{TagProjection: svcProjection()}
				test.EventuallyConsistently(func(inner gm.Gomega) {
					for _, groupBy := range []*measurev1.QueryRequest_GroupBy{nil, bySvc} {
						req := &measurev1.QueryRequest{
							Groups: []string{group}, Name: name, TagProjection: svcProjection(), GroupBy: groupBy,
							TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(base.Add(-time.Hour)), End: timestamppb.New(base.Add(time.Hour))},
							Agg: &measurev1.QueryRequest_Aggregation{
								Function:  modelv1.AggregationFunction_AGGREGATION_FUNCTION_COUNT,
								TagFamily: "default", TagName: "value",
							},
						}
						inner.Expect(queryValues(inner, req)).To(gm.Equal([]int64{40}))
						req.Agg.Function = modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM
						inner.Expect(queryValues(inner, req)).To(gm.Equal([]int64{820}))
					}
				}, flags.EventuallyTimeout).Should(gm.Succeed())
			})
		}
		g.It("counts every point once in "+group, func() {
			bySvc := &measurev1.QueryRequest_GroupBy{TagProjection: svcProjection(), FieldName: "value"}
			byBucket := &measurev1.QueryRequest_GroupBy{
				TagProjection: svcProjection(), FieldName: "value",
				TimeBucket: &measurev1.QueryRequest_GroupBy_TimeBucket{Width: "1m"},
			}
			test.EventuallyConsistently(func(innerGm gm.Gomega) {
				for _, groupBy := range []*measurev1.QueryRequest_GroupBy{nil, bySvc} {
					innerGm.Expect(values(innerGm, group, modelv1.AggregationFunction_AGGREGATION_FUNCTION_COUNT, groupBy)).To(gm.Equal([]int64{40}))
					innerGm.Expect(values(innerGm, group, modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, groupBy)).To(gm.Equal([]int64{820}))
					innerGm.Expect(values(innerGm, group, modelv1.AggregationFunction_AGGREGATION_FUNCTION_MEAN, groupBy)).To(gm.Equal([]int64{20}))
					innerGm.Expect(values(innerGm, group, modelv1.AggregationFunction_AGGREGATION_FUNCTION_MAX, groupBy)).To(gm.Equal([]int64{40}))
				}
				// The even values are in the first minute and the odd ones in the second.
				innerGm.Expect(values(innerGm, group, modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, byBucket)).To(gm.Equal([]int64{420, 400}))
			}, flags.EventuallyTimeout).Should(gm.Succeed())
		})
	}
})
