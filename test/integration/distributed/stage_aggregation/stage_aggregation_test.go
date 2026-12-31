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

// Package stage_aggregation_test verifies measure aggregates over lifecycle stages that are replicated and hold different data.
package stage_aggregation_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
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
	"github.com/apache/skywalking-banyandb/banyand/backup/lifecycle"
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
	nodesPerStage = 2
	groupName     = "replicated_stages"
	measureName   = "m"
)

// The stages hold different numbers of points with different values, so that no stage's result can pass for another's.
var (
	hotData  = points{count: 40, first: 1}    // The values 1 to 40, whose sum is 820.
	warmData = points{count: 30, first: 1001} // The values 1001 to 1030, whose sum is 30465.
)

type points struct {
	count int
	first int
}

type dataNode struct {
	addr string
	dir  string
}

func TestStageAggregation(t *testing.T) {
	gm.RegisterFailHandler(g.Fail)
	g.RunSpecs(t, "Distributed Stage Aggregation Suite", g.Label(integration_distributed.Labels...))
}

var (
	conn       *grpc.ClientConn
	recentTime time.Time
	oldTime    time.Time
)

var _ = g.BeforeSuite(func() {
	gm.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gm.Succeed())
	dir, releaseSpace, err := test.NewSpace()
	gm.Expect(err).NotTo(gm.HaveOccurred())
	g.DeferCleanup(releaseSpace)
	discovery := setup.NewDiscoveryFileWriter(dir)
	config := setup.PropertyClusterConfig(discovery)
	startDataNodes := func(tier string) []dataNode {
		nodes := make([]dataNode, nodesPerStage)
		for i := range nodes {
			addr, nodeDir, _, closeNode := setup.DataNodeWithAddrAndDir(config, "--node-labels", "type="+tier, "--measure-flush-timeout", "0s")
			g.DeferCleanup(closeNode)
			nodes[i] = dataNode{addr: addr, dir: nodeDir}
		}
		return nodes
	}
	hotNodes := startDataNodes("hot")
	startDataNodes("warm")
	setup.PreloadSchemaViaProperty(config, createSchema)
	config.AddLoadedKinds(schema.KindMeasure)
	liaisonAddr, closeLiaison := setup.LiaisonNode(config, "--data-node-selector", "type=hot")
	g.DeferCleanup(closeLiaison)
	conn, err = grpchelper.Conn(liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	gm.Expect(err).NotTo(gm.HaveOccurred())
	g.DeferCleanup(conn.Close)
	gm.Eventually(func(innerGm gm.Gomega) {
		state, stateErr := databasev1.NewClusterStateServiceClient(conn).GetClusterState(context.Background(), &databasev1.GetClusterStateRequest{})
		innerGm.Expect(stateErr).NotTo(gm.HaveOccurred())
		innerGm.Expect(state.GetRouteTables()["tire2"].GetActive()).To(gm.HaveLen(2 * nodesPerStage))
	}, flags.EventuallyTimeout).Should(gm.Succeed())

	now := timestamp.NowMilli().Truncate(time.Minute)
	recentTime = now.Add(-10 * time.Minute)
	// Older than the hot stage's TTL, so the lifecycle moves it to the warm stage.
	oldTime = now.Add(-5 * 24 * time.Hour)
	write(oldTime, warmData)
	write(recentTime, hotData)
	// Every hot node is a replica of every shard. Each one must hold all the points before it is migrated,
	// otherwise points that arrive late stay in the hot stage.
	awaitPointsOnNodes("hot", hotData.count+warmData.count)

	// As in production, a lifecycle runs next to each hot node.
	for _, node := range hotNodes {
		migrate(node, discovery.Path())
	}
	// The old points have left the hot stage and the recent ones are still there.
	awaitPointsOnNodes("hot", hotData.count)
})

func createSchema(ctx context.Context, registry schema.Registry) error {
	day := func(num uint32) *commonv1.IntervalRule {
		return &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: num}
	}
	if _, err := registry.CreateGroup(ctx, &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: groupName},
		Catalog:  commonv1.Catalog_CATALOG_MEASURE,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum: 2, Replicas: 1, SegmentInterval: day(1), Ttl: day(3),
			Stages: []*commonv1.LifecycleStage{{
				Name: "warm", ShardNum: 2, Replicas: 1, SegmentInterval: day(1), Ttl: day(7), NodeSelector: "type=warm",
			}},
		},
	}); err != nil {
		return err
	}
	_, err := registry.CreateMeasure(ctx, &databasev1.Measure{
		Metadata: &commonv1.Metadata{Name: measureName, Group: groupName},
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
	})
	return err
}

// write stores one point per entity at the given time. Both stages use the same entities, hence the same shards.
func write(at time.Time, data points) {
	stream, err := measurev1.NewMeasureServiceClient(conn).Write(context.Background())
	gm.Expect(err).NotTo(gm.HaveOccurred())
	strTag := func(value string) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: value}}}
	}
	for i := range data.count {
		gm.Expect(stream.Send(&measurev1.WriteRequest{
			Metadata: &commonv1.Metadata{Name: measureName, Group: groupName}, MessageId: uint64(i + 1),
			DataPoint: &measurev1.DataPointValue{
				Timestamp:   timestamppb.New(at),
				TagFamilies: []*modelv1.TagFamilyForWrite{{Tags: []*modelv1.TagValue{strTag(fmt.Sprintf("entity-%d", i)), strTag("svc")}}},
				Fields:      []*modelv1.FieldValue{{Value: &modelv1.FieldValue_Int{Int: &modelv1.Int{Value: int64(data.first + i)}}}},
			},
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

// awaitPointsOnNodes waits until every data node of the tier has flushed exactly the given number of points.
func awaitPointsOnNodes(tier string, want int) {
	client := databasev1.NewGroupRegistryServiceClient(conn)
	gm.Eventually(func(innerGm gm.Gomega) {
		resp, err := client.Inspect(context.Background(), &databasev1.GroupRegistryServiceInspectRequest{Group: groupName})
		innerGm.Expect(err).NotTo(gm.HaveOccurred())
		var got []int
		for _, info := range resp.GetDataInfo() {
			if info.GetNode().GetLabels()["type"] != tier {
				continue
			}
			flushed := 0
			for _, segment := range info.GetSegmentInfo() {
				for _, shard := range segment.GetShardInfo() {
					innerGm.Expect(shard.GetFilePartCount()).To(gm.Equal(shard.GetPartCount()))
					flushed += int(shard.GetDataCount())
				}
			}
			got = append(got, flushed)
		}
		innerGm.Expect(got).To(gm.HaveExactElements(want, want), "points on each %s node", tier)
	}, flags.EventuallyTimeout).Should(gm.Succeed())
}

// migrate runs one lifecycle cycle for the data node.
func migrate(node dataNode, discoveryPath string) {
	dir := g.GinkgoT().TempDir()
	cmd := lifecycle.NewCommand()
	cmd.SetArgs([]string{
		"--grpc-addr", node.addr,
		"--node-labels", "type=hot",
		"--stream-root-path", node.dir,
		"--measure-root-path", node.dir,
		"--trace-root-path", node.dir,
		"--progress-file", filepath.Join(dir, "progress.json"),
		"--report-dir", filepath.Join(dir, "report"),
		"--node-discovery-mode=file",
		"--node-discovery-file-path=" + discoveryPath,
	})
	gm.Expect(cmd.Execute()).To(gm.Succeed())
}

// aggregate returns the value of the aggregation over all the points of the stages.
func aggregate(innerGm gm.Gomega, stages []string, function modelv1.AggregationFunction, groupBy *measurev1.QueryRequest_GroupBy) []int64 {
	resp, err := measurev1.NewMeasureServiceClient(conn).Query(context.Background(), &measurev1.QueryRequest{
		Groups: []string{groupName}, Name: measureName, Stages: stages, TagProjection: svcProjection(),
		TimeRange:       &modelv1.TimeRange{Begin: timestamppb.New(oldTime.Add(-time.Hour)), End: timestamppb.New(recentTime.Add(time.Hour))},
		FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"value"}},
		GroupBy:         groupBy, Agg: &measurev1.QueryRequest_Aggregation{Function: function, FieldName: "value"},
	})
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

var _ = g.Describe("Measure aggregates over replicated lifecycle stages", func() {
	for _, tc := range []struct {
		name   string
		stages []string
		count  int64
		sum    int64
	}{
		{name: "the hot stage", stages: []string{"hot"}, count: 40, sum: 820},
		{name: "the warm stage", stages: []string{"warm"}, count: 30, sum: 30465},
		{name: "the hot and warm stages", stages: []string{"hot", "warm"}, count: 70, sum: 31285},
	} {
		g.It("counts every point once in "+tc.name, func() {
			bySvc := &measurev1.QueryRequest_GroupBy{TagProjection: svcProjection(), FieldName: "value"}
			test.EventuallyConsistently(func(innerGm gm.Gomega) {
				for _, groupBy := range []*measurev1.QueryRequest_GroupBy{nil, bySvc} {
					innerGm.Expect(aggregate(innerGm, tc.stages, modelv1.AggregationFunction_AGGREGATION_FUNCTION_COUNT, groupBy)).To(gm.Equal([]int64{tc.count}))
					innerGm.Expect(aggregate(innerGm, tc.stages, modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, groupBy)).To(gm.Equal([]int64{tc.sum}))
				}
			}, flags.EventuallyTimeout).Should(gm.Succeed())
		})
	}
})
