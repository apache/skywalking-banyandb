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

// Package topn_split_group_test checks the TopN results of groups which several liaisons rank.
package topn_split_group_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/onsi/gomega"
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
	test_measure "github.com/apache/skywalking-banyandb/pkg/test/measure"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
)

const (
	group       = "sw_metric" // two shards
	measureName = "topn_split_group_cpm_minute"
	layerTopN   = "topn_split_group_layer"   // a group spans the shards
	serviceTopN = "topn_split_group_service" // a group is on one shard
	layer       = "GENERAL"

	services  = 8
	endpoints = 5
	minutes   = 4
	rounds    = 20
)

func str(s string) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: s}}}
}

func serviceName(s int) string { return fmt.Sprintf("svc-%d", s) }

// value changes the ranking in every round, so that an outdated entry is detected as well.
func value(round, minute, s, e int) int64 {
	return int64((round*7919+minute*104729+s*1299709+e*15485863)%9973) + 1
}

// TestTopNOfTwoLiaisons writes each window many times through two liaisons, which makes the data node merge their
// results, and expects both rules to return every endpoint with its last value.
func TestTopNOfTwoLiaisons(t *testing.T) {
	g := gomega.NewWithT(t)
	gomega.RegisterTestingT(t)
	g.Expect(logger.Init(logger.Logging{Env: "dev", Level: "error"})).To(gomega.Succeed())
	tmp, clean, err := test.NewSpace()
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer clean()
	cfg := setup.PropertyClusterConfig(setup.NewDiscoveryFileWriter(tmp))
	defer setup.DataNode(cfg, "--measure-flush-timeout", "500ms")()
	setup.PreloadSchemaViaProperty(cfg, test_measure.PreloadSchema)
	cfg.AddLoadedKinds(schema.KindMeasure)
	conns := make([]*grpc.ClientConn, 2)
	for i := range conns {
		addr, stop := setup.LiaisonNode(cfg, "--measure-flush-timeout", "500ms", "--measure-sync-interval", "500ms")
		defer stop()
		conns[i], err = grpchelper.Conn(addr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer conns[i].Close()
	}
	createSchema(g, conns[0])

	last := time.Now().Truncate(time.Minute).Add(-time.Minute)
	windows := make([]time.Time, minutes)
	for m := range windows {
		windows[m] = last.Add(time.Duration(m-minutes+1) * time.Minute)
	}
	for round := 1; round <= rounds; round++ {
		g.Eventually(func() error { return write(conns[round%len(conns)], windows, round) }, 30*time.Second, 500*time.Millisecond).
			Should(gomega.Succeed())
		// The pre-aggregation stores a window at most once per second.
		time.Sleep(1200 * time.Millisecond)
	}

	wrong := func() string {
		out := ""
		for m, ts := range windows {
			got, queryErr := topN(conns[0], layerTopN, "layer", layer, ts)
			out += diff(fmt.Sprintf("%s window %d", layerTopN, m), got, queryErr, m, 0, services)
			for s := range services {
				got, queryErr = topN(conns[0], serviceTopN, "service_id", serviceName(s), ts)
				out += diff(fmt.Sprintf("%s %s window %d", serviceTopN, serviceName(s), m), got, queryErr, m, s, s+1)
			}
		}
		return out
	}
	g.Eventually(wrong, 20*time.Second, time.Second).Should(gomega.BeEmpty())
	// Merges go on after the last write.
	g.Consistently(wrong, 10*time.Second, time.Second).Should(gomega.BeEmpty())
}

// diff compares a ranking to the last values of the endpoints of the services [from, to).
func diff(name string, got map[string]int64, err error, minute, from, to int) string {
	if err != nil {
		return fmt.Sprintf("%s: %v\n", name, err)
	}
	missing, outdated := 0, 0
	for s := from; s < to; s++ {
		for e := range endpoints {
			v, ok := got[fmt.Sprintf("%s-ep-%d", serviceName(s), e)]
			switch {
			case !ok:
				missing++
			case v != value(rounds, minute, s, e):
				outdated++
			}
		}
	}
	if missing+outdated == 0 {
		return ""
	}
	return fmt.Sprintf("%s: missing %d, outdated %d of %d\n", name, missing, outdated, (to-from)*endpoints)
}

func createSchema(g *gomega.WithT, conn *grpc.ClientConn) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	source := &commonv1.Metadata{Name: measureName, Group: group}
	_, err := databasev1.NewMeasureRegistryServiceClient(conn).Create(ctx, &databasev1.MeasureRegistryServiceCreateRequest{Measure: &databasev1.Measure{
		Metadata: source,
		TagFamilies: []*databasev1.TagFamilySpec{{Name: "default", Tags: []*databasev1.TagSpec{
			{Name: "layer", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "entity_id", Type: databasev1.TagType_TAG_TYPE_STRING},
		}}},
		Fields: []*databasev1.FieldSpec{{
			Name: "value", FieldType: databasev1.FieldType_FIELD_TYPE_INT,
			EncodingMethod: databasev1.EncodingMethod_ENCODING_METHOD_GORILLA, CompressionMethod: databasev1.CompressionMethod_COMPRESSION_METHOD_ZSTD,
		}},
		Entity:      &databasev1.Entity{TagNames: []string{"service_id", "entity_id"}},
		ShardingKey: &databasev1.ShardingKey{TagNames: []string{"service_id"}},
		Interval:    "1m",
	}})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	for name, groupBy := range map[string]string{layerTopN: "layer", serviceTopN: "service_id"} {
		_, err = databasev1.NewTopNAggregationRegistryServiceClient(conn).Create(ctx, &databasev1.TopNAggregationRegistryServiceCreateRequest{
			TopNAggregation: &databasev1.TopNAggregation{
				Metadata: &commonv1.Metadata{Name: name, Group: group}, SourceMeasure: source, FieldName: "value",
				FieldValueSort: modelv1.Sort_SORT_DESC, GroupByTagNames: []string{groupBy}, CountersNumber: 1000, LruSize: 10,
			},
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	time.Sleep(5 * time.Second) // the liaisons and the data node load the schema
}

func write(conn *grpc.ClientConn, windows []time.Time, round int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stored, err := databasev1.NewMeasureRegistryServiceClient(conn).Get(ctx, &databasev1.MeasureRegistryServiceGetRequest{
		Metadata: &commonv1.Metadata{Name: measureName, Group: group},
	})
	if err != nil {
		return err
	}
	stream, err := measurev1.NewMeasureServiceClient(conn).Write(ctx)
	if err != nil {
		return err
	}
	for m, ts := range windows {
		for s := range services {
			for e := range endpoints {
				if err = stream.Send(&measurev1.WriteRequest{
					Metadata: stored.GetMeasure().GetMetadata(), MessageId: uint64(time.Now().UnixNano()),
					DataPoint: &measurev1.DataPointValue{
						Timestamp: timestamppb.New(ts), Version: int64(round),
						TagFamilies: []*modelv1.TagFamilyForWrite{{Tags: []*modelv1.TagValue{
							str(layer), str(serviceName(s)), str(fmt.Sprintf("%s-ep-%d", serviceName(s), e)),
						}}},
						Fields: []*modelv1.FieldValue{{Value: &modelv1.FieldValue_Int{Int: &modelv1.Int{Value: value(round, m, s, e)}}}},
					},
				}); err != nil {
					return err
				}
			}
		}
	}
	if err = stream.CloseSend(); err != nil {
		return err
	}
	for {
		ack, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return nil
		}
		if recvErr != nil {
			return recvErr
		}
		if ack.GetStatus() != modelv1.Status_STATUS_SUCCEED.String() {
			return errors.New(ack.GetStatus())
		}
	}
}

func topN(conn *grpc.ClientConn, name, groupBy, groupValue string, ts time.Time) (map[string]int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := measurev1.NewMeasureServiceClient(conn).TopN(ctx, &measurev1.TopNRequest{
		Groups: []string{group}, Name: name, TopN: 1000, FieldValueSort: modelv1.Sort_SORT_DESC,
		Agg:        modelv1.AggregationFunction_AGGREGATION_FUNCTION_MAX, // one value per window
		TimeRange:  &modelv1.TimeRange{Begin: timestamppb.New(ts), End: timestamppb.New(ts.Add(30 * time.Second))},
		Conditions: []*modelv1.Condition{{Name: groupBy, Op: modelv1.Condition_BINARY_OP_EQ, Value: str(groupValue)}},
	})
	if err != nil {
		return nil, err
	}
	got := make(map[string]int64)
	for _, list := range resp.GetLists() {
		for _, item := range list.GetItems() {
			entity := item.GetEntity()
			got[entity[len(entity)-1].GetValue().GetStr().GetValue()] = item.GetValue().GetInt().GetValue()
		}
	}
	return got, nil
}
