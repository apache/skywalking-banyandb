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

// Package data_collect_test collects native logs from a real cluster.
package data_collect_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	integration_distributed "github.com/apache/skywalking-banyandb/test/integration/distributed"
)

func TestDataCollect(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Distributed Native Log Collection Suite", ginkgo.Label(integration_distributed.Labels...))
}

// The group and the stream every BanyanDB process writes its own logs to.
const (
	logGroup  = "_monitoring_log"
	logStream = "log"
)

// testCluster is some data nodes behind one liaison.
type testCluster struct {
	conn   *grpc.ClientConn
	config *setup.ClusterConfig
	addr   string // of the liaison
	stops  []func()
}

func (c *testCluster) stop() {
	if c == nil {
		return
	}
	for i := len(c.stops) - 1; i >= 0; i-- {
		c.stops[i]()
	}
}

// source holds the logs of the suite, target is an empty cluster to import into.
var source, target *testCluster

// startCluster starts nodes data nodes and a liaison. The clusters of a process are started one
// after the other, as the harness counts the schema registries of the process.
func startCluster(nodes int, loaders ...func(ctx context.Context, registry schema.Registry) error) *testCluster {
	tmpDir, cleanup, err := test.NewSpace()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	c := &testCluster{stops: []func(){cleanup}}
	config := setup.PropertyClusterConfig(setup.NewDiscoveryFileWriter(tmpDir))
	c.config = config
	for range nodes {
		_, _, _, closeFn := setup.DataNodeWithAddrAndDir(config, "--stream-flush-timeout=500ms") //nolint:dogsled // only the close func is needed
		c.stops = append(c.stops, closeFn)
	}
	setup.PreloadSchemaViaProperty(config, loaders...)
	var closeLiaison func()
	c.addr, closeLiaison = setup.LiaisonNode(config)
	c.stops = append(c.stops, closeLiaison)
	// By IP address: for a name, gRPC also asks the DNS server of the machine for a TXT record.
	_, port, err := net.SplitHostPort(c.addr)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	c.addr = net.JoinHostPort("127.0.0.1", port)
	c.conn, err = grpchelper.Conn(c.addr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	c.stops = append(c.stops, func() { _ = c.conn.Close() })
	return c
}

// searchableTags are the tags of the log stream but its binary fields, in the order of the
// native log sink (banyand/observability/logging/schema.go).
var searchableTags = []string{"node_id", "node_type", "module", "level", "grpc_address", "http_address", "message", "log_id"}

// loadLogSchema creates the stream of the native log sink. Two shards instead of one put rows on
// both data nodes: the sink writes to its own node, these tests write through the liaison.
func loadLogSchema(ctx context.Context, registry schema.Registry) error {
	day := func(n uint32) *commonv1.IntervalRule {
		return &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: n}
	}
	if _, err := registry.CreateGroup(ctx, &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: logGroup}, Catalog: commonv1.Catalog_CATALOG_STREAM,
		ResourceOpts: &commonv1.ResourceOpts{ShardNum: 2, SegmentInterval: day(1), Ttl: day(7)},
	}); err != nil {
		return err
	}
	stream := &databasev1.Stream{
		Metadata: &commonv1.Metadata{Group: logGroup, Name: logStream},
		Entity:   &databasev1.Entity{TagNames: []string{"node_id", "level"}},
		TagFamilies: []*databasev1.TagFamilySpec{
			{Name: "searchable"},
			{Name: "data", Tags: []*databasev1.TagSpec{{Name: "fields", Type: databasev1.TagType_TAG_TYPE_DATA_BINARY}}},
		},
	}
	for _, name := range searchableTags {
		stream.TagFamilies[0].Tags = append(stream.TagFamilies[0].Tags, &databasev1.TagSpec{Name: name, Type: databasev1.TagType_TAG_TYPE_STRING})
	}
	_, err := registry.CreateStream(ctx, stream)
	return err
}

var _ = ginkgo.SynchronizedBeforeSuite(func() []byte {
	gomega.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gomega.Succeed())
	ginkgo.By("Starting the source cluster")
	source = startCluster(2, loadLogSchema)
	ginkgo.By("Starting an empty target cluster")
	target = startCluster(1)
	ginkgo.By("Writing the logs")
	writeLogs(source.conn, writtenLogs)
	return nil
}, func(_ []byte) {})

var _ = ginkgo.SynchronizedAfterSuite(func() {
	target.stop()
	source.stop()
}, func() {})
