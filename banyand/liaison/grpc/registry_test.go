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

package grpc_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/banyand/liaison/grpc"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/service"
	obsservice "github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/test"
	testflags "github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	teststream "github.com/apache/skywalking-banyandb/pkg/test/stream"
)

var _ = Describe("Registry", func() {
	var gracefulStop func()
	var conn *grpclib.ClientConn
	var goods []gleak.Goroutine
	meta := &commonv1.Metadata{
		Group: "default",
	}

	BeforeEach(func() {
		goods = gleak.Goroutines()
		gracefulStop = setupForRegistry()
		addr := "localhost:17912"
		Eventually(
			helpers.HealthCheck(addr, 10*time.Second, 10*time.Second, grpclib.WithTransportCredentials(insecure.NewCredentials())),
			testflags.EventuallyTimeout).Should(Succeed())
		var err error
		conn, err = grpchelper.Conn(addr, 10*time.Second, grpclib.WithTransportCredentials(insecure.NewCredentials()))
		Expect(err).NotTo(HaveOccurred())
	})

	AfterEach(func() {
		_ = conn.Close()
		gracefulStop()
		Eventually(gleak.Goroutines, testflags.EventuallyTimeout).ShouldNot(gleak.HaveLeaked(goods))
	})

	It("manages the stream", func() {
		client := databasev1.NewStreamRegistryServiceClient(conn)
		Expect(client).NotTo(BeNil())
		meta.Name = "sw"
		Eventually(func() bool {
			_, err := client.Get(context.TODO(), &databasev1.StreamRegistryServiceGetRequest{Metadata: meta})
			return err == nil
		}).WithTimeout(testflags.EventuallyTimeout).Should(BeTrue())
		getResp, err := client.Get(context.TODO(), &databasev1.StreamRegistryServiceGetRequest{Metadata: meta})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(getResp).NotTo(BeNil())
		By("Cleanup the registry")
		deleteResp, err := client.Delete(context.TODO(), &databasev1.StreamRegistryServiceDeleteRequest{
			Metadata: meta,
		})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(deleteResp).NotTo(BeNil())
		Expect(deleteResp.GetDeleted()).To(BeTrue())
		By("Verifying the registry empty")
		_, err = client.Get(context.TODO(), &databasev1.StreamRegistryServiceGetRequest{
			Metadata: meta,
		})
		errStatus, _ := status.FromError(err)
		Expect(errStatus.Code()).To(Equal(codes.NotFound))
		existResp, err := client.Exist(context.TODO(), &databasev1.StreamRegistryServiceExistRequest{
			Metadata: meta,
		})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(existResp.HasGroup).To(BeTrue())
		Expect(existResp.HasStream).To(BeFalse())
		By("Creating a new stream")
		_, err = client.Create(context.TODO(), &databasev1.StreamRegistryServiceCreateRequest{Stream: getResp.GetStream()})
		Expect(err).ShouldNot(HaveOccurred())
		By("Verifying the new stream")
		getResp, err = client.Get(context.TODO(), &databasev1.StreamRegistryServiceGetRequest{
			Metadata: meta,
		})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(getResp).NotTo(BeNil())
		existResp, err = client.Exist(context.TODO(), &databasev1.StreamRegistryServiceExistRequest{
			Metadata: meta,
		})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(existResp.HasGroup).To(BeTrue())
		Expect(existResp.HasStream).To(BeTrue())
	})
	It("manages the index-rule-binding", func() {
		client := databasev1.NewIndexRuleBindingRegistryServiceClient(conn)
		Expect(client).NotTo(BeNil())
		meta.Name = "sw-index-rule-binding"
		getResp, err := client.Get(context.TODO(), &databasev1.IndexRuleBindingRegistryServiceGetRequest{Metadata: meta})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(getResp).NotTo(BeNil())
		By("Cleanup the registry")
		deleteResp, err := client.Delete(context.TODO(), &databasev1.IndexRuleBindingRegistryServiceDeleteRequest{
			Metadata: meta,
		})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(deleteResp).NotTo(BeNil())
		Expect(deleteResp.GetDeleted()).To(BeTrue())
		By("Verifying the registry empty")
		_, err = client.Get(context.TODO(), &databasev1.IndexRuleBindingRegistryServiceGetRequest{
			Metadata: meta,
		})
		errStatus, _ := status.FromError(err)
		Expect(errStatus.Code()).To(Equal(codes.NotFound))
		By("Creating a new index-rule-binding")
		_, err = client.Create(context.TODO(), &databasev1.IndexRuleBindingRegistryServiceCreateRequest{IndexRuleBinding: getResp.GetIndexRuleBinding()})
		Expect(err).ShouldNot(HaveOccurred())
		By("Verifying the new index-rule-binding")
		getResp, err = client.Get(context.TODO(), &databasev1.IndexRuleBindingRegistryServiceGetRequest{
			Metadata: meta,
		})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(getResp).NotTo(BeNil())
	})
	It("manages the index-rule", func() {
		client := databasev1.NewIndexRuleRegistryServiceClient(conn)
		Expect(client).NotTo(BeNil())
		meta.Name = "db.instance"
		getResp, err := client.Get(context.TODO(), &databasev1.IndexRuleRegistryServiceGetRequest{Metadata: meta})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(getResp).NotTo(BeNil())
		By("Cleanup the registry")
		deleteResp, err := client.Delete(context.TODO(), &databasev1.IndexRuleRegistryServiceDeleteRequest{
			Metadata: meta,
		})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(deleteResp).NotTo(BeNil())
		Expect(deleteResp.GetDeleted()).To(BeTrue())
		By("Verifying the registry empty")
		_, err = client.Get(context.TODO(), &databasev1.IndexRuleRegistryServiceGetRequest{
			Metadata: meta,
		})
		errStatus, _ := status.FromError(err)
		Expect(errStatus.Code()).To(Equal(codes.NotFound))
		By("Creating a new index-rule")
		_, err = client.Create(context.TODO(), &databasev1.IndexRuleRegistryServiceCreateRequest{IndexRule: getResp.GetIndexRule()})
		Expect(err).ShouldNot(HaveOccurred())
		By("Verifying the new index-rule")
		getResp, err = client.Get(context.TODO(), &databasev1.IndexRuleRegistryServiceGetRequest{
			Metadata: meta,
		})
		Expect(err).ShouldNot(HaveOccurred())
		Expect(getResp).NotTo(BeNil())
	})
	It("enforces group cloud storage guardrails", func() {
		client := databasev1.NewGroupRegistryServiceClient(conn)
		ctx := context.Background()
		groupName := "cloud-guardrail-e2e"

		newCloudGroup := func(cs *commonv1.CloudStorage) *commonv1.Group {
			return &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: groupName},
				Catalog:  commonv1.Catalog_CATALOG_MEASURE,
				ResourceOpts: &commonv1.ResourceOpts{
					ShardNum:        1,
					SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
					Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7},
					Stages: []*commonv1.LifecycleStage{{
						Name:            "cold",
						ShardNum:        1,
						SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
						Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 30},
						Close:           true,
						CloudStorage:    cs,
					}},
				},
			}
		}

		By("Creating a valid cloud stage group and verifying persistence via Get")
		_, err := client.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{
			Group: newCloudGroup(&commonv1.CloudStorage{
				Provider: "s3", Target: "banyandb-cold", Identity: "role-a", Prefix: "prod",
			}),
		})
		Expect(err).NotTo(HaveOccurred())

		got, err := client.Get(ctx, &databasev1.GroupRegistryServiceGetRequest{Group: groupName})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetGroup().GetResourceOpts().GetStages()[0].GetCloudStorage().GetTarget()).To(Equal("banyandb-cold"))

		By("Rejecting cloud_storage.target mutation on Update")
		_, err = client.Update(ctx, &databasev1.GroupRegistryServiceUpdateRequest{
			Group: newCloudGroup(&commonv1.CloudStorage{Provider: "s3", Target: "other-bucket", Prefix: "prod"}),
		})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("cloud_storage.target is immutable"))

		By("Rejecting cloud_storage.prefix mutation on Update")
		_, err = client.Update(ctx, &databasev1.GroupRegistryServiceUpdateRequest{
			Group: newCloudGroup(&commonv1.CloudStorage{Provider: "s3", Target: "banyandb-cold", Prefix: "prod-v2"}),
		})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("cloud_storage.prefix is immutable"))

		By("Allowing mutable cloud_storage updates on Update")
		_, err = client.Update(ctx, &databasev1.GroupRegistryServiceUpdateRequest{
			Group: newCloudGroup(&commonv1.CloudStorage{
				Provider: "s3", Target: "banyandb-cold", Identity: "role-b", Prefix: "prod", VerifyOnSave: true,
			}),
		})
		Expect(err).NotTo(HaveOccurred())

		afterUpdate, err := client.Get(ctx, &databasev1.GroupRegistryServiceGetRequest{Group: groupName})
		Expect(err).NotTo(HaveOccurred())
		cs := afterUpdate.GetGroup().GetResourceOpts().GetStages()[0].GetCloudStorage()
		Expect(cs.GetIdentity()).To(Equal("role-b"))
		Expect(cs.GetPrefix()).To(Equal("prod"))
		Expect(cs.GetVerifyOnSave()).To(BeTrue())

		By("Rejecting Create when preflight S3 probe hits AccessDenied or NoSuchBucket without persisting group")
		for _, tc := range []struct {
			groupName  string
			bucket     string
			wantErrSub string
		}{
			{groupName: "cloud-probe-denied", bucket: "denied-bucket", wantErrSub: "AccessDenied"},
			{groupName: "cloud-probe-missing", bucket: "missing-bucket", wantErrSub: "NoSuchBucket"},
		} {
			g := newCloudGroup(&commonv1.CloudStorage{
				Provider: "s3", Target: tc.bucket, Prefix: "prod", VerifyOnSave: true,
			})
			g.Metadata.Name = tc.groupName
			_, createErr := client.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{Group: g})
			Expect(createErr).To(HaveOccurred())
			Expect(status.Code(createErr)).To(Equal(codes.FailedPrecondition))
			Expect(createErr.Error()).To(ContainSubstring(tc.wantErrSub))

			_, getErr := client.Get(ctx, &databasev1.GroupRegistryServiceGetRequest{Group: tc.groupName})
			Expect(status.Code(getErr)).To(Equal(codes.NotFound))
		}
	})
})

func setupForRegistry() func() {
	s3Srv, restoreEnv := startFakeCloudS3Server()
	// Init `Queue` module
	pipeline := queue.Local()
	// Init `Metadata` module
	metaSvc, err := service.NewService()
	Expect(err).NotTo(HaveOccurred())
	metricSvc := obsservice.NewMetricService(metaSvc, pipeline, "standalone", nil)
	cloudProbeSvc := cloud.NewProbeService(pipeline)

	nr := grpc.NewLocalNodeRegistry()
	tcp := grpc.NewServer(context.TODO(), pipeline, pipeline, pipeline, metaSvc, grpc.NodeRegistries{
		MeasureLiaisonNodeRegistry: nr,
		PropertyNodeRegistry:       nr,
	}, metricSvc, nil, nil)
	preloadStreamSvc := &preloadStreamService{metaSvc: metaSvc}
	var flags []string
	metaPath, metaDeferFunc, err := test.NewSpace()
	Expect(err).NotTo(HaveOccurred())
	schemaPorts, schemaPortsErr := test.AllocateFreePorts(1)
	Expect(schemaPortsErr).NotTo(HaveOccurred())
	flags = append(flags,
		"--schema-server-root-path="+metaPath,
		fmt.Sprintf("--schema-server-grpc-port=%d", schemaPorts[0]),
		"--schema-server-grpc-host=127.0.0.1",
		"--s3-endpoint="+s3Srv.URL,
		"--s3-use-path-style=true",
	)
	deferFunc := test.SetupModules(
		flags,
		pipeline,
		metaSvc,
		cloudProbeSvc,
		preloadStreamSvc,
		tcp,
	)
	Eventually(
		helpers.HealthCheck("localhost:17912", 10*time.Second, 10*time.Second, grpclib.WithTransportCredentials(insecure.NewCredentials())),
		testflags.EventuallyTimeout).Should(Succeed())
	return func() {
		deferFunc()
		metaDeferFunc()
		s3Srv.Close()
		if tr, ok := http.DefaultTransport.(*http.Transport); ok {
			tr.CloseIdleConnections()
		}
		restoreEnv()
	}
}

func startFakeCloudS3Server() (*httptest.Server, func()) {
	var (
		mu      sync.Mutex
		objects = make(map[string][]byte)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "text/xml")
			_, _ = io.WriteString(w, `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIA-TEST</AccessKeyId>
      <SecretAccessKey>secret-test</SecretAccessKey>
      <SessionToken>token-test</SessionToken>
      <Expiration>2099-01-01T00:00:00Z</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/denied-bucket/") {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/missing-bucket/") {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message></Error>`)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[r.URL.Path] = body
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			delete(objects, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))

	envVars := map[string]string{
		"AWS_REGION":                "us-east-1",
		"AWS_EC2_METADATA_DISABLED": "true",
		"AWS_ACCESS_KEY_ID":         "test-ak",
		"AWS_SECRET_ACCESS_KEY":     "test-sk",
		"AWS_ENDPOINT_URL_STS":      srv.URL,
	}
	prev := make(map[string]*string, len(envVars))
	for k, v := range envVars {
		if old, ok := os.LookupEnv(k); ok {
			oldCopy := old
			prev[k] = &oldCopy
		}
		_ = os.Setenv(k, v)
	}
	restore := func() {
		for k := range envVars {
			if old, ok := prev[k]; ok && old != nil {
				_ = os.Setenv(k, *old)
				continue
			}
			_ = os.Unsetenv(k)
		}
	}
	return srv, restore
}

type preloadStreamService struct {
	metaSvc metadata.Service
}

func (p *preloadStreamService) Name() string {
	return "preload-stream"
}

func (p *preloadStreamService) PreRun(ctx context.Context) error {
	return teststream.PreloadSchema(ctx, p.metaSvc.SchemaRegistry())
}
