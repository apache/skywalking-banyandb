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

package pub

import (
	"context"
	"io"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
)

var _ = ginkgo.Describe("Publish and Broadcast", func() {
	var goods []gleak.Goroutine
	ginkgo.BeforeEach(func() {
		goods = gleak.Goroutines()
	})
	ginkgo.AfterEach(func() {
		gomega.Eventually(gleak.Goroutines, flags.EventuallyTimeout).ShouldNot(gleak.HaveLeaked(goods))
	})

	ginkgo.Context("Publisher and batch publisher", func() {
		ginkgo.It("should publish messages", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			closeFn1 := setup(addr1, codes.OK, 200*time.Millisecond)
			closeFn2 := setup(addr2, codes.OK, 10*time.Millisecond)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()
			node1 := getDataNode("node1", addr1)
			p.OnAddOrUpdate(node1)
			node2 := getDataNode("node2", addr2)
			p.OnAddOrUpdate(node2)

			bp := p.NewBatchPublisher(15 * time.Second)
			ctx := context.TODO()
			for i := 0; i < 10; i++ {
				_, err := bp.Publish(ctx, data.TopicStreamWrite,
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node1", &streamv1.InternalWriteRequest{}),
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node2", &streamv1.InternalWriteRequest{}),
				)
				gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			}
			cee, err := bp.Close()
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(cee).Should(gomega.HaveLen(0))
		})

		ginkgo.It("should stop waiting for a response when the context is canceled", func() {
			const serverDelay = 3 * time.Second
			addr := getAddress()
			closeFn := setup(addr, codes.OK, serverDelay)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn()
			}()
			p.OnAddOrUpdate(getDataNode("node1", addr))

			ctx, cancel := context.WithCancel(context.Background())
			start := time.Now()
			f, err := p.PublishContext(ctx, 15*time.Second, data.TopicStreamWrite,
				bus.NewMessageWithNode(bus.MessageID(1), "node1", &streamv1.InternalWriteRequest{}))
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			cancel()
			_, err = f.Get()
			gomega.Expect(status.Code(errors.Cause(err))).Should(gomega.Equal(codes.Canceled))
			gomega.Expect(time.Since(start)).Should(gomega.BeNumerically("<", serverDelay))
		})

		ginkgo.It("should go to evict queue when node is unavailable", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			closeFn1 := setup(addr1, codes.OK, 200*time.Millisecond)
			closeFn2 := setup(addr2, codes.Unavailable, 0)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()
			node1 := getDataNode("node1", addr1)
			p.OnAddOrUpdate(node1)
			node2 := getDataNode("node2", addr2)
			p.OnAddOrUpdate(node2)

			bp := p.NewBatchPublisher(15 * time.Second)
			ctx := context.TODO()
			for i := 0; i < 10; i++ {
				_, err := bp.Publish(ctx, data.TopicStreamWrite,
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node1", &streamv1.InternalWriteRequest{}),
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node2", &streamv1.InternalWriteRequest{}),
				)
				if err != nil {
					// The mock server will return io.EOF when the node is unavailable
					// It will close the stream and return io.EOF to the send
					gomega.Expect(errors.Is(err, io.EOF))
				}
			}
			cee, err := bp.Close()
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(cee).Should(gomega.HaveLen(1))
			gomega.Expect(cee).Should(gomega.HaveKey("node2"))
			gomega.Eventually(func() int {
				return p.connMgr.ActiveCount()
			}, flags.EventuallyTimeout).Should(gomega.Equal(1))
			gomega.Expect(p.connMgr.EvictableCount()).Should(gomega.Equal(1))
			_, node1Active := p.connMgr.GetClient("node1")
			gomega.Expect(node1Active).Should(gomega.BeTrue())
			_, node2Active := p.connMgr.GetClient("node2")
			gomega.Expect(node2Active).Should(gomega.BeFalse())
		})

		ginkgo.It("should go to evict queue when node's disk is full", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			_, closeFn1 := setupWithStatus(addr1, modelv1.Status_STATUS_SUCCEED)
			_, closeFn2 := setupWithStatus(addr2, modelv1.Status_STATUS_DISK_FULL)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()
			node1 := getDataNode("node1", addr1)
			p.OnAddOrUpdate(node1)
			node2 := getDataNode("node2", addr2)
			p.OnAddOrUpdate(node2)

			bp := p.NewBatchPublisher(15 * time.Second)
			ctx := context.TODO()
			for i := 0; i < 10; i++ {
				_, err := bp.Publish(ctx, data.TopicStreamWrite,
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node1", &streamv1.InternalWriteRequest{}),
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node2", &streamv1.InternalWriteRequest{}),
				)
				gomega.Expect(err).Should(gomega.MatchError(common.NewErrorWithStatus(
					modelv1.Status_STATUS_DISK_FULL, modelv1.Status_name[int32(modelv1.Status_STATUS_DISK_FULL)]).Error()))
			}
			cee, err := bp.Close()
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(cee).Should(gomega.BeNil())
			gomega.Consistently(func(g gomega.Gomega) {
				g.Expect(p.connMgr.ActiveCount()).Should(gomega.Equal(2))
				g.Expect(p.connMgr.EvictableCount()).Should(gomega.Equal(0))
			}).Should(gomega.Succeed())
		})

		ginkgo.It("should stay in active queue when operation takes a long time", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			closeFn1 := setup(addr1, codes.OK, 0)
			closeFn2 := setup(addr2, codes.OK, 5*time.Second)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()
			node1 := getDataNode("node1", addr1)
			p.OnAddOrUpdate(node1)
			node2 := getDataNode("node2", addr2)
			p.OnAddOrUpdate(node2)
			// Wait for both nodes to finish connecting before publishing; otherwise the
			// first Publish can race the async connection setup and fail to get a client.
			gomega.Eventually(func() int {
				return p.connMgr.ActiveCount()
			}, flags.EventuallyTimeout).Should(gomega.Equal(2))

			bp := p.NewBatchPublisher(15 * time.Second)
			ctx := context.TODO()
			for i := 0; i < 10; i++ {
				_, err := bp.Publish(ctx, data.TopicStreamWrite,
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node1", &streamv1.InternalWriteRequest{}),
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node2", &streamv1.InternalWriteRequest{}),
				)
				gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			}
			cee, err := bp.Close()
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(cee).Should(gomega.HaveLen(1))
			gomega.Expect(cee).Should(gomega.HaveKey("node2"))
			gomega.Consistently(func() int {
				return p.connMgr.ActiveCount()
			}, "1s").Should(gomega.Equal(2))
		})

		ginkgo.It("should start the tier-1 liaison admission timeout when the batch is sealed", func() {
			address := getAddress()
			// This fixture exposes only cluster.v1.Service.Send; data-node ChunkedSyncService is not involved.
			closeServer := setup(address, codes.OK, 0)
			publisher := newPub(databasev1.Role_ROLE_LIAISON)
			defer func() {
				publisher.GracefulStop()
				closeServer()
			}()

			liaisonNode := getDataNode("liaison1", address)
			liaisonNode.Spec.(*databasev1.Node).Roles = []databasev1.Role{databasev1.Role_ROLE_LIAISON}
			publisher.OnAddOrUpdate(liaisonNode)
			gomega.Eventually(func() int {
				return publisher.connMgr.ActiveCount()
			}, flags.EventuallyTimeout).Should(gomega.Equal(1))

			admissionTimeout := 500 * time.Millisecond
			batchPublisher := publisher.NewBatchPublisher(admissionTimeout)
			_, publishErr := batchPublisher.Publish(context.Background(), data.TopicStreamWrite,
				bus.NewBatchMessageWithNode(bus.MessageID(1), "liaison1", &streamv1.InternalWriteRequest{}),
			)
			gomega.Expect(publishErr).ShouldNot(gomega.HaveOccurred())

			// Client ingestion may keep the tier-1 batch open longer than the liaison admission timeout.
			time.Sleep(2 * admissionTimeout)

			failedNodes, closeErr := batchPublisher.Close()
			gomega.Expect(closeErr).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(failedNodes).Should(gomega.BeEmpty())
		})

		ginkgo.It("should publish to a healthy node on a topic without a registered handler", func() {
			address := getAddress()
			closeServer := setup(address, codes.OK, 0)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeServer()
			}()
			p.OnAddOrUpdate(getDataNode("node1", address))
			gomega.Eventually(func() int {
				return p.connMgr.ActiveCount()
			}, flags.EventuallyTimeout).Should(gomega.Equal(1))
			_, hasHandler := p.handlers[data.TopicTraceWrite]
			gomega.Expect(hasHandler).Should(gomega.BeFalse())

			bp := p.NewBatchPublisher(15 * time.Second)
			for i := 0; i < 3; i++ {
				_, err := bp.Publish(context.Background(), data.TopicTraceWrite,
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node1", &tracev1.InternalWriteRequest{}),
				)
				// A typed-nil *common.Error passes HaveOccurred, so compare the interface itself.
				gomega.Expect(err == nil).Should(gomega.BeTrue())
			}
			// The rows must reach the node: a silently dropped batch never opens a stream.
			gomega.Expect(bp.(*batchPublisher).streams).Should(gomega.HaveKey("node1"))
			cee, err := bp.Close()
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(cee).Should(gomega.BeEmpty())
		})

		ginkgo.It("should report a not writable node on a topic without a handler with a non-nil error", func() {
			address := getAddress()
			_, closeServer := setupWithStatus(address, modelv1.Status_STATUS_DISK_FULL)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeServer()
			}()
			p.OnAddOrUpdate(getDataNode("node1", address))
			gomega.Eventually(func() int {
				return p.connMgr.ActiveCount()
			}, flags.EventuallyTimeout).Should(gomega.Equal(1))

			bp := p.NewBatchPublisher(15 * time.Second)
			// The second publish takes the failed-node path of the batch publisher.
			for i := 0; i < 2; i++ {
				_, err := bp.Publish(context.Background(), data.TopicTraceWrite,
					bus.NewBatchMessageWithNode(bus.MessageID(i), "node1", &tracev1.InternalWriteRequest{}),
				)
				gomega.Expect(err).Should(gomega.HaveOccurred())
				var ce *common.Error
				gomega.Expect(errors.As(err, &ce)).Should(gomega.BeTrue())
				gomega.Expect(ce).ShouldNot(gomega.BeNil())
				gomega.Expect(ce.Status()).Should(gomega.Equal(modelv1.Status_STATUS_DISK_FULL))
				gomega.Expect(ce.Error()).ShouldNot(gomega.BeEmpty())
			}
			_, err := bp.Close()
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		})

		ginkgo.It("should report a node without a client as not writable with a non-nil error", func() {
			p := newPub()
			defer p.GracefulStop()
			writable, ce := p.checkWritable(context.Background(), "missing", data.TopicTraceWrite)
			gomega.Expect(writable).Should(gomega.BeFalse())
			gomega.Expect(ce).ShouldNot(gomega.BeNil())
			gomega.Expect(ce.Status()).Should(gomega.Equal(modelv1.Status_STATUS_INTERNAL_ERROR))
			gomega.Expect(ce.Error()).Should(gomega.ContainSubstring("no client for node missing"))
		})
	})

	ginkgo.Context("Broadcast", func() {
		ginkgo.It("should broadcast messages", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			closeFn1 := setup(addr1, codes.OK, 200*time.Millisecond)
			closeFn2 := setup(addr2, codes.OK, 10*time.Millisecond)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()
			node1 := getDataNode("node1", addr1)
			p.OnAddOrUpdate(node1)
			node2 := getDataNode("node2", addr2)
			p.OnAddOrUpdate(node2)

			req := &streamv1.QueryRequest{}
			ff, err := p.Broadcast(15*time.Second, data.TopicStreamQuery, bus.NewMessage(bus.MessageID(1), req))
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(ff).Should(gomega.HaveLen(2))
			messages, err := ff[0].GetAll()
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(messages).Should(gomega.HaveLen(1))
		})

		ginkgo.It("should broadcast messages to failed nodes", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			closeFn1 := setup(addr1, codes.OK, 200*time.Millisecond)
			closeFn2 := setup(addr2, codes.Unavailable, 0)
			p := newPubWithNoRetry()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()
			node1 := getDataNode("node1", addr1)
			p.OnAddOrUpdate(node1)
			node2 := getDataNode("node2", addr2)
			p.OnAddOrUpdate(node2)

			ff, err := p.Broadcast(15*time.Second, data.TopicStreamQuery, bus.NewMessage(bus.MessageID(1), &streamv1.QueryRequest{}))
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(ff).Should(gomega.HaveLen(2))
			for i := range ff {
				_, err := ff[i].GetAll()
				ginkgo.GinkgoWriter.Printf("error: %v \n", err)
				if err != nil {
					s, ok := status.FromError(err)
					gomega.Expect(ok).Should(gomega.BeTrue())
					gomega.Expect(s.Code()).Should(gomega.Equal(codes.Unavailable))
					return
				}
			}
			ginkgo.Fail("should not reach here")
		})

		ginkgo.It("should broadcast messages to slow nodes", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			closeFn1 := setup(addr1, codes.OK, 200*time.Millisecond)
			closeFn2 := setup(addr2, codes.OK, 5*time.Second)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()
			node1 := getDataNode("node1", addr1)
			p.OnAddOrUpdate(node1)
			node2 := getDataNode("node2", addr2)
			p.OnAddOrUpdate(node2)

			ff, err := p.Broadcast(3*time.Second, data.TopicStreamQuery, bus.NewMessage(bus.MessageID(1), &streamv1.QueryRequest{}))
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(ff).Should(gomega.HaveLen(2))
			for i := range ff {
				_, err := ff[i].GetAll()
				ginkgo.GinkgoWriter.Printf("error: %v \n", err)
				if err != nil {
					s, ok := status.FromError(err)
					gomega.Expect(ok).Should(gomega.BeTrue())
					gomega.Expect(s.Code()).Should(gomega.Equal(codes.DeadlineExceeded))
					return
				}
			}
			ginkgo.Fail("should not reach here")
		})

		ginkgo.It("should broadcast messages to nodes with empty selector", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			closeFn1 := setup(addr1, codes.OK, 200*time.Millisecond)
			closeFn2 := setup(addr2, codes.OK, 10*time.Millisecond)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()

			group1 := svc
			timeRange := &modelv1.TimeRange{
				Begin: timestamppb.New(time.Now().Add(-time.Hour)),
				End:   timestamppb.New(time.Now()),
			}

			node1Labels := map[string]string{
				"role": "ingest",
				"zone": "east",
			}

			node2Labels := map[string]string{
				"role": "query",
				"zone": "west",
			}

			node1 := getDataNodeWithLabels("node1", addr1, node1Labels)
			p.OnAddOrUpdate(node1)
			node2 := getDataNodeWithLabels("node2", addr2, node2Labels)
			p.OnAddOrUpdate(node2)

			nodeSelectors := map[string][]string{
				group1: {""},
			}

			ff, err := p.Broadcast(15*time.Second, data.TopicStreamQuery,
				bus.NewMessageWithNodeSelectors(bus.MessageID(1), nodeSelectors, timeRange, &streamv1.QueryRequest{}))

			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			// Both nodes should be selected
			gomega.Expect(ff).Should(gomega.HaveLen(2))

			for _, f := range ff {
				messages, err := f.GetAll()
				gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
				gomega.Expect(messages).Should(gomega.HaveLen(1))
			}
		})

		ginkgo.It("should broadcast messages to nodes with specific label selector", func() {
			addr1 := getAddress()
			addr2 := getAddress()
			closeFn1 := setup(addr1, codes.OK, 200*time.Millisecond)
			closeFn2 := setup(addr2, codes.OK, 10*time.Millisecond)
			p := newPub()
			defer func() {
				p.GracefulStop()
				closeFn1()
				closeFn2()
			}()

			group1 := svc
			timeRange := &modelv1.TimeRange{
				Begin: timestamppb.New(time.Now().Add(-time.Hour)),
				End:   timestamppb.New(time.Now()),
			}

			node1Labels := map[string]string{
				"role": "ingest",
				"zone": "east",
			}

			node2Labels := map[string]string{
				"role": "query",
				"zone": "west",
			}

			node1 := getDataNodeWithLabels("node1", addr1, node1Labels)
			p.OnAddOrUpdate(node1)
			node2 := getDataNodeWithLabels("node2", addr2, node2Labels)
			p.OnAddOrUpdate(node2)

			nodeSelectors := map[string][]string{
				group1: {"role=ingest"},
			}

			ff, err := p.Broadcast(15*time.Second, data.TopicStreamQuery,
				bus.NewMessageWithNodeSelectors(bus.MessageID(1), nodeSelectors, timeRange, &streamv1.QueryRequest{}))

			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(ff).Should(gomega.HaveLen(1))

			messages, err := ff[0].GetAll()
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Expect(messages).Should(gomega.HaveLen(1))
		})
	})
})
