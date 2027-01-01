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

package schema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	g "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
)

func schemaDiffWriteStream(ctx context.Context, clients *Clients, group, id string, at time.Time,
	tags []*modelv1.TagFamilyForWrite, revision int64,
) {
	gm.Eventually(func(inner gm.Gomega) {
		writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		writer, writeErr := clients.StreamWriteClient.Write(writeCtx)
		inner.Expect(writeErr).NotTo(gm.HaveOccurred())
		inner.Expect(writer.Send(&streamv1.WriteRequest{
			Metadata: &commonv1.Metadata{Name: "tfm_stream", Group: group, ModRevision: revision},
			Element: &streamv1.ElementValue{
				ElementId: id, Timestamp: timestamppb.New(at.Truncate(time.Millisecond)), TagFamilies: tags,
			},
			MessageId: 1,
		})).To(gm.Succeed())
		inner.Expect(writer.CloseSend()).To(gm.Succeed())
		response, receiveErr := writer.Recv()
		inner.Expect(receiveErr).NotTo(gm.HaveOccurred())
		inner.Expect(response.GetStatus()).To(gm.Equal(modelv1.Status_STATUS_SUCCEED.String()))
		_, endErr := writer.Recv()
		inner.Expect(errors.Is(endErr, io.EOF)).To(gm.BeTrue())
	}, flags.EventuallyTimeout).Should(gm.Succeed())
}

func schemaDiffQueryStream(ctx context.Context, clients *Clients, group string, begin time.Time,
	tags []string, expected int, criteria *modelv1.Criteria,
) []*streamv1.Element {
	var elements []*streamv1.Element
	test.EventuallyConsistently(func() int {
		response, queryErr := clients.StreamWriteClient.Query(ctx, &streamv1.QueryRequest{
			Groups: []string{group}, Name: "tfm_stream", Limit: 10, Criteria: criteria,
			TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(begin), End: timestamppb.New(begin.Add(time.Hour))},
			Projection: &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{
				{Name: tagFamilyMoveSearchableFamily, Tags: tags},
			}},
		})
		if queryErr != nil {
			return -1
		}
		elements = response.GetElements()
		return len(elements)
	}, 5*time.Second, 50*time.Millisecond).Should(gm.Equal(expected))
	return elements
}

func schemaDiffElement(elements []*streamv1.Element, at time.Time) *streamv1.Element {
	for _, element := range elements {
		if element.GetTimestamp().AsTime().Equal(at) {
			return element
		}
	}
	g.Fail("missing element at " + at.String())
	return nil
}

func schemaDiffCreateStream(ctx context.Context, clients *Clients, prefix string) (string, int64) {
	group := fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	_, groupErr := clients.GroupClient.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{
		Group: tagFamilyMoveStreamGroup(group),
	})
	gm.Expect(groupErr).NotTo(gm.HaveOccurred())
	g.DeferCleanup(func() {
		_, deleteErr := clients.GroupClient.Delete(ctx, &databasev1.GroupRegistryServiceDeleteRequest{Group: group, Force: true})
		gm.Expect(deleteErr).NotTo(gm.HaveOccurred())
	})
	response, createErr := clients.StreamRegClient.Create(ctx, &databasev1.StreamRegistryServiceCreateRequest{
		Stream: tagFamilyMoveStreamSpec(group, "tfm_stream"),
	})
	gm.Expect(createErr).NotTo(gm.HaveOccurred())
	gm.Expect(clients.AwaitRevision(ctx, response.GetModRevision(), 10*time.Second)).To(gm.Succeed())
	return group, response.GetModRevision()
}

var _ = g.Describe("Schema diff compatibility", func() {
	g.DescribeTable("observes positional writes across a stream tag layout change",
		func(order []string, oldValues map[string]string, oldNulls []string) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			g.DeferCleanup(cancel)
			clients := NewClients(SharedContext.Connection)
			group, revision := schemaDiffCreateStream(ctx, clients, "diff-order")
			begin := time.Now().Add(-time.Second).Truncate(time.Millisecond)
			schemaDiffWriteStream(ctx, clients, group, "before", begin.Add(time.Millisecond),
				tagFamilyMoveTags("svc-before", "host-before", "region", false), revision)
			before := schemaDiffQueryStream(ctx, clients, group, begin, []string{"svc", "host"}, 1, nil)
			gm.Expect(tagFamilyMoveStringValue(findProjectedTag(before[0].GetTagFamilies(), tagFamilyMoveSearchableFamily, "host"))).To(gm.Equal("host-before"))

			getResponse, getErr := clients.StreamRegClient.Get(ctx, &databasev1.StreamRegistryServiceGetRequest{
				Metadata: &commonv1.Metadata{Group: group, Name: "tfm_stream"},
			})
			gm.Expect(getErr).NotTo(gm.HaveOccurred())
			next := getResponse.GetStream()
			next.TagFamilies[0].Tags = nil
			for _, tag := range order {
				next.TagFamilies[0].Tags = append(next.TagFamilies[0].Tags, &databasev1.TagSpec{Name: tag, Type: databasev1.TagType_TAG_TYPE_STRING})
			}
			updateResponse, updateErr := clients.StreamRegClient.Update(ctx, &databasev1.StreamRegistryServiceUpdateRequest{Stream: next})
			gm.Expect(updateErr).NotTo(gm.HaveOccurred())
			gm.Expect(clients.AwaitRevision(ctx, updateResponse.GetModRevision(), 10*time.Second)).To(gm.Succeed())

			// The revision gate selects the updated schema; omitting TagFamilySpec exercises positional writes.
			schemaDiffWriteStream(ctx, clients, group, "old-writer", begin.Add(2*time.Millisecond),
				tagFamilyMoveTags("svc-old", "host-old", "region", false), updateResponse.GetModRevision())
			newTags := make([]*modelv1.TagValue, 0, len(order))
			for _, tag := range order {
				newTags = append(newTags, tagFamilyMoveStringTag(tag+"-new"))
			}
			schemaDiffWriteStream(ctx, clients, group, "new-writer", begin.Add(3*time.Millisecond),
				[]*modelv1.TagFamilyForWrite{{Tags: newTags}, {Tags: []*modelv1.TagValue{tagFamilyMoveStringTag("region")}}}, updateResponse.GetModRevision())
			elements := schemaDiffQueryStream(ctx, clients, group, begin, order, 3, nil)
			historical := schemaDiffElement(elements, begin.Add(time.Millisecond))
			gm.Expect(tagFamilyMoveStringValue(findProjectedTag(historical.GetTagFamilies(), tagFamilyMoveSearchableFamily, "host"))).To(gm.Equal("host-before"))
			old := schemaDiffElement(elements, begin.Add(2*time.Millisecond))
			for tag, value := range oldValues {
				gm.Expect(tagFamilyMoveStringValue(findProjectedTag(old.GetTagFamilies(), tagFamilyMoveSearchableFamily, tag))).To(gm.Equal(value), tag)
			}
			for _, tag := range oldNulls {
				gm.Expect(tagFamilyMoveNull(findProjectedTag(old.GetTagFamilies(), tagFamilyMoveSearchableFamily, tag))).To(gm.BeTrue(), tag)
			}
			fresh := schemaDiffElement(elements, begin.Add(3*time.Millisecond))
			for _, tag := range order {
				gm.Expect(tagFamilyMoveStringValue(findProjectedTag(fresh.GetTagFamilies(), tagFamilyMoveSearchableFamily, tag))).To(gm.Equal(tag+"-new"), tag)
			}
		},
		g.Entry("append preserves old positions", []string{"svc", "host", "zone"}, map[string]string{"svc": "svc-old", "host": "host-old"}, []string{"zone"}),
		g.Entry("insertion stores the old host under the new tag", []string{"svc", "zone", "host"}, map[string]string{"svc": "svc-old", "zone": "host-old"}, []string{"host"}),
		g.Entry("reordering changes both the entity and host values", []string{"host", "svc"}, map[string]string{"svc": "host-old", "host": "svc-old"}, []string{}),
	)

	g.It("adding an inverted index hides older rows from an indexed filter", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		g.DeferCleanup(cancel)
		clients := NewClients(SharedContext.Connection)
		group, revision := schemaDiffCreateStream(ctx, clients, "diff-index")
		indexRevision := createTagFamilyMoveSvcIndex(ctx, clients, group, "tfm_stream")
		gm.Expect(clients.AwaitRevision(ctx, max(revision, indexRevision), 10*time.Second)).To(gm.Succeed())
		begin := time.Now().Add(-time.Second).Truncate(time.Millisecond)
		schemaDiffWriteStream(ctx, clients, group, "unindexed", begin.Add(time.Millisecond),
			tagFamilyMoveTags("svc-before", "same-host", "region", false), 0)
		schemaDiffQueryStream(ctx, clients, group, begin, []string{"svc", "host"}, 1, nil)

		addedRevision := moveTagFamilyMoveStorageToSearchableIndexes(ctx, clients, group, "tfm_stream")
		gm.Expect(clients.AwaitRevision(ctx, addedRevision, 10*time.Second)).To(gm.Succeed())
		schemaDiffWriteStream(ctx, clients, group, "indexed", begin.Add(2*time.Millisecond),
			tagFamilyMoveTags("svc-after", "same-host", "region", false), 0)
		all := schemaDiffQueryStream(ctx, clients, group, begin, []string{"svc", "host"}, 2, nil)
		oldHost := findProjectedTag(schemaDiffElement(all, begin.Add(time.Millisecond)).GetTagFamilies(), tagFamilyMoveSearchableFamily, "host")
		gm.Expect(tagFamilyMoveStringValue(oldHost)).To(gm.Equal("same-host"))
		filtered := schemaDiffQueryStream(ctx, clients, group, begin, []string{"svc", "host"}, 1, tagFamilyMoveHostCriteria("same-host"))
		gm.Expect(filtered[0].GetTimestamp().AsTime().Equal(begin.Add(2 * time.Millisecond))).To(gm.BeTrue())
	})
})
