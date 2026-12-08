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

package bydbql_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	propertyv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/property/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	. "github.com/apache/skywalking-banyandb/pkg/bydbql"
)

const excludeSpanOnlyTrace = "EXCLUDE_SPAN is only supported for trace queries"

var _ = Describe("WITH clause options (parser)", func() {
	parseWith := func(query string) *GrammarWithClause {
		grammar, err := ParseQuery(query)
		Expect(err).NotTo(HaveOccurred(), query)
		Expect(grammar.Select).NotTo(BeNil())
		return grammar.Select.With
	}

	It("parses WITH EXCLUDE_SPAN", func() {
		with := parseWith("SELECT * FROM TRACE t IN g WITH EXCLUDE_SPAN")
		Expect(with.HasExcludeSpan()).To(BeTrue())
		Expect(with.HasQueryTrace()).To(BeFalse())
	})

	It("keeps WITH QUERY_TRACE alone free of EXCLUDE_SPAN", func() {
		with := parseWith("SELECT * FROM TRACE t IN g WITH QUERY_TRACE")
		Expect(with.HasQueryTrace()).To(BeTrue())
		Expect(with.HasExcludeSpan()).To(BeFalse())
	})

	It("is nil-safe when there is no WITH clause", func() {
		with := parseWith("SELECT * FROM TRACE t IN g")
		Expect(with).To(BeNil())
		Expect(with.HasQueryTrace()).To(BeFalse())
		Expect(with.HasExcludeSpan()).To(BeFalse())
	})

	DescribeTable("accepts both options in either order and in any case",
		func(query string) {
			with := parseWith(query)
			Expect(with.HasQueryTrace()).To(BeTrue())
			Expect(with.HasExcludeSpan()).To(BeTrue())
		},
		Entry("trace first", "SELECT * FROM TRACE t IN g WITH QUERY_TRACE, EXCLUDE_SPAN"),
		Entry("span first", "SELECT * FROM TRACE t IN g WITH EXCLUDE_SPAN, QUERY_TRACE"),
		Entry("lower case", "SELECT * FROM TRACE t IN g with query_trace, exclude_span"),
		Entry("mixed case", "SELECT * FROM TRACE t IN g With Exclude_Span , Query_Trace"),
	)

	It("accepts lower and mixed case for a single option", func() {
		Expect(parseWith("SELECT * FROM TRACE t IN g with exclude_span").HasExcludeSpan()).To(BeTrue())
		Expect(parseWith("SELECT * FROM TRACE t IN g With Exclude_Span").HasExcludeSpan()).To(BeTrue())
	})

	It("accepts WITH between ORDER BY and LIMIT/OFFSET", func() {
		grammar, err := ParseQuery("SELECT * FROM TRACE t IN g TIME > '-1h' ORDER BY duration DESC WITH EXCLUDE_SPAN LIMIT 10 OFFSET 5")
		Expect(err).NotTo(HaveOccurred())
		Expect(grammar.Select.With.HasExcludeSpan()).To(BeTrue())
		Expect(grammar.Select.OrderBy).NotTo(BeNil())
		Expect(grammar.Select.Limit.Value).To(Equal(10))
		Expect(grammar.Select.Offset.Value).To(Equal(5))
	})

	DescribeTable("rejects a repeated option and names it",
		func(query, duplicate string) {
			_, err := ParseQuery(query)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("duplicate WITH option " + duplicate))
		},
		Entry("EXCLUDE_SPAN twice", "SELECT * FROM TRACE t IN g WITH EXCLUDE_SPAN, EXCLUDE_SPAN", "EXCLUDE_SPAN"),
		Entry("QUERY_TRACE twice", "SELECT * FROM TRACE t IN g WITH QUERY_TRACE, QUERY_TRACE", "QUERY_TRACE"),
		Entry("differing case", "SELECT * FROM TRACE t IN g WITH exclude_span, QUERY_TRACE, Exclude_Span", "EXCLUDE_SPAN"),
		Entry("SHOW TOP", "SHOW TOP 3 FROM MEASURE m IN g TIME > '-1h' WITH QUERY_TRACE, QUERY_TRACE", "QUERY_TRACE"),
	)

	DescribeTable("rejects malformed WITH clauses",
		func(query string) {
			_, err := ParseQuery(query)
			Expect(err).To(HaveOccurred())
		},
		Entry("WITH alone", "SELECT * FROM TRACE t IN g WITH"),
		Entry("trailing comma", "SELECT * FROM TRACE t IN g WITH EXCLUDE_SPAN,"),
		Entry("missing comma", "SELECT * FROM TRACE t IN g WITH EXCLUDE_SPAN QUERY_TRACE"),
		Entry("WITH after LIMIT", "SELECT * FROM TRACE t IN g LIMIT 5 WITH EXCLUDE_SPAN"),
		Entry("unknown option", "SELECT * FROM TRACE t IN g WITH NO_SPAN"),
	)

	It("parses EXCLUDE_SPAN with a LIMIT placeholder", func() {
		with := parseWith("SELECT * FROM TRACE t IN g WITH EXCLUDE_SPAN LIMIT ?")
		Expect(with.HasExcludeSpan()).To(BeTrue())
	})
})

var _ = Describe("WITH clause options (transformer)", func() {
	var transformer *Transformer

	BeforeEach(func() {
		ctrl := gomock.NewController(GinkgoT())
		streamRegistry := schema.NewMockStream(ctrl)
		streamRegistry.EXPECT().GetStream(gomock.Any(), gomock.Any()).Return(equivalenceStream(), nil).AnyTimes()
		measureRegistry := schema.NewMockMeasure(ctrl)
		measureRegistry.EXPECT().GetMeasure(gomock.Any(), gomock.Any()).Return(&databasev1.Measure{
			Metadata: &commonv1.Metadata{Name: "svc_metrics", Group: "default"},
			TagFamilies: []*databasev1.TagFamilySpec{{
				Name: "default",
				Tags: []*databasev1.TagSpec{{Name: "service", Type: databasev1.TagType_TAG_TYPE_STRING}},
			}},
			Fields: []*databasev1.FieldSpec{{Name: "value", FieldType: databasev1.FieldType_FIELD_TYPE_INT}},
		}, nil).AnyTimes()
		propertyRegistry := schema.NewMockProperty(ctrl)
		propertyRegistry.EXPECT().GetProperty(gomock.Any(), gomock.Any()).Return(&databasev1.Property{
			Metadata: &commonv1.Metadata{Name: "sw_prop", Group: "default"},
			Tags:     []*databasev1.TagSpec{{Name: "env", Type: databasev1.TagType_TAG_TYPE_STRING}},
		}, nil).AnyTimes()
		traceRegistry := schema.NewMockTrace(ctrl)
		traceRegistry.EXPECT().GetTrace(gomock.Any(), gomock.Any()).Return(&databasev1.Trace{
			Metadata: &commonv1.Metadata{Name: "sw_trace", Group: "default"},
			Tags: []*databasev1.TraceTagSpec{
				{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "duration", Type: databasev1.TagType_TAG_TYPE_INT},
			},
			TraceIdTagName: "trace_id",
		}, nil).AnyTimes()
		topNRegistry := schema.NewMockTopNAggregation(ctrl)
		topNRegistry.EXPECT().GetTopNAggregation(gomock.Any(), gomock.Any()).Return(&databasev1.TopNAggregation{
			Metadata:      &commonv1.Metadata{Name: "svc_topn", Group: "default"},
			SourceMeasure: &commonv1.Metadata{Name: "svc_metrics", Group: "default"},
		}, nil).AnyTimes()
		repo := metadata.NewMockRepo(ctrl)
		repo.EXPECT().StreamRegistry().AnyTimes().Return(streamRegistry)
		repo.EXPECT().MeasureRegistry().AnyTimes().Return(measureRegistry)
		repo.EXPECT().PropertyRegistry().AnyTimes().Return(propertyRegistry)
		repo.EXPECT().TraceRegistry().AnyTimes().Return(traceRegistry)
		repo.EXPECT().TopNAggregationRegistry().AnyTimes().Return(topNRegistry)
		transformer = NewTransformer(repo)
	})

	transformResult := func(query string) (*TransformResult, error) {
		grammar, err := ParseQuery(query)
		Expect(err).NotTo(HaveOccurred(), query)
		Expect(BindParams(grammar, nil)).To(Succeed(), query)
		return transformer.Transform(context.Background(), grammar)
	}
	traceRequest := func(query string) *tracev1.QueryRequest {
		result, err := transformResult(query)
		Expect(err).NotTo(HaveOccurred(), query)
		request, ok := result.QueryRequest.(*tracev1.QueryRequest)
		Expect(ok).To(BeTrue())
		return request
	}

	const traceBase = "SELECT * FROM TRACE sw_trace IN default TIME > '-30m'"

	It("maps WITH EXCLUDE_SPAN to exclude_span on a trace query", func() {
		request := traceRequest(traceBase + " WITH EXCLUDE_SPAN")
		Expect(request.GetExcludeSpan()).To(BeTrue())
		Expect(request.GetTrace()).To(BeFalse())
	})

	It("leaves exclude_span false without the option", func() {
		Expect(traceRequest(traceBase).GetExcludeSpan()).To(BeFalse())
	})

	It("maps both options together", func() {
		request := traceRequest(traceBase + " WITH QUERY_TRACE, EXCLUDE_SPAN")
		Expect(request.GetTrace()).To(BeTrue())
		Expect(request.GetExcludeSpan()).To(BeTrue())
	})

	It("maps WITH QUERY_TRACE alone to trace only", func() {
		request := traceRequest(traceBase + " WITH QUERY_TRACE")
		Expect(request.GetTrace()).To(BeTrue())
		Expect(request.GetExcludeSpan()).To(BeFalse())
	})

	DescribeTable("changes no other request field",
		func(prefix, suffix string) {
			plain := traceRequest(prefix + " " + suffix)
			excluded := traceRequest(prefix + " WITH EXCLUDE_SPAN " + suffix)
			Expect(excluded.GetExcludeSpan()).To(BeTrue())
			Expect(plain.GetExcludeSpan()).To(BeFalse())
			excluded = proto.Clone(excluded).(*tracev1.QueryRequest)
			excluded.ExcludeSpan = false
			// The time range derives from the clock, so each parse may differ by a few nanoseconds.
			Expect(excluded).To(BeComparableTo(plain, protocmp.Transform(), protocmp.IgnoreFields(&tracev1.QueryRequest{}, "time_range")))
		},
		Entry("where, order by, limit and offset",
			"SELECT trace_id, service_id FROM TRACE sw_trace IN default TIME > '-30m' WHERE service_id = 'webapp' ORDER BY duration DESC",
			"LIMIT 20 OFFSET 10"),
		Entry("stages", "SELECT * FROM TRACE sw_trace IN default ON warm, cold STAGES TIME > '-30m'", "LIMIT 5"),
		Entry("multiple groups", "SELECT () FROM TRACE sw_trace IN (default, other) TIME > '-30m'", ""),
	)

	It("rejects EXCLUDE_SPAN on a stream query", func() {
		_, err := transformResult("SELECT * FROM STREAM sw IN default TIME > '-30m' WITH EXCLUDE_SPAN")
		Expect(err).To(MatchError(excludeSpanOnlyTrace))
	})

	It("rejects EXCLUDE_SPAN on a measure query", func() {
		_, err := transformResult("SELECT service, value FROM MEASURE svc_metrics IN default TIME > '-30m' WITH EXCLUDE_SPAN")
		Expect(err).To(MatchError(excludeSpanOnlyTrace))
	})

	It("rejects EXCLUDE_SPAN on a measure query compiled through the typed measure path", func() {
		prepared, err := Prepare("SELECT service, value FROM MEASURE svc_metrics IN default TIME > '-30m' WITH QUERY_TRACE, EXCLUDE_SPAN")
		Expect(err).NotTo(HaveOccurred())
		_, err = transformer.CompileMeasure(context.Background(), prepared)
		Expect(err).To(HaveOccurred())
		Expect(err).To(MatchError(ErrInvalidMeasureQuery))
		Expect(err.Error()).To(ContainSubstring(excludeSpanOnlyTrace))
	})

	It("rejects EXCLUDE_SPAN on a property query", func() {
		_, err := transformResult("SELECT env FROM PROPERTY sw_prop IN default WITH EXCLUDE_SPAN")
		Expect(err).To(MatchError(excludeSpanOnlyTrace))
	})

	It("parses but rejects EXCLUDE_SPAN on SHOW TOP at transform time", func() {
		_, err := ParseQuery("SHOW TOP 3 FROM MEASURE svc_topn IN default TIME > '-30m' WITH EXCLUDE_SPAN")
		Expect(err).NotTo(HaveOccurred())
		_, err = transformResult("SHOW TOP 3 FROM MEASURE svc_topn IN default TIME > '-30m' WITH EXCLUDE_SPAN")
		Expect(err).To(MatchError(excludeSpanOnlyTrace))
	})

	It("keeps the flag on a prepared trace query bound twice", func() {
		prepared, err := Prepare(traceBase + " WITH EXCLUDE_SPAN LIMIT ?")
		Expect(err).NotTo(HaveOccurred())
		for _, limit := range []int64{3, 7} {
			bound, bindErr := prepared.Bind([]*modelv1.TagValue{intParam(limit)})
			Expect(bindErr).NotTo(HaveOccurred())
			result, transformErr := transformer.TransformBound(context.Background(), bound)
			Expect(transformErr).NotTo(HaveOccurred())
			request := result.QueryRequest.(*tracev1.QueryRequest)
			Expect(request.GetExcludeSpan()).To(BeTrue())
			Expect(int64(request.GetLimit())).To(Equal(limit))
		}
	})

	It("still maps WITH QUERY_TRACE to trace on every query type", func() {
		stream, err := transformResult("SELECT * FROM STREAM sw IN default TIME > '-30m' WITH QUERY_TRACE")
		Expect(err).NotTo(HaveOccurred())
		Expect(stream.QueryRequest.(*streamv1.QueryRequest).GetTrace()).To(BeTrue())

		measure, err := transformResult("SELECT service, value FROM MEASURE svc_metrics IN default TIME > '-30m' WITH QUERY_TRACE")
		Expect(err).NotTo(HaveOccurred())
		Expect(measure.QueryRequest.(*measurev1.QueryRequest).GetTrace()).To(BeTrue())

		property, err := transformResult("SELECT env FROM PROPERTY sw_prop IN default WITH QUERY_TRACE")
		Expect(err).NotTo(HaveOccurred())
		Expect(property.QueryRequest.(*propertyv1.QueryRequest).GetTrace()).To(BeTrue())

		topN, err := transformResult("SHOW TOP 3 FROM MEASURE svc_topn IN default TIME > '-30m' WITH QUERY_TRACE")
		Expect(err).NotTo(HaveOccurred())
		Expect(topN.QueryRequest.(*measurev1.TopNRequest).GetTrace()).To(BeTrue())
	})
})
