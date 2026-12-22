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

// Package data is used to test the trace service.
package data

import (
	"bytes"
	"context"
	"embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/go-cmp/cmp"
	g "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"
	grpclib "google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
	"sigs.k8s.io/yaml"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	metadata "github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

//go:embed input/*.yml
var inputFS embed.FS

//go:embed want/*.yml
var wantFS embed.FS

//go:embed input/*.ql
var qlFS embed.FS

//go:embed testdata/*.json
var dataFS embed.FS

// collectWriteStatuses drains a write stream to EOF and returns the status string of every
// response, in receive order. Callers must open Write with a deadline so a stalled Recv
// cannot hang forever.
func collectWriteStatuses(writeClient tracev1.TraceService_WriteClient) []string {
	var statuses []string
	for {
		ack, recvErr := writeClient.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		gm.Expect(recvErr).NotTo(gm.HaveOccurred())
		statuses = append(statuses, ack.GetStatus())
	}
	return statuses
}

// expectWriteSucceeded drains writeClient and asserts every row in this write attempt
// succeeded. A schema barrier is only a hint under eventual consistency: the liaison's
// own write cache can still lag it for a moment, so a write that races that lag is
// refused by status (e.g. STATUS_NOT_FOUND), not a stream error. Call this from inside a
// gm.Eventually so that refusal is retried; only a refusal that persists past
// flags.EventuallyTimeout, or a batch that is only partially accepted (gm.StopTrying —
// resending would duplicate the already-accepted rows), is a real failure.
func expectWriteSucceeded(innerGm gm.Gomega, writeClient tracev1.TraceService_WriteClient) {
	statuses := collectWriteStatuses(writeClient)
	innerGm.Expect(statuses).NotTo(gm.BeEmpty())
	succeeded := 0
	for _, writeStatus := range statuses {
		if writeStatus == modelv1.Status_STATUS_SUCCEED.String() {
			succeeded++
		}
	}
	if succeeded > 0 && succeeded < len(statuses) {
		gm.StopTrying(fmt.Sprintf("trace write partially rejected; statuses=%v", statuses)).Now()
	}
	innerGm.Expect(succeeded).To(gm.Equal(len(statuses)), "trace write rejected; statuses=%v", statuses)
}

// VerifyFn verify whether the query response matches the wanted result.
var VerifyFn = func(innerGm gm.Gomega, sharedContext helpers.SharedContext, args helpers.Args) {
	i, err := inputFS.ReadFile("input/" + args.Input + ".yml")
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	query := &tracev1.QueryRequest{}
	helpers.UnmarshalYAML(i, query)
	if !args.WantErr {
		verifyQLWithRequest(innerGm, args, query, sharedContext.Connection)
	}
	query.TimeRange = helpers.TimeRange(args, sharedContext)
	query.Stages = args.Stages
	c := tracev1.NewTraceServiceClient(sharedContext.Connection)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := c.Query(ctx, query)
	if args.WantErr {
		if err == nil {
			g.Fail("expect error")
		}
		return
	}
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), query.String())
	if args.WantEmpty {
		innerGm.Expect(resp.Traces).To(gm.BeEmpty(), func() string {
			var j []byte
			j, err = MarshalToJSONWithStringBytes(resp)
			if err != nil {
				return err.Error()
			}
			var y []byte
			y, err = yaml.JSONToYAML(j)
			if err != nil {
				return err.Error()
			}
			return string(y)
		})
		return
	}
	if !expectWanted(innerGm, args, resp) {
		return
	}
	query.Trace = true
	resp, err = c.Query(ctx, query)
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(resp.TraceQueryResult).NotTo(gm.BeNil())
	innerGm.Expect(resp.TraceQueryResult.GetSpans()).NotTo(gm.BeEmpty())
}

// expectWanted compares resp with the wanted result of args. It normalizes the order of the spans of resp in place.
func expectWanted(innerGm gm.Gomega, args helpers.Args, resp *tracev1.QueryResponse) bool {
	if args.Want == "" {
		args.Want = args.Input
	}
	ww, err := wantFS.ReadFile("want/" + args.Want + ".yml")
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	want := &tracev1.QueryResponse{}
	unmarshalYAMLWithSpanEncoding(ww, want)
	for i := range want.Traces {
		slices.SortFunc(want.Traces[i].Spans, compareSpans)
	}
	for i := range resp.Traces {
		slices.SortFunc(resp.Traces[i].Spans, compareSpans)
	}

	if args.DisOrder {
		// Sort traces by first span's tag for consistency
		slices.SortFunc(want.Traces, func(a, b *tracev1.Trace) int {
			if len(a.Spans) > 0 && len(b.Spans) > 0 && len(a.Spans[0].Tags) > 0 && len(b.Spans[0].Tags) > 0 {
				return strings.Compare(a.Spans[0].Tags[0].Value.GetStr().GetValue(), b.Spans[0].Tags[0].Value.GetStr().GetValue())
			}
			return 0
		})
		slices.SortFunc(resp.Traces, func(a, b *tracev1.Trace) int {
			if len(a.Spans) > 0 && len(b.Spans) > 0 && len(a.Spans[0].Tags) > 0 && len(b.Spans[0].Tags) > 0 {
				return strings.Compare(a.Spans[0].Tags[0].Value.GetStr().GetValue(), b.Spans[0].Tags[0].Value.GetStr().GetValue())
			}
			return 0
		})
		// Sort spans within each trace for consistent ordering
		for _, trace := range want.Traces {
			slices.SortFunc(trace.Spans, func(a, b *tracev1.Span) int {
				if len(a.Tags) > 0 && len(b.Tags) > 0 {
					return strings.Compare(a.Tags[0].Value.GetStr().GetValue(), b.Tags[0].Value.GetStr().GetValue())
				}
				return 0
			})
		}
		for _, trace := range resp.Traces {
			slices.SortFunc(trace.Spans, func(a, b *tracev1.Span) int {
				if len(a.Tags) > 0 && len(b.Tags) > 0 {
					return strings.Compare(a.Tags[0].Value.GetStr().GetValue(), b.Tags[0].Value.GetStr().GetValue())
				}
				return 0
			})
		}
	}
	var extra []cmp.Option
	extra = append(extra, protocmp.IgnoreUnknown(),
		protocmp.Transform())
	return innerGm.Expect(cmp.Equal(resp, want,
		extra...)).
		To(gm.BeTrue(), func() string {
			var j []byte
			j, err = MarshalToJSONWithStringBytes(resp)
			if err != nil {
				return err.Error()
			}
			var y []byte
			y, err = yaml.JSONToYAML(j)
			if err != nil {
				return err.Error()
			}
			return string(y)
		})
}

// compareSpans orders spans by their bytes, then by span ID, which tells apart spans whose bytes were excluded.
func compareSpans(a, b *tracev1.Span) int {
	if c := bytes.Compare(a.Span, b.Span); c != 0 {
		return c
	}
	return strings.Compare(a.SpanId, b.SpanId)
}

// qlExcludeSpanWindow is the relative window of exclude_span.ql.
const qlExcludeSpanWindow = 15 * time.Minute

// readQL returns the BydbQL statement of args, with its stages, and the parameters of the statement.
func readQL(innerGm gm.Gomega, args helpers.Args) (string, []*modelv1.TagValue) {
	qlContent, err := qlFS.ReadFile("input/" + args.Input + ".ql")
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	qlQueryStr, qlParams, err := helpers.ExtractQL(string(qlContent))
	innerGm.Expect(err).NotTo(gm.HaveOccurred())

	// Auto-inject stages clause if args.Stages is not empty
	if len(args.Stages) > 0 {
		stageClause := " ON " + strings.Join(args.Stages, ", ") + " STAGES"
		// Use regex to find and replace IN clause with groups
		// Pattern: IN followed by groups (with or without parentheses)
		re := regexp.MustCompile(`(?i)\s+IN\s+(\([^)]+\)|[a-zA-Z0-9_-]+(?:\s*,\s*[a-zA-Z0-9_-]+)*)`)
		qlQueryStr = re.ReplaceAllString(qlQueryStr, " IN $1"+stageClause)
	}
	return qlQueryStr, qlParams
}

func verifyQLWithRequest(innerGm gm.Gomega, args helpers.Args, yamlQuery *tracev1.QueryRequest, conn *grpclib.ClientConn) {
	qlQueryStr, qlParams := readQL(innerGm, args)

	ctrl := gomock.NewController(g.GinkgoT())
	defer ctrl.Finish()

	mockRepo := metadata.NewMockRepo(ctrl)
	trace := schema.NewMockTrace(ctrl)
	trace.EXPECT().GetTrace(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, metadata *commonv1.Metadata) (*databasev1.Trace, error) {
		client := databasev1.NewTraceRegistryServiceClient(conn)
		resp, getErr := client.Get(ctx, &databasev1.TraceRegistryServiceGetRequest{Metadata: metadata})
		if getErr != nil {
			return nil, getErr
		}
		return resp.GetTrace(), nil
	}).AnyTimes()
	mockRepo.EXPECT().TraceRegistry().AnyTimes().Return(trace)

	parsed, errStrs := bydbql.ParseQuery(qlQueryStr)
	innerGm.Expect(errStrs).To(gm.BeNil())
	innerGm.Expect(bydbql.BindParams(parsed, qlParams)).To(gm.Succeed())

	transformer := bydbql.NewTransformer(mockRepo)
	transformCtx, transformCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer transformCancel()
	result, err := transformer.Transform(transformCtx, parsed)
	innerGm.Expect(err).NotTo(gm.HaveOccurred())

	qlQuery, ok := result.QueryRequest.(*tracev1.QueryRequest)
	innerGm.Expect(ok).To(gm.BeTrue())

	equal := cmp.Equal(qlQuery, yamlQuery,
		protocmp.IgnoreUnknown(),
		protocmp.IgnoreFields(&tracev1.QueryRequest{}, "time_range", "stages"),
		protocmp.Transform())
	if !equal {
		qlQuery.TimeRange = nil
	}
	innerGm.Expect(equal).To(gm.BeTrue(), "QL:\n%s\nYAML:\n%s", qlQuery.String(), yamlQuery.String())

	bydbqlClient := bydbqlv1.NewBydbQLServiceClient(conn)
	qlCtx, qlCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer qlCancel()
	bydbqlResp, err := bydbqlClient.Query(qlCtx, &bydbqlv1.QueryRequest{
		Query:  qlQueryStr,
		Params: qlParams,
	})
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(bydbqlResp).NotTo(gm.BeNil())
	traceResult, ok := bydbqlResp.Result.(*bydbqlv1.QueryResponse_TraceResult)
	innerGm.Expect(ok).To(gm.BeTrue())
	if yamlQuery.GetExcludeSpan() {
		// WITH EXCLUDE_SPAN must reach the engine: span bytes are empty while span IDs stay. The .ql input fixes its own
		// relative window (TIME > '-15m'), so rows are required only when this suite's data falls inside it; a suite
		// that seeds older data (cold stage) legitimately returns none.
		if yamlQuery.GetTimeRange().GetEnd().AsTime().After(time.Now().Add(-qlExcludeSpanWindow)) {
			innerGm.Expect(traceResult.TraceResult.GetTraces()).NotTo(gm.BeEmpty())
		}
		for _, trace := range traceResult.TraceResult.GetTraces() {
			innerGm.Expect(trace.GetSpans()).NotTo(gm.BeEmpty())
			for _, span := range trace.GetSpans() {
				innerGm.Expect(span.GetSpan()).To(gm.BeEmpty())
				innerGm.Expect(span.GetSpanId()).NotTo(gm.BeEmpty())
			}
		}
	}
}

func loadData(stream tracev1.TraceService_WriteClient, metadata *commonv1.Metadata, dataFile string, baseTime time.Time, interval time.Duration, version *uint64) {
	var templates []interface{}
	content, err := dataFS.ReadFile("testdata/" + dataFile)
	gm.Expect(err).ShouldNot(gm.HaveOccurred())
	gm.Expect(json.Unmarshal(content, &templates)).ShouldNot(gm.HaveOccurred())
	gm.Expect(version).NotTo(gm.BeNil(), "version must be provided")

	for _, template := range templates {
		templateMap, ok := template.(map[string]interface{})
		gm.Expect(ok).To(gm.BeTrue())
		spanData, ok := templateMap["span"].(string)
		gm.Expect(ok).To(gm.BeTrue())
		tagsData, ok := templateMap["tags"].([]interface{})
		gm.Expect(ok).To(gm.BeTrue())

		var tagValues []*modelv1.TagValue
		for _, tag := range tagsData {
			tagBytes, marshalErr := json.Marshal(tag)
			gm.Expect(marshalErr).ShouldNot(gm.HaveOccurred())
			tagValue := &modelv1.TagValue{}
			gm.Expect(protojson.Unmarshal(tagBytes, tagValue)).ShouldNot(gm.HaveOccurred())
			tagValues = append(tagValues, tagValue)
		}
		timestamp := baseTime.Add(interval * time.Duration(*version))
		timestampTag := &modelv1.TagValue{
			Value: &modelv1.TagValue_Timestamp{
				Timestamp: timestamppb.New(timestamp),
			},
		}
		tagValues = append(tagValues, timestampTag)

		errInner := stream.Send(&tracev1.WriteRequest{
			Metadata: metadata,
			Tags:     tagValues,
			Span:     []byte(spanData),
			Version:  *version,
		})
		*version++
		gm.Expect(errInner).ShouldNot(gm.HaveOccurred())
	}
}

func loadDataWithSpec(stream tracev1.TraceService_WriteClient, md *commonv1.Metadata, dataFile string,
	baseTime time.Time, interval time.Duration, spec *tracev1.TagSpec, version *uint64,
) {
	var templates []interface{}
	content, err := dataFS.ReadFile("testdata/" + dataFile)
	gm.Expect(err).ShouldNot(gm.HaveOccurred())
	gm.Expect(json.Unmarshal(content, &templates)).ShouldNot(gm.HaveOccurred())
	gm.Expect(version).NotTo(gm.BeNil(), "version must be provided")

	isFirst := true
	for i, template := range templates {
		templateMap, ok := template.(map[string]interface{})
		gm.Expect(ok).To(gm.BeTrue())
		spanData, ok := templateMap["span"].(string)
		gm.Expect(ok).To(gm.BeTrue())
		tagsData, ok := templateMap["tags"].([]interface{})
		gm.Expect(ok).To(gm.BeTrue())

		var tagValues []*modelv1.TagValue
		for _, tag := range tagsData {
			tagBytes, marshalErr := json.Marshal(tag)
			gm.Expect(marshalErr).ShouldNot(gm.HaveOccurred())
			tagValue := &modelv1.TagValue{}
			gm.Expect(protojson.Unmarshal(tagBytes, tagValue)).ShouldNot(gm.HaveOccurred())
			tagValues = append(tagValues, tagValue)
		}
		tagValues = append(tagValues, &modelv1.TagValue{
			Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(baseTime.Add(time.Duration(i) * interval))},
		})

		req := &tracev1.WriteRequest{Tags: tagValues, Span: []byte(spanData), Version: *version}
		*version++
		if isFirst {
			req.Metadata = md
			req.TagSpec = spec
			isFirst = false
		}
		gm.Expect(stream.Send(req)).Should(gm.Succeed())
	}
}

// Write writes trace data to the database.
func Write(conn *grpclib.ClientConn, name string, baseTime time.Time, interval time.Duration) {
	WriteToGroup(conn, name, "test-trace-group", name, baseTime, interval)
}

// SeedAll writes all trace fixtures used by the integration suite.
func SeedAll(conn *grpclib.ClientConn, baseTime time.Time, interval time.Duration) {
	WriteToGroup(conn, "sw", "test-trace-group", "sw", baseTime, interval)
	// Seed trace data in a fully expired segment, well past the
	// "test-trace-group" group's 3-day TTL. It must never surface in query
	// results: it backs the "excludes data expired beyond TTL" case, which fails
	// without the retention filter that drops fully expired segments.
	WriteToGroup(conn, "sw", "test-trace-group", "sw", baseTime.AddDate(0, 0, -6), interval)
	WriteToGroup(conn, "zipkin", "zipkinTrace", "zipkin", baseTime, interval)
	WriteToGroup(conn, "sw_binary", "binaryTrace", "sw_binary", baseTime, interval)
	WriteToGroup(conn, "sw", "test-trace-updated", "sw_updated", baseTime.Add(time.Minute), interval)
	time.Sleep(2 * time.Second)
	WriteToGroup(conn, "sw", "test-trace-group", "sw_mixed_traces", baseTime.Add(time.Minute), interval)
	WriteMixed(conn, baseTime.Add(2*time.Minute), interval,
		WriteSpec{
			Metadata: &commonv1.Metadata{Name: "sw", Group: "test-trace-spec"},
			DataFile: "sw_schema_order.json",
		},
		WriteSpec{
			Spec: &tracev1.TagSpec{
				TagNames: []string{"trace_id", "state", "service_id", "service_instance_id", "endpoint_id", "duration", "span_id", "timestamp"},
			},
			DataFile: "sw_spec_order.json",
		},
		WriteSpec{
			Metadata: &commonv1.Metadata{Name: "sw", Group: "test-trace-spec2"},
			Spec: &tracev1.TagSpec{
				TagNames: []string{"span_id", "duration", "endpoint_id", "service_instance_id", "service_id", "state", "trace_id", "timestamp"},
			},
			DataFile: "sw_spec_order2.json",
		})
}

// WriteToGroup writes trace data to a specific group.
func WriteToGroup(conn *grpclib.ClientConn, name, group, fileName string, baseTime time.Time, interval time.Duration) {
	metadata := &commonv1.Metadata{
		Name:  name,
		Group: group,
	}
	schema := databasev1.NewTraceRegistryServiceClient(conn)
	resp, err := schema.Get(context.Background(), &databasev1.TraceRegistryServiceGetRequest{Metadata: metadata})
	// Get reads the schema server, not a liaison's write cache, so a failure here is
	// not the liaison-cache-lag race this function's write retries guard against — it
	// more likely means a genuine test bug (wrong name/group, or called before the
	// schema was created), so fail loudly instead of silently no-oping the write.
	gm.Expect(err).NotTo(gm.HaveOccurred())
	metadata = resp.GetTrace().GetMetadata()

	c := tracev1.NewTraceServiceClient(conn)
	// The registry Get above reads the schema server, not this liaison's own write
	// cache, which can still lag it for a moment; a write that races that lag is
	// refused by status rather than a stream error. Retry the whole attempt (a fresh
	// stream, the send, and the drain) together.
	gm.Eventually(func(innerGm gm.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), flags.EventuallyTimeout)
		defer cancel()
		writeClient, writeErr := c.Write(ctx)
		innerGm.Expect(writeErr).NotTo(gm.HaveOccurred())
		version := uint64(1)
		loadData(writeClient, metadata, fmt.Sprintf("%s.json", fileName), baseTime, interval, &version)
		innerGm.Expect(writeClient.CloseSend()).To(gm.Succeed())
		expectWriteSucceeded(innerGm, writeClient)
	}, flags.EventuallyTimeout).Should(gm.Succeed())
}

// WriteSpec defines the specification for writing trace data.
type WriteSpec struct {
	Metadata *commonv1.Metadata
	Spec     *tracev1.TagSpec
	DataFile string
}

// WriteMixed writes trace data in schema order first, and then in spec order.
func WriteMixed(conn *grpclib.ClientConn, baseTime time.Time, interval time.Duration, writeSpecs ...WriteSpec) {
	schemaClient := databasev1.NewTraceRegistryServiceClient(conn)
	c := tracev1.NewTraceServiceClient(conn)

	// The liaison's write cache can still lag a schema barrier, refusing a write by
	// status rather than a stream error, so the whole attempt (a fresh stream, every
	// schema Get and loadData/loadDataWithSpec call, and the drain) is retried together.
	gm.Eventually(func(innerGm gm.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), flags.EventuallyTimeout)
		defer cancel()
		writeClient, err := c.Write(ctx)
		innerGm.Expect(err).NotTo(gm.HaveOccurred())

		var currentMd *commonv1.Metadata
		version := uint64(1)
		currentTime := baseTime
		for idx, ws := range writeSpecs {
			if ws.Metadata != nil {
				resp, getErr := schemaClient.Get(ctx, &databasev1.TraceRegistryServiceGetRequest{Metadata: ws.Metadata})
				innerGm.Expect(getErr).NotTo(gm.HaveOccurred())
				currentMd = resp.GetTrace().GetMetadata()
			}
			innerGm.Expect(currentMd).NotTo(gm.BeNil(), "first WriteSpec must have Metadata")

			var templates []interface{}
			content, readErr := dataFS.ReadFile("testdata/" + ws.DataFile)
			innerGm.Expect(readErr).ShouldNot(gm.HaveOccurred())
			innerGm.Expect(json.Unmarshal(content, &templates)).ShouldNot(gm.HaveOccurred())

			if idx == 0 {
				loadData(writeClient, currentMd, ws.DataFile, currentTime, interval, &version)
			} else {
				var mdToSend *commonv1.Metadata
				if ws.Metadata != nil {
					mdToSend = currentMd
				}
				loadDataWithSpec(writeClient, mdToSend, ws.DataFile, currentTime, interval, ws.Spec, &version)
			}
			currentTime = currentTime.Add(time.Duration(len(templates)) * interval)
		}

		innerGm.Expect(writeClient.CloseSend()).To(gm.Succeed())
		expectWriteSucceeded(innerGm, writeClient)
	}, flags.EventuallyTimeout).Should(gm.Succeed())
}

// unmarshalYAMLWithSpanEncoding decodes YAML with special handling for span data.
// It converts plain strings in the YAML to base64 encoded strings before protobuf unmarshaling.
func unmarshalYAMLWithSpanEncoding(yamlData []byte, response *tracev1.QueryResponse) {
	// First convert YAML to JSON
	j, err := yaml.YAMLToJSON(yamlData)
	gm.Expect(err).NotTo(gm.HaveOccurred())

	// Parse JSON to modify span fields
	var jsonData map[string]interface{}
	err = json.Unmarshal(j, &jsonData)
	gm.Expect(err).NotTo(gm.HaveOccurred())

	// Convert span strings to base64 in traces structure
	if traces, ok := jsonData["traces"].([]interface{}); ok {
		for _, traceInterface := range traces {
			if trace, ok := traceInterface.(map[string]interface{}); ok {
				if spans, ok := trace["spans"].([]interface{}); ok {
					for _, spanInterface := range spans {
						if span, ok := spanInterface.(map[string]interface{}); ok {
							if spanValue, ok := span["span"].(string); ok {
								// Encode the plain string as base64
								span["span"] = base64.StdEncoding.EncodeToString([]byte(spanValue))
							}
						}
					}
				}
			}
		}
	}

	// Convert back to JSON
	modifiedJSON, err := json.Marshal(jsonData)
	gm.Expect(err).NotTo(gm.HaveOccurred())

	// Finally unmarshal to protobuf
	gm.Expect(protojson.Unmarshal(modifiedJSON, response)).To(gm.Succeed())
}

// MarshalToJSONWithStringBytes marshals the QueryResponse to JSON with []byte fields as strings instead of base64.
func MarshalToJSONWithStringBytes(resp *tracev1.QueryResponse) ([]byte, error) {
	// First marshal to JSON using protojson
	j, err := protojson.Marshal(resp)
	if err != nil {
		return nil, err
	}

	// Parse the JSON to modify byte fields
	var jsonData map[string]interface{}
	err = json.Unmarshal(j, &jsonData)
	if err != nil {
		return nil, err
	}

	// Convert base64 encoded span fields back to strings in traces structure
	if traces, ok := jsonData["traces"].([]interface{}); ok {
		for _, traceInterface := range traces {
			if trace, ok := traceInterface.(map[string]interface{}); ok {
				if spans, ok := trace["spans"].([]interface{}); ok {
					for _, spanInterface := range spans {
						if span, ok := spanInterface.(map[string]interface{}); ok {
							if spanB64, ok := span["span"].(string); ok {
								// Decode base64 back to original string
								spanBytes, err := base64.StdEncoding.DecodeString(spanB64)
								if err != nil {
									// If it's not valid base64, keep the original value
									continue
								}
								span["span"] = string(spanBytes)
							}
						}
					}
				}
			}
		}
	}

	// Convert back to JSON
	return json.Marshal(jsonData)
}

// GetSpanDataAsString extracts the span data as a string from a Span.
// This converts the raw bytes back to the original string value like "trace_001_span_1".
func GetSpanDataAsString(span *tracev1.Span) string {
	if span == nil || len(span.Span) == 0 {
		return ""
	}
	return string(span.Span)
}
