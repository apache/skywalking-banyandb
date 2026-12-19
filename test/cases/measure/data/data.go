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

// Package data contains integration test cases of the measure.
package data

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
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
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
	"sigs.k8s.io/yaml"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	metadatapkg "github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

//go:embed input/*.yaml
var inputFS embed.FS

//go:embed want/*.yaml
var wantFS embed.FS

//go:embed input/*.ql
var qlFS embed.FS

func verifyWithContext(ctx context.Context, innerGm gm.Gomega, sharedContext helpers.SharedContext, args helpers.Args) {
	i, err := inputFS.ReadFile("input/" + args.Input + ".yaml")
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	query := &measurev1.QueryRequest{}
	helpers.UnmarshalYAML(i, query)
	verifyQLWithRequest(ctx, innerGm, args, query, sharedContext.Connection)
	query.TimeRange = helpers.TimeRange(args, sharedContext)
	query.Stages = args.Stages
	c := measurev1.NewMeasureServiceClient(sharedContext.Connection)
	resp, err := c.Query(ctx, query)
	if args.WantErr {
		if err == nil {
			g.Fail("expect error")
		}
		return
	}
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), query.String())
	if args.WantEmpty {
		innerGm.Expect(resp.DataPoints).To(gm.BeEmpty())
		return
	}
	if !expectWanted(innerGm, args, query, resp) {
		return
	}
	query.Trace = true
	resp, err = c.Query(ctx, query)
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(resp.Trace).NotTo(gm.BeNil())
	innerGm.Expect(resp.Trace.GetSpans()).NotTo(gm.BeEmpty())
}

// expectWanted checks resp, the result of query, against the wanted fixture of args.
func expectWanted(innerGm gm.Gomega, args helpers.Args, query *measurev1.QueryRequest, resp *measurev1.QueryResponse) bool {
	if args.Want == "" {
		args.Want = args.Input
	}
	ww, err := wantFS.ReadFile("want/" + args.Want + ".yaml")
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	want := &measurev1.QueryResponse{}
	helpers.UnmarshalYAML(ww, want)
	if args.DisOrder {
		slices.SortFunc(want.DataPoints, func(a, b *measurev1.DataPoint) int {
			if a.Sid != b.Sid {
				if a.Sid < b.Sid {
					return -1
				}
				return 1
			}
			return a.Timestamp.AsTime().Compare(b.Timestamp.AsTime())
		})
		slices.SortFunc(resp.DataPoints, func(a, b *measurev1.DataPoint) int {
			if a.Sid != b.Sid {
				if a.Sid < b.Sid {
					return -1
				}
				return 1
			}
			return a.Timestamp.AsTime().Compare(b.Timestamp.AsTime())
		})
	}
	// Version/Sid describe a single stored row, so this only holds for a
	// non-aggregated result (raw scan or raw GroupBy's first-seen-row
	// passthrough). An aggregated result may still carry a non-nil
	// Timestamp — a time-bucketed GroupBy re-emits the bucket start (design
	// §7.2's D2 reversal) — but that bucket row can merge many underlying
	// rows (and series), so no single Version/Sid describes it.
	if query.GetAgg() == nil {
		for i := range resp.DataPoints {
			if resp.DataPoints[i].Timestamp != nil {
				innerGm.Expect(resp.DataPoints[i].Version).Should(gm.BeNumerically(">", 0))
				innerGm.Expect(resp.DataPoints[i].Sid).Should(gm.BeNumerically(">", 0))
			}
		}
	}
	return innerGm.Expect(cmp.Equal(resp, want,
		protocmp.IgnoreUnknown(),
		protocmp.IgnoreFields(&measurev1.DataPoint{}, "timestamp"),
		protocmp.IgnoreFields(&measurev1.DataPoint{}, "version"),
		protocmp.IgnoreFields(&measurev1.DataPoint{}, "sid"),
		protocmp.Transform())).
		To(gm.BeTrue(), func() string {
			var j []byte
			j, err = protojson.Marshal(resp)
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

// VerifyFn verify whether the query response matches the wanted result.
var VerifyFn = func(innerGm gm.Gomega, sharedContext helpers.SharedContext, args helpers.Args) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	verifyWithContext(ctx, innerGm, sharedContext, args)
}

// verifyQLWithRequest ensures the generated QL matches the YAML request specification.
func verifyQLWithRequest(ctx context.Context, innerGm gm.Gomega, args helpers.Args, yamlQuery *measurev1.QueryRequest, conn *grpclib.ClientConn) {
	// if the test case expects an error, or explicitly opts out (a query
	// shape BydbQL cannot express yet — see helpers.Args.SkipQL), skip the
	// QL verification.
	if args.WantErr || args.SkipQL {
		return
	}
	qlQueryStr, qlParams := readQL(innerGm, args)

	ctrl := gomock.NewController(g.GinkgoT())
	defer ctrl.Finish()

	mockRepo := metadatapkg.NewMockRepo(ctrl)
	measure := schema.NewMockMeasure(ctrl)
	measure.EXPECT().GetMeasure(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, metadata *commonv1.Metadata) (*databasev1.Measure, error) {
		client := databasev1.NewMeasureRegistryServiceClient(conn)
		resp, getErr := client.Get(ctx, &databasev1.MeasureRegistryServiceGetRequest{Metadata: metadata})
		if getErr != nil {
			return nil, getErr
		}
		return resp.Measure, nil
	}).AnyTimes()
	mockRepo.EXPECT().MeasureRegistry().AnyTimes().Return(measure)

	parsed, errStrs := bydbql.ParseQuery(qlQueryStr)
	innerGm.Expect(errStrs).To(gm.BeNil())
	innerGm.Expect(bydbql.BindParams(parsed, qlParams)).To(gm.Succeed())

	transformer := bydbql.NewTransformer(mockRepo)
	result, err := transformer.Transform(ctx, parsed)
	innerGm.Expect(err).NotTo(gm.HaveOccurred())

	qlQuery, ok := result.QueryRequest.(*measurev1.QueryRequest)
	innerGm.Expect(ok).To(gm.BeTrue())

	equal := cmp.Equal(qlQuery, yamlQuery,
		protocmp.IgnoreUnknown(),
		protocmp.IgnoreFields(&measurev1.QueryRequest{}, "time_range", "stages"),
		protocmp.Transform())
	if !equal {
		qlQuery.TimeRange = nil
	}
	innerGm.Expect(equal).To(gm.BeTrue(), "QL:\n%s\nYAML:\n%s", qlQuery.String(), yamlQuery.String())

	bydbqlClient := bydbqlv1.NewBydbQLServiceClient(conn)
	bydbqlResp, err := bydbqlClient.Query(ctx, &bydbqlv1.QueryRequest{
		Query:  qlQueryStr,
		Params: qlParams,
	})
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(bydbqlResp).NotTo(gm.BeNil())
	_, ok = bydbqlResp.Result.(*bydbqlv1.QueryResponse_MeasureResult)
	innerGm.Expect(ok).To(gm.BeTrue())
}

// readQL returns the BydbQL statement of args and its parameters, on the stages of args.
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

// VerifyFnWithAuth verify whether the query response matches the wanted result with Auth.
var VerifyFnWithAuth = func(innerGm gm.Gomega, sharedContext helpers.SharedContext, args helpers.Args, username, password string) {
	ctx := metadata.AppendToOutgoingContext(context.Background(),
		"username", username,
		"password", password,
	)
	verifyWithContext(ctx, innerGm, sharedContext, args)
}

//go:embed testdata/*.json
var dataFS embed.FS

func loadData(md *commonv1.Metadata, measure measurev1.MeasureService_WriteClient, dataFile string, baseTime time.Time, interval time.Duration) {
	var templates []interface{}
	content, err := dataFS.ReadFile("testdata/" + dataFile)
	gm.Expect(err).ShouldNot(gm.HaveOccurred())
	gm.Expect(json.Unmarshal(content, &templates)).ShouldNot(gm.HaveOccurred())
	for i, template := range templates {
		rawDataPointValue, errMarshal := json.Marshal(template)
		gm.Expect(errMarshal).ShouldNot(gm.HaveOccurred())
		dataPointValue := &measurev1.DataPointValue{}
		gm.Expect(protojson.Unmarshal(rawDataPointValue, dataPointValue)).ShouldNot(gm.HaveOccurred())
		dataPointValue.Timestamp = timestamppb.New(baseTime.Add(-time.Duration(len(templates)-i-1) * interval))
		gm.Expect(measure.Send(&measurev1.WriteRequest{Metadata: md, DataPoint: dataPointValue, MessageId: uint64(time.Now().UnixNano())})).
			Should(gm.Succeed())
	}
}

func loadDataWithSpec(md *commonv1.Metadata, measure measurev1.MeasureService_WriteClient,
	dataFile string, baseTime time.Time, interval time.Duration, spec *measurev1.DataPointSpec,
) {
	var templates []interface{}
	content, err := dataFS.ReadFile("testdata/" + dataFile)
	gm.Expect(err).ShouldNot(gm.HaveOccurred())
	gm.Expect(json.Unmarshal(content, &templates)).ShouldNot(gm.HaveOccurred())

	isFirst := true
	for i, template := range templates {
		rawDataPointValue, errMarshal := json.Marshal(template)
		gm.Expect(errMarshal).ShouldNot(gm.HaveOccurred())
		dataPointValue := &measurev1.DataPointValue{}
		gm.Expect(protojson.Unmarshal(rawDataPointValue, dataPointValue)).ShouldNot(gm.HaveOccurred())
		dataPointValue.Timestamp = timestamppb.New(baseTime.Add(-time.Duration(len(templates)-i-1) * interval))

		req := &measurev1.WriteRequest{
			DataPoint: dataPointValue,
			MessageId: uint64(time.Now().UnixNano()),
		}
		if isFirst {
			req.Metadata = md
			req.DataPointSpec = spec
			isFirst = false
		}
		gm.Expect(measure.Send(req)).Should(gm.Succeed())
	}
}

// Write data into the server.
func Write(conn *grpclib.ClientConn, name, group, dataFile string,
	baseTime time.Time, interval time.Duration,
) {
	WriteWithAuth(conn, name, group, dataFile, baseTime, interval, "", "")
}

// WriteWithAuth data into the server with Auth.
func WriteWithAuth(conn *grpclib.ClientConn, name, group, dataFile string,
	baseTime time.Time, interval time.Duration, username, password string,
) {
	getCtx, getCancel := context.WithTimeout(context.Background(), flags.EventuallyTimeout)
	defer getCancel()
	getCtx = metadata.NewOutgoingContext(getCtx, metadata.Pairs("username", username, "password", password))
	meta := &commonv1.Metadata{
		Name:  name,
		Group: group,
	}

	schemaClient := databasev1.NewMeasureRegistryServiceClient(conn)
	resp, err := schemaClient.Get(getCtx, &databasev1.MeasureRegistryServiceGetRequest{Metadata: meta})
	gm.Expect(err).NotTo(gm.HaveOccurred())
	meta = resp.GetMeasure().GetMetadata()

	c := measurev1.NewMeasureServiceClient(conn)
	// The registry Get above reads the schema server, not this liaison's own write
	// cache, which can still lag it for a moment; a write that races that lag is
	// refused by status rather than a stream error. Retry the whole attempt (a fresh
	// stream, the send, and the drain) together.
	gm.Eventually(func(innerGm gm.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), flags.EventuallyTimeout)
		defer cancel()
		ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("username", username, "password", password))
		writeClient, writeErr := c.Write(ctx)
		innerGm.Expect(writeErr).NotTo(gm.HaveOccurred())
		loadData(meta, writeClient, dataFile, baseTime, interval)
		innerGm.Expect(writeClient.CloseSend()).To(gm.Succeed())
		expectWriteSucceeded(innerGm, writeClient)
	}, flags.EventuallyTimeout).Should(gm.Succeed())
}

// collectWriteStatuses drains a write stream to EOF and returns the status string of every
// response, in receive order. Callers must open Write with a deadline so a stalled Recv
// cannot hang forever.
func collectWriteStatuses(writeClient measurev1.MeasureService_WriteClient) []string {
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
// gm.Eventually so that refusal is retried. A measure row is keyed by series and timestamp
// with the latest version winning, so resending a partly accepted batch is idempotent;
// only a refusal that persists past flags.EventuallyTimeout is a real failure.
func expectWriteSucceeded(innerGm gm.Gomega, writeClient measurev1.MeasureService_WriteClient) {
	statuses := collectWriteStatuses(writeClient)
	innerGm.Expect(statuses).NotTo(gm.BeEmpty())
	succeeded := 0
	for _, writeStatus := range statuses {
		if writeStatus == modelv1.Status_STATUS_SUCCEED.String() {
			succeeded++
		}
	}
	innerGm.Expect(succeeded).To(gm.Equal(len(statuses)), "measure write rejected; statuses=%v", statuses)
}

// WriteOnly write data into the server and return the write client.
func WriteOnly(conn *grpclib.ClientConn, name, group, dataFile string,
	baseTime time.Time, interval time.Duration,
) measurev1.MeasureService_WriteClient {
	metadata := &commonv1.Metadata{
		Name:  name,
		Group: group,
	}

	schema := databasev1.NewMeasureRegistryServiceClient(conn)
	resp, err := schema.Get(context.Background(), &databasev1.MeasureRegistryServiceGetRequest{Metadata: metadata})
	gm.Expect(err).NotTo(gm.HaveOccurred())
	metadata = resp.GetMeasure().GetMetadata()

	c := measurev1.NewMeasureServiceClient(conn)
	ctx := context.Background()
	writeClient, err := c.Write(ctx)
	gm.Expect(err).NotTo(gm.HaveOccurred())
	loadData(metadata, writeClient, dataFile, baseTime, interval)
	return writeClient
}

// WriteSpec defines the specification for writing measure data.
type WriteSpec struct {
	Metadata *commonv1.Metadata
	Spec     *measurev1.DataPointSpec
	DataFile string
}

// WriteWithSpec writes data using multiple data_point_specs to specify tag and field names.
func WriteWithSpec(conn *grpclib.ClientConn, baseTime time.Time, interval time.Duration, writeSpecs ...WriteSpec) {
	schemaClient := databasev1.NewMeasureRegistryServiceClient(conn)
	c := measurev1.NewMeasureServiceClient(conn)

	// The liaison's write cache can still lag a schema barrier, refusing a write by
	// status rather than a stream error, so the whole attempt (a fresh stream, every
	// schema Get and Send, and the drain) is retried together.
	gm.Eventually(func(innerGm gm.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), flags.EventuallyTimeout)
		defer cancel()
		writeClient, err := c.Write(ctx)
		innerGm.Expect(err).NotTo(gm.HaveOccurred())

		var currentMd *commonv1.Metadata
		currentTime := baseTime
		for _, ws := range writeSpecs {
			needMetadataUpdate := false
			if ws.Metadata != nil {
				resp, getErr := schemaClient.Get(ctx, &databasev1.MeasureRegistryServiceGetRequest{Metadata: ws.Metadata})
				innerGm.Expect(getErr).NotTo(gm.HaveOccurred())
				currentMd = resp.GetMeasure().GetMetadata()
				needMetadataUpdate = true
			}
			innerGm.Expect(currentMd).NotTo(gm.BeNil(), "first WriteSpec must have Metadata")

			var templates []interface{}
			content, readErr := dataFS.ReadFile("testdata/" + ws.DataFile)
			innerGm.Expect(readErr).ShouldNot(gm.HaveOccurred())
			innerGm.Expect(json.Unmarshal(content, &templates)).ShouldNot(gm.HaveOccurred())

			isFirstForSpec := true
			for i, template := range templates {
				rawDataPointValue, errMarshal := json.Marshal(template)
				innerGm.Expect(errMarshal).ShouldNot(gm.HaveOccurred())
				dataPointValue := &measurev1.DataPointValue{}
				innerGm.Expect(protojson.Unmarshal(rawDataPointValue, dataPointValue)).ShouldNot(gm.HaveOccurred())
				dataPointValue.Timestamp = timestamppb.New(currentTime.Add(time.Duration(i) * interval))
				req := &measurev1.WriteRequest{DataPoint: dataPointValue, MessageId: uint64(time.Now().UnixNano())}
				if isFirstForSpec {
					if ws.Spec != nil {
						req.DataPointSpec = ws.Spec
					}
					if needMetadataUpdate {
						req.Metadata = currentMd
					}
					isFirstForSpec = false
				}
				innerGm.Expect(writeClient.Send(req)).Should(gm.Succeed())
			}
			currentTime = currentTime.Add(time.Duration(len(templates)) * interval)
		}

		innerGm.Expect(writeClient.CloseSend()).To(gm.Succeed())
		expectWriteSucceeded(innerGm, writeClient)
	}, flags.EventuallyTimeout).Should(gm.Succeed())
}

// WriteMixed writes measure data in schema order first, and then in spec order.
func WriteMixed(conn *grpclib.ClientConn, baseTime time.Time, interval time.Duration, writeSpecs ...WriteSpec) {
	schemaClient := databasev1.NewMeasureRegistryServiceClient(conn)
	c := measurev1.NewMeasureServiceClient(conn)

	// The liaison's write cache can still lag a schema barrier, refusing a write by
	// status rather than a stream error, so the whole attempt (a fresh stream, every
	// schema Get and loadData/loadDataWithSpec call, and the drain) is retried together.
	gm.Eventually(func(innerGm gm.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), flags.EventuallyTimeout)
		defer cancel()
		writeClient, err := c.Write(ctx)
		innerGm.Expect(err).NotTo(gm.HaveOccurred())

		var currentMd *commonv1.Metadata
		currentTime := baseTime
		for idx, ws := range writeSpecs {
			if ws.Metadata != nil {
				resp, getErr := schemaClient.Get(ctx, &databasev1.MeasureRegistryServiceGetRequest{Metadata: ws.Metadata})
				innerGm.Expect(getErr).NotTo(gm.HaveOccurred())
				currentMd = resp.GetMeasure().GetMetadata()
			}
			innerGm.Expect(currentMd).NotTo(gm.BeNil(), "first WriteSpec must have Metadata")

			var templates []interface{}
			content, readErr := dataFS.ReadFile("testdata/" + ws.DataFile)
			innerGm.Expect(readErr).ShouldNot(gm.HaveOccurred())
			innerGm.Expect(json.Unmarshal(content, &templates)).ShouldNot(gm.HaveOccurred())

			if idx == 0 {
				loadData(currentMd, writeClient, ws.DataFile, currentTime.Add(time.Duration(len(templates)-1)*interval), interval)
			} else {
				var mdToSend *commonv1.Metadata
				if ws.Metadata != nil {
					mdToSend = currentMd
				}
				loadDataWithSpec(mdToSend, writeClient, ws.DataFile, currentTime.Add(time.Duration(len(templates)-1)*interval), interval, ws.Spec)
			}
			currentTime = currentTime.Add(time.Duration(len(templates)) * interval)
		}

		innerGm.Expect(writeClient.CloseSend()).To(gm.Succeed())
		expectWriteSucceeded(innerGm, writeClient)
	}, flags.EventuallyTimeout).Should(gm.Succeed())
}
