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

package export

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
)

// selectionService is propertyFixture with a registry that also knows the stream g/log.
func selectionService(t *testing.T) *Service {
	t.Helper()
	s, _, _ := propertyFixture(t, 1, 8)
	ctrl := gomock.NewController(t)
	repo, streams := metadata.NewMockRepo(ctrl), schema.NewMockStream(ctrl)
	repo.EXPECT().StreamRegistry().Return(streams).AnyTimes()
	streams.EXPECT().GetStream(gomock.Any(), gomock.Any()).Return(&databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: "log", Group: "g"},
		TagFamilies: []*databasev1.TagFamilySpec{{
			Name: "searchable", Tags: []*databasev1.TagSpec{{Name: "node_id", Type: databasev1.TagType_TAG_TYPE_STRING}},
		}},
		Entity: &databasev1.Entity{TagNames: []string{"node_id"}},
	}, nil).AnyTimes()
	s.meta = repo
	return s
}

func selectionFrame(format transferv1.Format) *transferv1.ExportRequest {
	req := initFrame(testSessionID, format, transferv1.Compress_COMPRESS_NONE)
	init := req.GetInit()
	init.Selection = &transferv1.Selection{
		Begin: 1, End: 2, Group: "g", Stream: "log",
		Tuples: []*transferv1.EntityTuple{{Values: []*modelv1.TagValue{{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "data-0"}}}}}},
	}
	init.MaxRows, init.MaxTotalBytes = proto.Uint64(7), proto.Uint64(1024)
	return req
}

// The client sends no unit unless ready holds exactly what it asked for.
func TestExport_ReadyConfirmsSelectionAndLimits(t *testing.T) {
	s := selectionService(t)
	req := selectionFrame(transferv1.Format_FORMAT_CSV)
	stream := newFakeExportStream(req)
	require.NoError(t, s.Export(stream))
	require.Len(t, stream.sent, 1)
	require.True(t, proto.Equal(&transferv1.Ready{
		Selection: req.GetInit().GetSelection(), MaxRows: proto.Uint64(7), MaxTotalBytes: proto.Uint64(1024),
	}, stream.sent[0].GetReady()), "%v", stream.sent[0])

	req.GetInit().Selection, req.GetInit().MaxTotalBytes = nil, nil
	stream = newFakeExportStream(req)
	require.NoError(t, s.Export(stream))
	require.True(t, proto.Equal(&transferv1.Ready{MaxRows: proto.Uint64(7)}, stream.sent[0].GetReady()), "an absent limit stays absent: %v", stream.sent[0])

	stream = newFakeExportStream(initFrame(testSessionID, transferv1.Format_FORMAT_CSV, transferv1.Compress_COMPRESS_NONE))
	require.NoError(t, s.Export(stream))
	require.Zero(t, proto.Size(stream.sent[0].GetReady()), "ready is as empty as before without them")
}

func TestExport_RefusesASelectionBeforeReady(t *testing.T) {
	s := selectionService(t)
	duplicate := selectionFrame(transferv1.Format_FORMAT_CSV)
	duplicate.GetInit().Selection.Tuples = append(duplicate.GetInit().Selection.Tuples, duplicate.GetInit().Selection.Tuples[0])
	requests := map[string]*transferv1.ExportRequest{
		"native": selectionFrame(transferv1.Format_FORMAT_NATIVE), "same tuple twice": duplicate,
	}
	for name, change := range map[string]func(*transferv1.ExportRequest_Init){
		"no tuple":             func(i *transferv1.ExportRequest_Init) { i.Selection.Tuples = nil },
		"65 tuples":            func(i *transferv1.ExportRequest_Init) { i.Selection.Tuples = slices.Repeat(i.Selection.Tuples, 65) },
		"a row limit of zero":  func(i *transferv1.ExportRequest_Init) { i.MaxRows = proto.Uint64(0) },
		"a byte limit of zero": func(i *transferv1.ExportRequest_Init) { i.MaxTotalBytes = proto.Uint64(0) },
	} {
		requests[name] = selectionFrame(transferv1.Format_FORMAT_CSV)
		change(requests[name].GetInit())
	}
	for name, req := range requests {
		stream := newFakeExportStream(req)
		err := s.Export(stream)
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", name, err)
		require.Empty(t, stream.sent, name)
	}
	// A unit the selection does not cover fails the stream.
	stream := newFakeExportStream(selectionFrame(transferv1.Format_FORMAT_CSV), propertyFrame(testPropGroup, 0))
	err := s.Export(stream)
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	for _, f := range stream.sent {
		require.Nil(t, f.GetUnitFinished())
	}
}

// resultProducer is a producer whose units hold nothing but a selection result.
type resultProducer struct{ result *transferv1.SelectionResult }

func (p resultProducer) Segment(*transferv1.SegmentUnit, string) ([]string, uint64, error) {
	return nil, 0, nil
}

func (p resultProducer) Property(*transferv1.PropertyUnit, string) ([]string, uint64, error) {
	return []string{"w"}, 3, nil
}

func (p resultProducer) SelectionResult() *transferv1.SelectionResult { return p.result }

func TestExportUnit_SendsTheSelectionResult(t *testing.T) {
	s, _, _ := propertyFixture(t, 1, 8)
	for _, result := range []*transferv1.SelectionResult{
		nil, {TupleRows: []uint64{3, 0}, Rows: 3, Bytes: 9, StoppedBy: transferv1.Limit_LIMIT_BYTES, UndecidableRows: 1},
	} {
		stream := newFakeExportStream()
		_, err := s.exportUnit(testSessionID, propertyFrame(testPropGroup, 0), resultProducer{result}, stream.Send)
		require.NoError(t, err)
		finished := stream.sent[len(stream.sent)-1].GetUnitFinished()
		require.True(t, proto.Equal(&transferv1.UnitFinished{Warnings: []string{"w"}, Selection: result}, finished), "%v", finished)
	}
}
