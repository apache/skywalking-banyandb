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

package dquery

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/measure"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/stream"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
)

type tracedStreamService struct{ stream.Service }

func (tracedStreamService) Stream(metadata *commonv1.Metadata) (stream.Stream, error) {
	return tracedStream{metadata: metadata}, nil
}

func (tracedStreamService) LoadGroup(name string) (resourceSchema.Group, bool) {
	return streamGroup{name: name}, true
}

type tracedStream struct {
	stream.Stream
	metadata *commonv1.Metadata
}

func (s tracedStream) GetSchema() *databasev1.Stream {
	return &databasev1.Stream{
		Metadata: s.metadata,
		Entity:   &databasev1.Entity{TagNames: []string{"service_id"}},
		TagFamilies: []*databasev1.TagFamilySpec{{
			Name: "default",
			Tags: []*databasev1.TagSpec{{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING}},
		}},
	}
}

func (tracedStream) GetIndexRules() []*databasev1.IndexRule { return nil }

type tracedTopNMeasures struct{ measure.Service }

func (tracedTopNMeasures) LoadGroup(name string) (resourceSchema.Group, bool) {
	return streamGroup{name: name}, true
}

// TestTracedQueryKeepsTheError checks that a failed query answers with the error whether or not it is traced, and
// that the error is still recorded on the span of a traced one.
func TestTracedQueryKeepsTheError(t *testing.T) {
	scatterer := &scriptedScatterer{err: errors.New("no active nodes")}
	timeRange := &modelv1.TimeRange{Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(3600, 0))}
	for _, tc := range []struct {
		rev     func(ctx context.Context, traced bool) bus.Message
		name    string
		wantErr string
	}{
		{name: "stream", wantErr: "no active nodes", rev: func(ctx context.Context, traced bool) bus.Message {
			p := &streamQueryProcessor{
				streamService: tracedStreamService{},
				scatterer:     scatterer,
				queryService: &queryService{
					log: logger.GetLogger("dquery"), nodeID: "liaison",
					maxChunkBytes: defaultMaxChunkBytes, maxChunkRowsStream: defaultMaxChunkRowsStream,
				},
			}
			return p.Rev(ctx, bus.NewMessage(1, &streamv1.QueryRequest{
				Name: "s", Groups: []string{"g"}, Limit: 10, TimeRange: timeRange, Trace: traced,
				Projection: &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: "default", Tags: []string{"service_id"}}}},
			}))
		}},
		{name: "trace", wantErr: "no active nodes", rev: func(ctx context.Context, traced bool) bus.Message {
			req := streamRequest()
			req.Trace = traced
			return streamProcessor(scatterer, nil).Rev(ctx, bus.NewMessage(1, req))
		}},
		{name: "topn", wantErr: "failed to get source measure", rev: func(ctx context.Context, traced bool) bus.Message {
			p := &topNQueryProcessor{
				measureService: tracedTopNMeasures{},
				queryService:   &queryService{log: logger.GetLogger("dquery"), metaService: brokenTopNRepo(t)},
			}
			return p.Rev(ctx, bus.NewMessage(1, &measurev1.TopNRequest{
				Groups: []string{"g"}, Name: "n", TopN: 3, FieldValueSort: modelv1.Sort_SORT_DESC,
				Agg: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, TimeRange: timeRange, Trace: traced,
			}))
		}},
	} {
		for _, traced := range []bool{false, true} {
			name := tc.name
			if traced {
				name += " traced"
			}
			t.Run(name, func(t *testing.T) {
				tracer, ctx := query.NewTracer(context.Background(), t.Name())
				resp := tc.rev(ctx, traced)
				failure, isErr := resp.Data().(*common.Error)
				require.True(t, isErr, "a failed query must answer an error, got %T", resp.Data())
				require.Contains(t, failure.Error(), tc.wantErr)
				if traced {
					spans := tracer.ToProto().GetSpans()
					require.Len(t, spans, 1)
					require.True(t, spans[0].GetError())
				}
			})
		}
	}
}

// brokenTopNRepo serves a TopN rule whose source measure cannot be read.
func brokenTopNRepo(t *testing.T) metadata.Repo {
	t.Helper()
	ctrl := gomock.NewController(t)
	rules := schema.NewMockTopNAggregation(ctrl)
	rules.EXPECT().GetTopNAggregation(gomock.Any(), gomock.Any()).Return(&databasev1.TopNAggregation{SourceMeasure: &commonv1.Metadata{Name: "m", Group: "g"}}, nil)
	measures := schema.NewMockMeasure(ctrl)
	measures.EXPECT().GetMeasure(gomock.Any(), gomock.Any()).Return(nil, errors.New("schema server is down"))
	repo := metadata.NewMockRepo(ctrl)
	repo.EXPECT().TopNAggregationRegistry().Return(rules)
	repo.EXPECT().MeasureRegistry().Return(measures)
	return repo
}
