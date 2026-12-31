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

package grpc

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
)

func shardedMeasure(shardingKey ...string) *databasev1.Measure {
	return &databasev1.Measure{
		Metadata:    &commonv1.Metadata{Group: "g", Name: "m"},
		Entity:      &databasev1.Entity{TagNames: []string{"service_id", "entity_id"}},
		ShardingKey: &databasev1.ShardingKey{TagNames: shardingKey},
	}
}

func groupedTopN(name string, groupBy ...string) *databasev1.TopNAggregation {
	return &databasev1.TopNAggregation{
		Metadata:        &commonv1.Metadata{Group: "g", Name: name},
		SourceMeasure:   &commonv1.Metadata{Group: "g", Name: "m"},
		GroupByTagNames: groupBy,
	}
}

func newShardingKeyTestDeps(t *testing.T) (*metadata.MockRepo, *schema.MockMeasure, *schema.MockTopNAggregation, *metrics, *logger.Logger, *bytes.Buffer) {
	ctrl := gomock.NewController(t)
	measures := schema.NewMockMeasure(ctrl)
	topNs := schema.NewMockTopNAggregation(ctrl)
	repo := metadata.NewMockRepo(ctrl)
	repo.EXPECT().MeasureRegistry().Return(measures).AnyTimes()
	repo.EXPECT().TopNAggregationRegistry().Return(topNs).AnyTimes()
	m := newMetrics(services.NewFactory(prom.NewProvider(liaisonGrpcScope, prometheus.NewRegistry()), nil, nil))
	buf := &bytes.Buffer{}
	zl := zerolog.New(buf).Level(zerolog.WarnLevel)
	return repo, measures, topNs, m, &logger.Logger{Logger: &zl}, buf
}

func TestTopNAggregationShardingKeyWarning(t *testing.T) {
	tests := []struct {
		getErr   error
		saveErr  error
		name     string
		groupBy  []string
		wantWarn bool
	}{
		{name: "group by covers the sharding key", groupBy: []string{"service_id"}},
		{name: "group by misses the sharding key", groupBy: []string{"entity_id"}, wantWarn: true},
		{name: "source measure cannot be read", groupBy: []string{"entity_id"}, getErr: schema.ErrGRPCResourceNotFound},
		{name: "aggregation is rejected", groupBy: []string{"entity_id"}, saveErr: errors.New("rejected")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo, measures, topNs, m, l, buf := newShardingKeyTestDeps(t)
			var measure *databasev1.Measure
			if tt.getErr == nil {
				measure = shardedMeasure("service_id")
			}
			measures.EXPECT().GetMeasure(gomock.Any(), gomock.Any()).Return(measure, tt.getErr).AnyTimes()
			topNs.EXPECT().CreateTopNAggregation(gomock.Any(), gomock.Any()).Return(int64(1), tt.saveErr)
			topNs.EXPECT().UpdateTopNAggregation(gomock.Any(), gomock.Any()).Return(int64(2), tt.saveErr)
			ts := &topNAggregationRegistryServer{schemaRegistry: repo, metrics: m, log: l}
			topN := groupedTopN("t", tt.groupBy...)
			check := func(err error) {
				require.ErrorIs(t, err, tt.saveErr)
				if !tt.wantWarn {
					assert.Empty(t, buf.String())
					return
				}
				assert.Contains(t, buf.String(), `"topN":"t"`)
				assert.Contains(t, buf.String(), `"sourceMeasure":"g/m"`)
				assert.Contains(t, buf.String(), `"missingTags":["service_id"]`)
				buf.Reset()
			}
			_, err := ts.Create(context.Background(), &databasev1.TopNAggregationRegistryServiceCreateRequest{TopNAggregation: topN})
			check(err)
			_, err = ts.Update(context.Background(), &databasev1.TopNAggregationRegistryServiceUpdateRequest{TopNAggregation: topN})
			check(err)
		})
	}
}

func TestMeasureUpdateShardingKeyWarning(t *testing.T) {
	tests := []struct {
		prevErr  error
		listErr  error
		name     string
		prevKey  []string
		newKey   []string
		wantWarn bool
	}{
		{name: "sharding key changes", prevKey: []string{"service_id"}, newKey: []string{"entity_id"}, wantWarn: true},
		{name: "sharding key is removed", prevKey: []string{"service_id"}, wantWarn: true},
		{name: "sharding key stays", prevKey: []string{"entity_id"}, newKey: []string{"entity_id"}},
		{name: "previous measure cannot be read", newKey: []string{"entity_id"}, prevErr: errors.New("unavailable")},
		{name: "aggregations cannot be listed", prevKey: []string{"service_id"}, newKey: []string{"entity_id"}, listErr: errors.New("unavailable")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo, measures, _, m, l, buf := newShardingKeyTestDeps(t)
			var prev *databasev1.Measure
			if tt.prevErr == nil {
				prev = shardedMeasure(tt.prevKey...)
			}
			measures.EXPECT().GetMeasure(gomock.Any(), gomock.Any()).Return(prev, tt.prevErr)
			measures.EXPECT().UpdateMeasure(gomock.Any(), gomock.Any()).Return(int64(1), nil)
			measures.EXPECT().TopNAggregations(gomock.Any(), gomock.Any()).
				Return([]*databasev1.TopNAggregation{groupedTopN("by_service", "service_id")}, tt.listErr).AnyTimes()
			rs := &measureRegistryServer{schemaRegistry: repo, metrics: m, log: l}
			_, err := rs.Update(context.Background(), &databasev1.MeasureRegistryServiceUpdateRequest{Measure: shardedMeasure(tt.newKey...)})
			require.NoError(t, err)
			if !tt.wantWarn {
				assert.Empty(t, buf.String())
				return
			}
			assert.Contains(t, buf.String(), `"topN":"by_service"`)
		})
	}
}
