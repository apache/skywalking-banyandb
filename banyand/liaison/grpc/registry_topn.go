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
	"context"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/api/validate"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

// logTopNShardingKey logs if group_by_tag_names of a TopN aggregation doesn't cover the
// sharding key of its source measure. A source measure which can't be read is not checked.
func (ts *topNAggregationRegistryServer) logTopNShardingKey(ctx context.Context, topN *databasev1.TopNAggregation) {
	measure, err := ts.schemaRegistry.MeasureRegistry().GetMeasure(ctx, topN.GetSourceMeasure())
	if err != nil {
		ts.log.Debug().Err(err).Str("group", topN.GetMetadata().GetGroup()).Str("topN", topN.GetMetadata().GetName()).
			Msg("cannot read the source measure, skip the sharding key check")
		return
	}
	logTopNShardingKeyMismatch(ts.log, measure, topN)
}

// logTopNShardingKey checks the TopN aggregations of a measure against its new sharding key.
func (rs *measureRegistryServer) logTopNShardingKey(ctx context.Context, measure *databasev1.Measure) {
	topNs, err := rs.schemaRegistry.MeasureRegistry().TopNAggregations(ctx, measure.GetMetadata())
	if err != nil {
		rs.log.Debug().Err(err).Str("group", measure.GetMetadata().GetGroup()).Str("measure", measure.GetMetadata().GetName()).
			Msg("cannot list TopN aggregations, skip the sharding key check")
		return
	}
	for _, topN := range topNs {
		logTopNShardingKeyMismatch(rs.log, measure, topN)
	}
}

func logTopNShardingKeyMismatch(l *logger.Logger, measure *databasev1.Measure, topN *databasev1.TopNAggregation) {
	missing := validate.MissingShardingKeyTags(measure, topN)
	if len(missing) == 0 {
		return
	}
	l.Info().
		Str("group", topN.GetMetadata().GetGroup()).
		Str("topN", topN.GetMetadata().GetName()).
		Str("sourceMeasure", topN.GetSourceMeasure().GetGroup()+"/"+topN.GetSourceMeasure().GetName()).
		Strs("shardingKey", validate.EffectiveShardingKey(measure)).
		Strs("groupByTagNames", topN.GetGroupByTagNames()).
		Strs("missingTags", missing).
		Msg("group_by_tag_names of the TopN aggregation doesn't cover the sharding key of its source measure: " +
			"several liaisons can rank a group, and compaction joins their results, which takes more CPU")
}
