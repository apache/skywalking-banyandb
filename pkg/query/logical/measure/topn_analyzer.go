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

// Package measure implements execution operations for querying measure data.
package measure

import (
	"errors"
	"strconv"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/measure"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
)

// TopNAnalyze converts logical expressions to executable operation tree represented by Plan.
// A positive partialLimit asks for the per-shard partial aggregates of a data node instead of final values,
// see topNAggregate; it only applies when the criteria carry an aggregation function.
func TopNAnalyze(criteria *measurev1.TopNRequest, partialLimit int32, sourceMeasureSchemaList []*databasev1.Measure,
	topNAggSchemaList []*databasev1.TopNAggregation, ecc []executor.MeasureExecutionContext,
) (logical.Plan, error) {
	// Ensure input slices have identical lengths
	if len(sourceMeasureSchemaList) != len(topNAggSchemaList) || len(sourceMeasureSchemaList) != len(ecc) {
		return nil, errors.New("sourceMeasureSchemaList, topNAggSchemaList, and ecc must have identical lengths")
	}
	if len(sourceMeasureSchemaList) == 0 {
		return nil, errors.New("sourceMeasureSchemaList is empty")
	}

	timeRange := criteria.GetTimeRange()
	var plan logical.UnresolvedPlan
	var sourceMeasureSchema *databasev1.Measure
	var topNAggSchema *databasev1.TopNAggregation
	if len(sourceMeasureSchemaList) == 1 {
		sourceMeasureSchema = sourceMeasureSchemaList[0]
		topNAggSchema = topNAggSchemaList[0]
	} else {
		baseEntity := sourceMeasureSchemaList[0].GetEntity()
		baseTagNames := baseEntity.GetTagNames()
		for i, m := range sourceMeasureSchemaList[1:] {
			entity := m.GetEntity()
			tagNames := entity.GetTagNames()
			if len(tagNames) != len(baseTagNames) {
				return nil, errors.New("all source measures must have the same entity: tag name count mismatch at index " + strconv.Itoa(i+1))
			}
			for j := range tagNames {
				if tagNames[j] != baseTagNames[j] {
					return nil, errors.New("all source measures must have the same entity: tag name mismatch at index " + strconv.Itoa(i+1))
				}
			}
		}

		topNAggSchema = topNAggSchemaList[0]
		baseFieldName := topNAggSchema.FieldName
		for i, agg := range topNAggSchemaList[1:] {
			if agg.GetFieldName() != baseFieldName {
				return nil, errors.New("all TopNAggregation must have the same FieldName: mismatch at index " + strconv.Itoa(i+1))
			}
		}

		sourceMeasureSchema = sourceMeasureSchemaList[0]
	}

	s, err := buildVirtualSchema(sourceMeasureSchema, topNAggSchema.FieldName)
	if err != nil {
		return nil, err
	}

	var fieldType databasev1.FieldType
	for _, field := range sourceMeasureSchema.GetFields() {
		if field.GetName() == topNAggSchema.FieldName {
			fieldType = field.GetFieldType()
			break
		}
	}

	aggFunc := criteria.GetAgg()
	aggregate := aggFunc != modelv1.AggregationFunction_AGGREGATION_FUNCTION_UNSPECIFIED
	// When the storage merges several rows of one window (a window is flushed more than once, and every liaison
	// writes its own), it keeps only the best Number entries of the merged list, so the trim is lifted to the
	// largest list the TopN value decoder accepts. With N, an aggregation would miss items of every window. And an
	// item whose newer value is not among the best N would be dropped, and come back with the value of an older row.
	const scanNumber = measure.MaxTopNValuesCount
	if fieldType == databasev1.FieldType_FIELD_TYPE_FLOAT {
		plan = buildTopNPlan[float64](criteria, timeRange, topNAggSchemaList, ecc, scanNumber)
	} else {
		plan = buildTopNPlan[int64](criteria, timeRange, topNAggSchemaList, ecc, scanNumber)
	}

	if aggregate {
		plan = topNAggregate(plan, criteria.GetTopN(), partialLimit, criteria.GetFieldValueSort(), aggFunc, topNAggSchema.FieldName, fieldType)
	} else {
		plan = topNDistinct(plan, criteria.GetTopN(), criteria.GetFieldValueSort(), topNAggSchema.FieldName, fieldType)
	}

	p, err := plan.Analyze(s)
	if err != nil {
		return nil, err
	}
	return p, nil
}

func buildVirtualSchema(sourceMeasureSchema *databasev1.Measure, fieldName string) (logical.Schema, error) {
	var tags []*databasev1.TagSpec
	for _, tag := range sourceMeasureSchema.GetEntity().TagNames {
		for i := range sourceMeasureSchema.GetTagFamilies() {
			for j := range sourceMeasureSchema.GetTagFamilies()[i].Tags {
				if sourceMeasureSchema.GetTagFamilies()[i].Tags[j].Name == tag {
					tags = append(tags, sourceMeasureSchema.GetTagFamilies()[i].Tags[j])
					if len(tags) == len(sourceMeasureSchema.GetEntity().TagNames) {
						break
					}
				}
			}
		}
	}
	if len(tags) != len(sourceMeasureSchema.GetEntity().TagNames) {
		return nil, errors.New("failed to build topn schema, source measure schema is invalid:" + sourceMeasureSchema.String())
	}
	var fields []*databasev1.FieldSpec
	for _, field := range sourceMeasureSchema.GetFields() {
		if field.GetName() == fieldName {
			fields = append(fields, field)
			break
		}
	}
	md := &databasev1.Measure{
		Metadata: sourceMeasureSchema.Metadata,
		TagFamilies: []*databasev1.TagFamilySpec{
			{
				Name: measure.TopNTagFamily,
				Tags: tags,
			},
		},
		Fields: fields,
		Entity: &databasev1.Entity{
			TagNames: sourceMeasureSchema.Entity.TagNames,
		},
	}
	ms := &schema{
		common: &logical.CommonSchema{
			TagSpecMap: make(map[string]*logical.TagSpec),
			EntityList: md.GetEntity().GetTagNames(),
		},
		measure:  md,
		fieldMap: make(map[string]*logical.FieldSpec),
	}
	ms.common.RegisterTagFamilies(md.GetTagFamilies())
	for fieldIdx, spec := range md.GetFields() {
		ms.registerField(fieldIdx, spec)
	}
	return ms, nil
}

func buildTopNPlan[K streaming.TopSortKey](criteria *measurev1.TopNRequest, timeRange *modelv1.TimeRange,
	topNAggSchemaList []*databasev1.TopNAggregation, ecc []executor.MeasureExecutionContext, number int32,
) logical.UnresolvedPlan {
	if len(topNAggSchemaList) == 1 {
		return &unresolvedLocalScan[K]{
			name:        criteria.Name,
			startTime:   timeRange.GetBegin().AsTime(),
			endTime:     timeRange.GetEnd().AsTime(),
			conditions:  criteria.Conditions,
			sort:        criteria.FieldValueSort,
			groupByTags: topNAggSchemaList[0].GetGroupByTagNames(),
			ec:          ecc[0],
			number:      number,
		}
	}
	subPlans := make([]*unresolvedLocalScan[K], 0, len(topNAggSchemaList))
	for i := range topNAggSchemaList {
		subPlans = append(subPlans, &unresolvedLocalScan[K]{
			name:        criteria.Name,
			startTime:   timeRange.GetBegin().AsTime(),
			endTime:     timeRange.GetEnd().AsTime(),
			conditions:  criteria.Conditions,
			sort:        criteria.FieldValueSort,
			groupByTags: topNAggSchemaList[i].GetGroupByTagNames(),
			ec:          ecc[i],
			number:      number,
		})
	}
	return &unresolvedTopNMerger[K]{subPlans: subPlans}
}
