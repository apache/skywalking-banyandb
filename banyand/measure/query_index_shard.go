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

package measure

import (
	"slices"

	"github.com/apache/skywalking-banyandb/api/common"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/document"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

type indexShardTag struct {
	fieldName   string
	valueType   pbv1.ValueType
	entityIndex int
}

type indexShardRouter struct {
	tags     []indexShardTag
	shardNum uint32
}

// newIndexShardRouter resolves the write routing tags once. Routing tags that
// aren't part of the series identifier are read as internal projections.
func newIndexShardRouter(schema *databasev1.Measure, fields partition.FieldIndexLocation,
	shardNum uint32, projection *document.Projection,
) indexShardRouter {
	router := indexShardRouter{shardNum: shardNum}
	if shardNum <= 1 {
		return router
	}
	entityTags := schema.GetEntity().GetTagNames()
	shardingTags := schema.GetShardingKey().GetTagNames()
	if len(shardingTags) == 0 {
		shardingTags = entityTags
	}
	families := schema.GetTagFamilies()
	for _, name := range shardingTags {
		if offset := slices.Index(entityTags, name); offset >= 0 {
			router.tags = append(router.tags, indexShardTag{entityIndex: offset})
			continue
		}
		familyIndex, _, spec := pbv1.FindTagByName(families, name)
		if spec == nil {
			continue
		}
		field := fields[families[familyIndex].GetName()][name]
		fieldName := field.Key.Marshal()
		if !slices.ContainsFunc(projection.IndexProjection, func(key index.FieldKey) bool { return key.Marshal() == fieldName }) {
			projection.IndexProjection = append(projection.IndexProjection, field.Key)
		}
		projection.MultiValueProjection = document.AddArrayProjection(projection.MultiValueProjection, field.Key, field.Type)
		router.tags = append(router.tags, indexShardTag{fieldName: fieldName, valueType: field.Type, entityIndex: -1})
	}
	return router
}

func (r indexShardRouter) locate(src *segResult, row int) common.ShardID {
	if r.shardNum <= 1 {
		return 0
	}
	series := src.SeriesList[row]
	// The liaison hashes the concatenation of the subject and routing tag
	// encodings, as produced by partition.Locator.Find and pbv1.Entity.Marshal.
	key := []byte(series.Subject)
	for _, tag := range r.tags {
		key = tag.appendRoutingBytes(key, src, row)
	}
	shardID, _ := partition.ShardID(key, r.shardNum)
	return common.ShardID(shardID)
}

func (t indexShardTag) appendRoutingBytes(key []byte, src *segResult, row int) []byte {
	if t.entityIndex >= 0 {
		entityValues := src.SeriesList[row].EntityValues
		if t.entityIndex >= len(entityValues) {
			return key
		}
		value, _ := pbv1.MarshalTagValue(entityValues[t.entityIndex])
		return append(key, value...)
	}
	// Scalar values are stored in the same encoding as MarshalTagValue.
	switch t.valueType {
	case pbv1.ValueTypeInt64Arr:
		for _, value := range src.MultiValues(row, t.fieldName) {
			key = append(key, value...)
		}
	case pbv1.ValueTypeStrArr:
		tag := mustDecodeIndexedTagValue(t.valueType, nil, src.MultiValues(row, t.fieldName))
		value, _ := pbv1.MarshalTagValue(tag)
		key = append(key, value...)
	default:
		if src.Fields != nil {
			key = append(key, src.Fields[row][t.fieldName]...)
		}
	}
	return key
}
