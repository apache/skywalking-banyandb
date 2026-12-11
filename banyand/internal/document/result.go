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

package document

import (
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// RowSource is the row a result builder reads one document from.
type RowSource interface {
	Series() *pbv1.Series
	Timestamp() int64
	Version() int64
	HasFields() bool
	Field(name string) []byte
	MultiValues(name string) [][]byte
}

// TagDecoder restores one stored tag value to its protobuf form.
type TagDecoder func(typ pbv1.ValueType, value []byte, multiValues [][]byte) *modelv1.TagValue

// BuildRow builds one measure-shaped row from a resolved projection and a document row.
// Entity tags come from the series, every other projected tag comes from the row's stored
// field and is decoded with decode.
func BuildRow(tfl []TagFamilyLocation, src RowSource, decode TagDecoder) *model.MeasureResult {
	series := src.Series()
	dest := &model.MeasureResult{
		SID:        series.ID,
		Timestamps: []int64{src.Timestamp()},
		Versions:   []int64{src.Version()},
	}
	for i := range tfl {
		tagFamily := model.TagFamily{Name: tfl[i].Name}
		peo := tfl[i].ProjectedEntityOffsets
		for _, n := range tfl[i].TagNames {
			if offset, ok := peo[n]; ok {
				tagFamily.Tags = append(tagFamily.Tags, model.Tag{
					Name:   n,
					Values: []*modelv1.TagValue{series.EntityValues[offset]},
				})
				continue
			}
			if !src.HasFields() {
				continue
			}
			if tnt, ok := tfl[i].FieldToValueType[n]; ok {
				tagFamily.Tags = append(tagFamily.Tags, model.Tag{
					Name:   n,
					Values: []*modelv1.TagValue{decode(tnt.Type, src.Field(tnt.FieldName), src.MultiValues(tnt.FieldName))},
				})
			} else {
				logger.Panicf("unknown field %s not found in fieldToValueType", n)
			}
		}
		dest.TagFamilies = append(dest.TagFamilies, tagFamily)
	}
	return dest
}
