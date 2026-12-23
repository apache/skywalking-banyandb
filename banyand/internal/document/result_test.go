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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

type fakeRow struct {
	fields    map[string][]byte
	multi     map[string][][]byte
	series    *pbv1.Series
	timestamp int64
	version   int64
	hasFields bool
}

func (r fakeRow) Series() *pbv1.Series { return r.series }

func (r fakeRow) Timestamp() int64 { return r.timestamp }

func (r fakeRow) Version() int64 { return r.version }

func (r fakeRow) HasFields() bool { return r.hasFields }

func (r fakeRow) Field(name string) []byte { return r.fields[name] }

func (r fakeRow) MultiValues(name string) [][]byte { return r.multi[name] }

func TestBuildRow(t *testing.T) {
	entity := &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "svc"}}}
	tfl := []TagFamilyLocation{
		{
			Name:                   "default",
			TagNames:               []string{"service", "value"},
			ProjectedEntityOffsets: map[string]int{"service": 0},
			FieldToValueType: map[string]TagNameWithType{
				"value": {FieldName: "value", Type: pbv1.ValueTypeStr},
			},
		},
	}
	row := fakeRow{
		series: &pbv1.Series{
			ID:           7,
			EntityValues: pbv1.EntityValues{entity},
		},
		timestamp: 10,
		version:   3,
		hasFields: true,
		fields:    map[string][]byte{"value": []byte("field")},
	}
	decode := func(_ pbv1.ValueType, value []byte, _ [][]byte) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: string(value)}}}
	}

	result := BuildRow(tfl, row, decode)
	require.NotNil(t, result)
	assert.Equal(t, common.SeriesID(7), result.SID)
	assert.Equal(t, []int64{10}, result.Timestamps)
	assert.Equal(t, []int64{3}, result.Versions)
	require.Len(t, result.TagFamilies, 1)
	assert.Equal(t, "default", result.TagFamilies[0].Name)
	require.Len(t, result.TagFamilies[0].Tags, 2)
	assert.True(t, proto.Equal(entity, result.TagFamilies[0].Tags[0].Values[0]))
	assert.Equal(t, "value", result.TagFamilies[0].Tags[1].Name)
	assert.Equal(t, "field", result.TagFamilies[0].Tags[1].Values[0].GetStr().GetValue())
}

func TestBuildRowSkipsFieldsWithoutStoredValues(t *testing.T) {
	tfl := []TagFamilyLocation{
		{
			Name:     "default",
			TagNames: []string{"value"},
			FieldToValueType: map[string]TagNameWithType{
				"value": {FieldName: "value", Type: pbv1.ValueTypeStr},
			},
		},
	}
	row := fakeRow{
		series: &pbv1.Series{ID: 1},
	}
	result := BuildRow(tfl, row, func(pbv1.ValueType, []byte, [][]byte) *modelv1.TagValue {
		t.Fatal("decoder must not be called without stored fields")
		return nil
	})
	require.Len(t, result.TagFamilies, 1)
	assert.Empty(t, result.TagFamilies[0].Tags)
}
