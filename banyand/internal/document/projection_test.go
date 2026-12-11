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

	"github.com/apache/skywalking-banyandb/pkg/index"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

func TestBuildProjection(t *testing.T) {
	resolve := func(family, tag string) (index.FieldKey, pbv1.ValueType, bool) {
		if family != "default" {
			return index.FieldKey{}, 0, false
		}
		switch tag {
		case "labels":
			return index.FieldKey{TagName: "labels"}, pbv1.ValueTypeStrArr, true
		case "value":
			return index.FieldKey{TagName: "value"}, pbv1.ValueTypeInt64, true
		default:
			return index.FieldKey{}, 0, false
		}
	}

	p, err := BuildProjection([]string{"service", "instance"}, []model.TagProjection{
		{Family: "default", Names: []string{"service", "labels", "value"}},
	}, resolve)
	require.NoError(t, err)
	require.Len(t, p.TagFamilies, 1)

	tfl := p.TagFamilies[0]
	assert.Equal(t, "default", tfl.Name)
	assert.Equal(t, []string{"service", "labels", "value"}, tfl.TagNames)
	assert.Equal(t, map[string]int{"service": 0}, tfl.ProjectedEntityOffsets)
	assert.Equal(t, TagNameWithType{FieldName: "labels", Type: pbv1.ValueTypeStrArr}, tfl.FieldToValueType["labels"])
	assert.Equal(t, TagNameWithType{FieldName: "value", Type: pbv1.ValueTypeInt64}, tfl.FieldToValueType["value"])
	assert.Equal(t, []index.FieldKey{{TagName: "labels"}, {TagName: "value"}}, p.IndexProjection)
	assert.Equal(t, map[string]struct{}{"labels": {}}, p.MultiValueProjection)
}

func TestBuildProjectionRejectsUnknownTag(t *testing.T) {
	_, err := BuildProjection([]string{"service"}, []model.TagProjection{
		{Family: "default", Names: []string{"missing"}},
	}, func(string, string) (index.FieldKey, pbv1.ValueType, bool) {
		return index.FieldKey{}, 0, false
	})
	require.EqualError(t, err, "tag missing not found in schema")
}
