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

// Package document holds the host-neutral parts of the document query path: projection
// resolution and result building. A host supplies its entity tags and a field resolver.
package document

import (
	"fmt"

	"github.com/apache/skywalking-banyandb/pkg/index"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// FieldResolver resolves a tag family and tag name to the engine field that carries it.
// It reports false when the tag is not projected from the index.
type FieldResolver func(family, tag string) (index.FieldKey, pbv1.ValueType, bool)

// TagNameWithType is the engine field name and value type of one projected tag.
type TagNameWithType struct {
	FieldName string
	Type      pbv1.ValueType
}

// TagFamilyLocation is the resolved projection of one tag family.
type TagFamilyLocation struct {
	FieldToValueType       map[string]TagNameWithType
	ProjectedEntityOffsets map[string]int
	Name                   string
	TagNames               []string
}

// Projection is the resolved tag projection of an index query.
type Projection struct {
	TagFamilies          []TagFamilyLocation
	IndexProjection      []index.FieldKey
	MultiValueProjection map[string]struct{}
}

// BuildProjection resolves tagProjections against entityTagNames and resolve. Entity tags
// are read from the series, every other tag must resolve to an indexed field.
func BuildProjection(entityTagNames []string, tagProjections []model.TagProjection,
	resolve FieldResolver,
) (Projection, error) {
	var p Projection
	for _, tp := range tagProjections {
		tfl := TagFamilyLocation{
			Name:                   tp.Family,
			FieldToValueType:       make(map[string]TagNameWithType),
			ProjectedEntityOffsets: make(map[string]int),
		}
	TAG:
		for _, n := range tp.Names {
			tfl.TagNames = append(tfl.TagNames, n)
			for i := range entityTagNames {
				if n == entityTagNames[i] {
					tfl.ProjectedEntityOffsets[n] = i
					continue TAG
				}
			}
			key, typ, ok := resolve(tp.Family, n)
			if ok {
				p.IndexProjection = append(p.IndexProjection, key)
				p.MultiValueProjection = AddArrayProjection(p.MultiValueProjection, key, typ)
				tfl.FieldToValueType[n] = TagNameWithType{
					FieldName: key.Marshal(),
					Type:      typ,
				}
				continue TAG
			}
			return Projection{}, fmt.Errorf("tag %s not found in schema", n)
		}
		p.TagFamilies = append(p.TagFamilies, tfl)
	}
	return p, nil
}

// AddArrayProjection records key as a multi-value projection when typ is an array type.
func AddArrayProjection(projection map[string]struct{}, key index.FieldKey, typ pbv1.ValueType) map[string]struct{} {
	if typ != pbv1.ValueTypeStrArr && typ != pbv1.ValueTypeInt64Arr {
		return projection
	}
	if projection == nil {
		projection = make(map[string]struct{})
	}
	projection[key.Marshal()] = struct{}{}
	return projection
}
