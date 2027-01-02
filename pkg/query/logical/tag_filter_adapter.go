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

package logical

import (
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

type tagFilterAdapter struct {
	filter   TagFilter
	registry TagSpecRegistry
	decoder  model.TagValueDecoder
}

type tagValueIndex struct {
	family int
	tag    int
}

type tagValuesBySchemaIndex map[tagValueIndex]*modelv1.TagValue

func (tv tagValuesBySchemaIndex) GetTagValue(tagFamilyIdx, tagIdx int) *modelv1.TagValue {
	return tv[tagValueIndex{family: tagFamilyIdx, tag: tagIdx}]
}

// NewTagFilterMatcher creates a TagFilterMatcher from a TagFilter and tag registry.
func NewTagFilterMatcher(filter TagFilter, registry TagSpecRegistry, decoder model.TagValueDecoder) model.TagFilterMatcher {
	if filter == nil || filter == DummyFilter {
		return nil
	}
	return &tagFilterAdapter{
		filter:   filter,
		registry: registry,
		decoder:  decoder,
	}
}

func (tfa *tagFilterAdapter) Match(tags []*modelv1.Tag) (bool, error) {
	// Matcher schemas describe filter conditions, while callers may provide a wider
	// response projection. Resolve keyed values into the matcher schema explicitly.
	values := make(tagValuesBySchemaIndex, len(tags))
	for _, tag := range tags {
		tagSpec := tfa.registry.FindTagSpecByName(tag.GetKey())
		if tagSpec == nil {
			continue
		}
		values[tagValueIndex{family: tagSpec.TagFamilyIdx, tag: tagSpec.TagIdx}] = tag.GetValue()
	}
	return tfa.filter.Match(values, tfa.registry)
}

// textAnalysisBytesPerByte is what tokenizing one byte of a text value allocates at the most: its share of a token and of
// the growing list of tokens. The keyword analyzer makes keywordBytesPerByte copies of the value.
const (
	textAnalysisBytesPerByte = 64
	keywordBytesPerByte      = 2
)

// ScratchBytes estimates the most memory that a Match of tags holds apart from the tags: what analyzing their text for a
// MATCH condition takes. The conditions are evaluated one after the other, so it is the largest of theirs.
func (tfa *tagFilterAdapter) ScratchBytes(tags []*modelv1.Tag) uint64 {
	return analysisBytes(tfa.filter, tags)
}

func analysisBytes(filter TagFilter, tags []*modelv1.Tag) uint64 {
	var nodes []TagFilter
	switch f := filter.(type) {
	case *andLogicalNode:
		nodes = f.SubNodes
	case *orLogicalNode:
		nodes = f.SubNodes
	case *notTag:
		return analysisBytes(f.Inner, tags)
	case *matchTag:
		_, indexRule := f.indexChecker.IndexRuleDefined(f.Name)
		analyzer := indexRule.GetAnalyzer()
		if _, analyzed := textAnalyzers[analyzer]; !analyzed {
			return 0
		}
		perByte := uint64(textAnalysisBytesPerByte)
		if analyzer == index.AnalyzerKeyword {
			perByte = keywordBytesPerByte
		}
		for _, tag := range tags {
			if tag.GetKey() == f.Name {
				return uint64(len(tag.GetValue().GetStr().GetValue())) * perByte
			}
		}
	}
	var largest uint64
	for _, node := range nodes {
		largest = max(largest, analysisBytes(node, tags))
	}
	return largest
}

func (tfa *tagFilterAdapter) GetDecoder() model.TagValueDecoder {
	return tfa.decoder
}
