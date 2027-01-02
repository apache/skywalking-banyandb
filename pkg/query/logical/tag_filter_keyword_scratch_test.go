// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package logical

import (
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
)

// repro64IndexChecker has the same rule for every tag.
type repro64IndexChecker struct {
	rule *databasev1.IndexRule
}

func (c repro64IndexChecker) IndexDefined(string) (bool, *databasev1.IndexRule) { return true, c.rule }

func (c repro64IndexChecker) IndexRuleDefined(string) (bool, *databasev1.IndexRule) {
	return true, c.rule
}

// ScratchBytes is the most a Match holds apart from the tags, also for the keyword analyzer.
func TestTagFilterMatcherScratchCoversTheKeywordAnalysis(t *testing.T) {
	const size = 16 << 20
	checker := repro64IndexChecker{rule: &databasev1.IndexRule{Analyzer: index.AnalyzerKeyword}}
	registry := TagSpecMap{"text": {Spec: &databasev1.TagSpec{Name: "text", Type: databasev1.TagType_TAG_TYPE_STRING}}}
	matcher := NewTagFilterMatcher(newMatchTag("text", &strArrLiteral{arr: []string{"x"}}, checker), registry, nil)
	tags := []*modelv1.Tag{{
		Key:   "text",
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: strings.Repeat("x", size)}}},
	}}
	sizer, ok := matcher.(interface {
		ScratchBytes(tags []*modelv1.Tag) uint64
	})
	require.True(t, ok)
	scratch := sizer.ScratchBytes(tags)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := matcher.Match(tags)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, scratch+size/2, "matching takes more than the scratch it declares")
}
