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
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
)

// analyzedTags has an index rule with the analyzer of each tag it names, and none for any other tag.
type analyzedTags map[string]string

func (a analyzedTags) IndexDefined(name string) (bool, *databasev1.IndexRule) {
	return a.IndexRuleDefined(name)
}

func (a analyzedTags) IndexRuleDefined(name string) (bool, *databasev1.IndexRule) {
	analyzer, ok := a[name]
	if !ok {
		return false, nil
	}
	return true, &databasev1.IndexRule{Analyzer: analyzer}
}

func TestTagFilterMatcherScratchBytes(t *testing.T) {
	checker := analyzedTags{"simple": index.AnalyzerSimple, "standard": index.AnalyzerStandard, "keyword": index.AnalyzerKeyword, "url": index.AnalyzerURL}
	registry := TagSpecMap{}
	var tags []*modelv1.Tag
	// Words of one letter are the most tokens a text of a length can have. The tags differ in length.
	values := map[string]string{
		"simple": strings.Repeat("a ", 1<<16), "standard": strings.Repeat("b ", 1<<14), "keyword": strings.Repeat("c ", 1<<18),
		"url": strings.Repeat("d/", 1<<12), "plain": strings.Repeat("e ", 1<<19),
	}
	for name, value := range values {
		registry[name] = &TagSpec{Spec: &databasev1.TagSpec{Name: name, Type: databasev1.TagType_TAG_TYPE_STRING}, TagIdx: len(registry)}
		tags = append(tags, &modelv1.Tag{Key: name, Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: value}}}})
	}
	matching := func(name string) TagFilter {
		return newMatchTag(name, &strArrLiteral{arr: []string{"x"}}, checker)
	}
	scratch := func(filter TagFilter) uint64 {
		sizer, ok := NewTagFilterMatcher(filter, registry, nil).(interface {
			ScratchBytes(tags []*modelv1.Tag) uint64
		})
		require.True(t, ok)
		return sizer.ScratchBytes(tags)
	}
	and := func(nodes ...TagFilter) TagFilter {
		node := newAndLogicalNode(len(nodes))
		node.SubNodes = append(node.SubNodes, nodes...)
		return node
	}
	or := func(nodes ...TagFilter) TagFilter {
		node := newOrLogicalNode(len(nodes))
		node.SubNodes = append(node.SubNodes, nodes...)
		return node
	}

	for _, name := range []string{"simple", "standard", "keyword", "url"} {
		t.Run(name+" covers what a match allocates", func(t *testing.T) {
			matcher := NewTagFilterMatcher(matching(name), registry, nil)
			only := []*modelv1.Tag{}
			for _, tag := range tags {
				if tag.GetKey() == name {
					only = append(only, tag)
				}
			}
			// A first match sets up what the process keeps.
			_, err := matcher.Match(only)
			require.NoError(t, err)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err = matcher.Match(only)
			runtime.ReadMemStats(&after)
			require.NoError(t, err)
			require.GreaterOrEqual(t, scratch(matching(name))+16<<10, after.TotalAlloc-before.TotalAlloc)
			// The text is copied at the least.
			require.GreaterOrEqual(t, scratch(matching(name)), uint64(len(values[name])))
		})
	}
	t.Run("a tag that is not analyzed takes nothing", func(t *testing.T) {
		require.Zero(t, scratch(matching("plain")))
		require.Zero(t, scratch(newEqTag("simple", &strLiteral{"x"})))
		require.Zero(t, scratch(matching("absent")))
	})
	t.Run("the branches of an expression are matched one after the other", func(t *testing.T) {
		simple, standard := scratch(matching("simple")), scratch(matching("standard"))
		require.Greater(t, simple, standard)
		for _, filter := range []TagFilter{
			and(matching("simple"), matching("standard")),
			and(matching("standard"), matching("simple")),
			or(matching("plain"), matching("simple"), matching("standard")),
			newNotTag(matching("simple")),
			and(or(matching("standard"), newNotTag(matching("simple")))),
		} {
			require.Equal(t, simple, scratch(filter), filter.String())
		}
	})
}
