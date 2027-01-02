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

package stream

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/posting"
	postingroaring "github.com/apache/skywalking-banyandb/pkg/index/posting/roaring"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
)

func TestMerge_DummyPostingList_NotMutated(t *testing.T) {
	t.Run("orNode merge does not mutate DummyPostingList when empty is first operand", func(t *testing.T) {
		b := postingroaring.NewPostingList()
		b.Insert(100)

		on := newOr(2)
		res, err := on.merge(postingroaring.DummyPostingList, b)
		require.NoError(t, err)
		assert.Equal(t, 1, res.Len())
		assert.True(t, res.Contains(100))

		// Regression assertion: DummyPostingList must stay unmutated and empty.
		assert.True(t, postingroaring.DummyPostingList.IsEmpty())
		assert.Equal(t, 0, postingroaring.DummyPostingList.Len())
	})

	t.Run("andNode merge does not mutate DummyPostingList when empty is first operand", func(t *testing.T) {
		b := postingroaring.NewPostingList()
		b.Insert(100)

		an := newAnd(2)
		res, err := an.merge(postingroaring.DummyPostingList, b)
		require.NoError(t, err)
		assert.True(t, res.IsEmpty())

		// Regression assertion: DummyPostingList must stay unmutated and empty.
		assert.True(t, postingroaring.DummyPostingList.IsEmpty())
		assert.Equal(t, 0, postingroaring.DummyPostingList.Len())
	})
}

func TestMerge_DummyPostingList_Concurrent(t *testing.T) {
	const concurrency = 50
	var ready sync.WaitGroup
	var done sync.WaitGroup
	start := make(chan struct{})

	ready.Add(concurrency)
	done.Add(concurrency)

	for i := 0; i < concurrency; i++ {
		go func(id uint64) {
			defer done.Done()

			b := postingroaring.NewPostingList()
			b.Insert(id)

			// Signal ready, then wait for all workers to reach the barrier
			ready.Done()
			<-start

			on := newOr(2)
			res, err := on.merge(postingroaring.DummyPostingList, b)
			assert.NoError(t, err)
			assert.True(t, res.Contains(id))

			an := newAnd(2)
			andRes, err := an.merge(postingroaring.DummyPostingList, b)
			assert.NoError(t, err)
			assert.True(t, andRes.IsEmpty())
		}(uint64(i + 1))
	}

	// Wait until all 50 workers are spawned and standing at the gate
	ready.Wait()
	// Release all 50 goroutines simultaneously
	close(start)
	done.Wait()

	// Regression assertion: shared singleton was never written to across 50 concurrent queries
	assert.True(t, postingroaring.DummyPostingList.IsEmpty(), "DummyPostingList must remain empty")
	assert.Equal(t, 0, postingroaring.DummyPostingList.Len(), "DummyPostingList was mutated by concurrent queries")
}

func TestNot_DummyPostingList_NotMutated(t *testing.T) {
	t.Run("not.Execute does not mutate DummyPostingList when inner filter matches nothing", func(t *testing.T) {
		allDocs := postingroaring.NewPostingList()
		allDocs.Insert(100)
		allDocs.Insert(200)

		require.True(t, postingroaring.DummyPostingList.IsEmpty(), "DummyPostingList must start empty")

		res, err := execNotFilter(allDocs, postingroaring.DummyPostingList)
		require.NoError(t, err)
		assert.Equal(t, 2, res.Len())
		assert.True(t, res.Contains(100))
		assert.True(t, res.Contains(200))

		// Regression assertion: DummyPostingList must remain intact and empty.
		assert.True(t, postingroaring.DummyPostingList.IsEmpty(), "DummyPostingList must remain empty")
		assert.Equal(t, 0, postingroaring.DummyPostingList.Len(), "DummyPostingList was mutated by not.Execute")
	})

	t.Run("not.Execute does not mutate DummyPostingList when scope scan matches nothing", func(t *testing.T) {
		innerDocs := postingroaring.NewPostingList()
		innerDocs.Insert(100)

		require.True(t, postingroaring.DummyPostingList.IsEmpty(), "DummyPostingList must start empty")

		res, err := execNotFilter(postingroaring.DummyPostingList, innerDocs)
		require.NoError(t, err)
		assert.True(t, res.IsEmpty())

		// Regression assertion: Difference against empty universe must not mutate singleton.
		assert.True(t, postingroaring.DummyPostingList.IsEmpty(), "DummyPostingList must remain empty")
		assert.Equal(t, 0, postingroaring.DummyPostingList.Len(), "DummyPostingList was mutated by not.Execute")
	})
}

func execNotFilter(allDocs, innerDocs posting.List) (posting.List, error) {
	ms := &mockSearcher{list: allDocs}
	getSearcher := func(databasev1.IndexRule_Type) (index.Searcher, error) {
		return ms, nil
	}
	n := newNot(&databasev1.IndexRule{}, &mockFilter{list: innerDocs})
	res, _, err := n.Execute(getSearcher, 1, nil)
	return res, err
}

type mockSearcher struct {
	index.Searcher
	list posting.List
	ts   posting.List
}

func (m *mockSearcher) MatchField(index.FieldKey) (posting.List, posting.List, error) {
	return m.list, m.ts, nil
}

type mockFilter struct {
	list posting.List
	ts   posting.List
}

func (m *mockFilter) Execute(index.GetSearcher, common.SeriesID, *index.RangeOpts) (posting.List, posting.List, error) {
	return m.list, m.ts, nil
}

func (m *mockFilter) String() string { return "mockFilter" }

func (m *mockFilter) ShouldSkip(index.FilterOp) (bool, error) { return false, nil }

type mockSkippingSchema struct {
	logical.Schema
	tags  map[string]*logical.TagSpec
	rules map[string]*databasev1.IndexRule
}

func (s *mockSkippingSchema) FindTagSpecByName(name string) *logical.TagSpec {
	return s.tags[name]
}

func (s *mockSkippingSchema) IndexDefined(tag string) (bool, *databasev1.IndexRule) {
	rule, ok := s.rules[tag]
	return ok, rule
}

type mockFilterOp struct {
	eqResult bool
}

func (m mockFilterOp) Eq(string, string) bool                      { return m.eqResult }
func (m mockFilterOp) Range(string, index.RangeOpts) (bool, error) { return false, nil }
func (m mockFilterOp) Having(string, []string) bool                { return m.eqResult }

func TestNot_ShouldSkip_SkippingIndex(t *testing.T) {
	statusRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "status", Group: "default"},
		Tags:     []string{"status"},
		Type:     databasev1.IndexRule_TYPE_SKIPPING,
	}
	tagsRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "tags", Group: "default"},
		Tags:     []string{"tags"},
		Type:     databasev1.IndexRule_TYPE_SKIPPING,
	}
	schema := &mockSkippingSchema{
		tags: map[string]*logical.TagSpec{
			"status": {Spec: &databasev1.TagSpec{Name: "status", Type: databasev1.TagType_TAG_TYPE_STRING}},
			"tags":   {Spec: &databasev1.TagSpec{Name: "tags", Type: databasev1.TagType_TAG_TYPE_STRING_ARRAY}},
		},
		rules: map[string]*databasev1.IndexRule{
			"status": statusRule,
			"tags":   tagsRule,
		},
	}

	cases := []struct {
		criteria *modelv1.Criteria
		name     string
	}{
		{
			name: "NE skipping filter",
			criteria: &modelv1.Criteria{
				Exp: &modelv1.Criteria_Condition{
					Condition: &modelv1.Condition{
						Name:  "status",
						Op:    modelv1.Condition_BINARY_OP_NE,
						Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "ERROR"}}},
					},
				},
			},
		},
		{
			name: "NOT_IN skipping filter",
			criteria: &modelv1.Criteria{
				Exp: &modelv1.Criteria_Condition{
					Condition: &modelv1.Condition{
						Name: "status",
						Op:   modelv1.Condition_BINARY_OP_NOT_IN,
						Value: &modelv1.TagValue{Value: &modelv1.TagValue_StrArray{
							StrArray: &modelv1.StrArray{Value: []string{"ERROR", "WARN"}},
						}},
					},
				},
			},
		},
		{
			name: "NOT_HAVING skipping filter",
			criteria: &modelv1.Criteria{
				Exp: &modelv1.Criteria_Condition{
					Condition: &modelv1.Condition{
						Name: "tags",
						Op:   modelv1.Condition_BINARY_OP_NOT_HAVING,
						Value: &modelv1.TagValue{Value: &modelv1.TagValue_StrArray{
							StrArray: &modelv1.StrArray{Value: []string{"a"}},
						}},
					},
				},
			},
		},
		{
			name: "NE nested in AND with EQ",
			criteria: &modelv1.Criteria{
				Exp: &modelv1.Criteria_Le{
					Le: &modelv1.LogicalExpression{
						Op: modelv1.LogicalExpression_LOGICAL_OP_AND,
						Left: &modelv1.Criteria{
							Exp: &modelv1.Criteria_Condition{
								Condition: &modelv1.Condition{
									Name:  "status",
									Op:    modelv1.Condition_BINARY_OP_NE,
									Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "ERROR"}}},
								},
							},
						},
						Right: &modelv1.Criteria{
							Exp: &modelv1.Criteria_Condition{
								Condition: &modelv1.Condition{
									Name:  "status",
									Op:    modelv1.Condition_BINARY_OP_EQ,
									Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "OK"}}},
								},
							},
						},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, _, err := buildLocalFilter(tc.criteria, schema, map[string]int{}, nil, databasev1.IndexRule_TYPE_SKIPPING)
			require.NoError(t, err)
			require.NotNil(t, f)

			skip, err := f.ShouldSkip(mockFilterOp{eqResult: true})
			require.NoError(t, err)
			assert.False(t, skip)
		})
	}
}
