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
	"encoding/json"
	"strings"

	"github.com/pkg/errors"

	"github.com/apache/skywalking-banyandb/api/common"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/index/nativeadapter"
	"github.com/apache/skywalking-banyandb/pkg/index/posting"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
)

// BuildPostingFilter translates a stream inverted-index filter tree into a
// native PostingFilter so secondary-index matching can run lazily per segment
// inside SortCursor instead of materializing full matching-ID sets upfront.
//
// bypass reports that the filter matches every document in scope (e.g. nil,
// ENode, or an OR containing an unindexed predicate). ok is false only for
// custom index.Filter implementations outside this package.
func BuildPostingFilter(filter index.Filter, maxTerms uint64) (pf *native.PostingFilter, bypass bool, ok bool, err error) {
	switch node := filter.(type) {
	case nil, *emptyNode, emptyNode:
		return nil, true, true, nil
	case *eq:
		f, err := nativeadapter.FilterExact(node.Expr.Field(node.Key.toIndex(0, nil)))
		if err != nil {
			return nil, false, true, err
		}
		return f, false, true, nil
	case *match:
		bb := node.Expr.Bytes()
		matches := make([]string, len(bb))
		for i, v := range bb {
			matches[i] = string(v)
		}
		f, err := nativeadapter.FilterMatch(node.Key.toIndex(0, nil), matches, node.opts)
		if err != nil {
			return nil, false, true, err
		}
		return f, false, true, nil
	case *rangeOp:
		f, err := nativeadapter.FilterRange(node.Key.toIndex(0, nil), node.Opts, maxTerms)
		if err != nil {
			return nil, false, true, err
		}
		return f, false, true, nil
	case *not:
		inner, innerBypass, innerOK, err := BuildPostingFilter(node.Inner, maxTerms)
		if err != nil || !innerOK {
			return nil, false, innerOK, err
		}
		if innerBypass {
			return native.MatchNone(), false, true, nil
		}
		return native.NotOf(inner), false, true, nil
	case *andNode:
		if len(node.SubNodes) == 0 {
			return nil, true, true, nil
		}
		children := make([]*native.PostingFilter, 0, len(node.SubNodes))
		for _, sub := range node.SubNodes {
			child, childBypass, childOK, err := BuildPostingFilter(sub, maxTerms)
			if err != nil || !childOK {
				return nil, false, childOK, err
			}
			if childBypass {
				continue
			}
			children = append(children, child)
		}
		if len(children) == 0 {
			return nil, true, true, nil
		}
		if len(children) == 1 {
			return children[0], false, true, nil
		}
		return native.AllOf(children...), false, true, nil
	case *orNode:
		if len(node.SubNodes) == 0 {
			return nil, true, true, nil
		}
		children := make([]*native.PostingFilter, 0, len(node.SubNodes))
		for _, sub := range node.SubNodes {
			child, childBypass, childOK, err := BuildPostingFilter(sub, maxTerms)
			if err != nil || !childOK {
				return nil, false, childOK, err
			}
			// Match orNode.merge: any unindexed/bypass branch turns the whole OR
			// into a bypass so tag-level filtering decides instead.
			if childBypass {
				return nil, true, true, nil
			}
			children = append(children, child)
		}
		if len(children) == 1 {
			return children[0], false, true, nil
		}
		return native.AnyOf(children...), false, true, nil
	default:
		return nil, false, false, nil
	}
}

func buildLocalFilter(criteria *modelv1.Criteria, schema logical.Schema,
	entityDict map[string]int, entity []*modelv1.TagValue,
	indexRuleType databasev1.IndexRule_Type,
) (index.Filter, [][]*modelv1.TagValue, error) {
	if criteria == nil {
		return nil, [][]*modelv1.TagValue{entity}, nil
	}
	switch criteria.GetExp().(type) {
	case *modelv1.Criteria_Condition:
		cond := criteria.GetCondition()
		if schema != nil {
			if tagSpec := schema.FindTagSpecByName(cond.Name); tagSpec == nil {
				return nil, nil, errors.WithMessagef(logical.ErrTagNotDefined, "tag %q does not exist in the current schema", cond.Name)
			}
		}
		expr, parsedEntity, err := logical.ParseExprOrEntity(entityDict, entity, cond)
		if err != nil {
			return nil, nil, err
		}
		if parsedEntity != nil {
			return nil, parsedEntity, nil
		}
		if _, isEntity := entityDict[cond.Name]; isEntity {
			return nil, nil, errors.WithMessagef(logical.ErrUnsupportedConditionOp,
				"operation %s on entity tag %q is not supported: only EQ and IN are supported", cond.Op, cond.Name)
		}
		if schema != nil {
			if ok, indexRule := schema.IndexDefined(cond.Name); ok && indexRule.Type == indexRuleType {
				return parseConditionToFilter(cond, indexRule, expr, entity, schema)
			}
		}
		return ENode, [][]*modelv1.TagValue{entity}, nil
	case *modelv1.Criteria_Le:
		le := criteria.GetLe()
		if le.GetLeft() == nil && le.GetRight() == nil {
			return nil, nil, errors.WithMessagef(logical.ErrInvalidLogicalExpression, "both sides(left and right) of [%v] are empty", criteria)
		}
		if le.GetLeft() == nil {
			return buildLocalFilter(le.Right, schema, entityDict, entity, indexRuleType)
		}
		if le.GetRight() == nil {
			return buildLocalFilter(le.Left, schema, entityDict, entity, indexRuleType)
		}
		left, leftEntities, err := buildLocalFilter(le.Left, schema, entityDict, entity, indexRuleType)
		if err != nil {
			return nil, nil, err
		}
		right, rightEntities, err := buildLocalFilter(le.Right, schema, entityDict, entity, indexRuleType)
		if err != nil {
			return nil, nil, err
		}
		entities := logical.ParseEntities(le.Op, entity, leftEntities, rightEntities)
		if entities == nil {
			return nil, nil, nil
		}
		if left == nil {
			return right, entities, nil
		}
		if right == nil {
			return left, entities, nil
		}
		if left == ENode && right == ENode {
			return ENode, entities, nil
		}
		switch le.Op {
		case modelv1.LogicalExpression_LOGICAL_OP_AND:
			and := newAnd(2)
			and.append(left).append(right)
			return and, entities, nil
		case modelv1.LogicalExpression_LOGICAL_OP_OR:
			if left == ENode || right == ENode {
				return ENode, entities, nil
			}
			or := newOr(2)
			or.append(left).append(right)
			return or, entities, nil
		}
	}
	return nil, nil, logical.ErrInvalidCriteriaType
}

func parseConditionToFilter(cond *modelv1.Condition, indexRule *databasev1.IndexRule,
	expr logical.LiteralExpr, entity []*modelv1.TagValue, schema logical.Schema,
) (index.Filter, [][]*modelv1.TagValue, error) {
	switch cond.Op {
	case modelv1.Condition_BINARY_OP_GT:
		return newRange(indexRule, expr.RangeOpts(false, false, false)), [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_GE:
		return newRange(indexRule, expr.RangeOpts(false, true, false)), [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_LT:
		return newRange(indexRule, expr.RangeOpts(true, false, false)), [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_LE:
		return newRange(indexRule, expr.RangeOpts(true, false, true)), [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_EQ:
		return newEq(indexRule, expr), [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_MATCH:
		if indexRule.Type == databasev1.IndexRule_TYPE_INVERTED {
			return newMatch(indexRule, expr, cond.MatchOption), [][]*modelv1.TagValue{entity}, nil
		}
		return nil, nil, errors.WithMessagef(logical.ErrUnsupportedConditionOp, "index filter parses %v for skipping index", cond)
	case modelv1.Condition_BINARY_OP_NE:
		return newNot(indexRule, newEq(indexRule, expr)), [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_HAVING:
		tagSpec := schema.FindTagSpecByName(cond.Name)
		if tagSpec == nil {
			return nil, nil, errors.WithMessagef(logical.ErrUnsupportedConditionOp, "index filter parses %v for skipping index", cond)
		}
		ee := expr.SubExprs()
		l := len(ee)
		if l < 1 {
			return ENode, [][]*modelv1.TagValue{entity}, nil
		}
		and := newAnd(l)
		for i := range ee {
			and.append(newEq(indexRule, ee[i]))
		}
		return and, [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_NOT_HAVING:
		tagSpec := schema.FindTagSpecByName(cond.Name)
		if tagSpec == nil {
			return nil, nil, errors.WithMessagef(logical.ErrUnsupportedConditionOp, "index filter parses %v for skipping index", cond)
		}
		ee := expr.SubExprs()
		l := len(ee)
		if l < 1 {
			return ENode, [][]*modelv1.TagValue{entity}, nil
		}
		and := newAnd(l)
		for i := range ee {
			and.append(newEq(indexRule, ee[i]))
		}
		return newNot(indexRule, and), [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_IN:
		tagSpec := schema.FindTagSpecByName(cond.Name)
		if tagSpec != nil && (tagSpec.Spec.GetType() == databasev1.TagType_TAG_TYPE_STRING_ARRAY || tagSpec.Spec.GetType() == databasev1.TagType_TAG_TYPE_INT_ARRAY) {
			return nil, nil, errors.WithMessagef(logical.ErrUnsupportedConditionOp, "in condition is not supported for array type")
		}
		ee := expr.SubExprs()
		l := len(ee)
		if l < 1 {
			return ENode, [][]*modelv1.TagValue{entity}, nil
		}
		or := newOr(l)
		for i := range ee {
			or.append(newEq(indexRule, ee[i]))
		}
		return or, [][]*modelv1.TagValue{entity}, nil
	case modelv1.Condition_BINARY_OP_NOT_IN:
		tagSpec := schema.FindTagSpecByName(cond.Name)
		if tagSpec != nil && (tagSpec.Spec.GetType() == databasev1.TagType_TAG_TYPE_STRING_ARRAY || tagSpec.Spec.GetType() == databasev1.TagType_TAG_TYPE_INT_ARRAY) {
			return nil, nil, errors.WithMessagef(logical.ErrUnsupportedConditionOp, "not in condition is not supported for array type")
		}
		ee := expr.SubExprs()
		l := len(ee)
		if l < 1 {
			return ENode, [][]*modelv1.TagValue{entity}, nil
		}
		or := newOr(l)
		for i := range ee {
			or.append(newEq(indexRule, ee[i]))
		}
		return newNot(indexRule, or), [][]*modelv1.TagValue{entity}, nil
	}
	return nil, nil, errors.WithMessagef(logical.ErrUnsupportedConditionOp, "index filter parses %v", cond)
}

type fieldKey struct {
	*databasev1.IndexRule
}

func newFieldKeyWithIndexRule(indexRule *databasev1.IndexRule) fieldKey {
	return fieldKey{indexRule}
}

func (fk fieldKey) toIndex(seriesID common.SeriesID, tr *index.RangeOpts) index.FieldKey {
	ifk := index.FieldKey{
		SeriesID:  seriesID,
		TimeRange: tr,
	}
	if fk.Metadata != nil {
		ifk.IndexRuleID = fk.Metadata.Id
		ifk.Analyzer = fk.Analyzer
	}
	return ifk
}

type logicalOP interface {
	index.Filter
	merge(...posting.List) (posting.List, error)
}

type node struct {
	SubNodes []index.Filter `json:"sub_nodes,omitempty"`
}

func (n *node) append(sub index.Filter) *node {
	if sub == nil {
		return n
	}
	n.SubNodes = append(n.SubNodes, sub)
	return n
}

func execute(searcher index.GetSearcher, seriesID common.SeriesID, n *node, lp logicalOP, tr *index.RangeOpts) (posting.List, posting.List, error) {
	if len(n.SubNodes) < 1 {
		return bList, bList, nil
	}
	var result, resultTS posting.List
	for _, sn := range n.SubNodes {
		r, rt, err := sn.Execute(searcher, seriesID, tr)
		if err != nil {
			return nil, nil, err
		}
		if result, err = merge(result, r, lp); err != nil {
			return nil, nil, err
		}
		if resultTS, err = merge(resultTS, rt, lp); err != nil {
			return nil, nil, err
		}
	}
	return result, resultTS, nil
}

func merge(result posting.List, list posting.List, lp logicalOP) (posting.List, error) {
	if result == nil {
		return list, nil
	}
	if list == nil {
		return result, nil
	}
	return lp.merge(result, list)
}

type andNode struct {
	*node
}

func newAnd(size int) *andNode {
	return &andNode{
		node: &node{
			SubNodes: make([]index.Filter, 0, size),
		},
	}
}

// merge combines branch posting lists using posting.Intersect.
// Load-bearing invariant: when an operand is empty, posting.Intersect returns it
// unchanged (e.g. an AND whose first branch matched nothing yields DummyPostingList).
// The resulting list may alias an operand; callers and downstream merges must
// never mutate it in place directly.
func (an *andNode) merge(list ...posting.List) (posting.List, error) {
	var result posting.List
	for _, l := range list {
		if _, ok := l.(*bypassList); ok {
			continue
		}
		if result == nil {
			result = l
			continue
		}
		var err error
		result, err = posting.Intersect(result, l)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (an *andNode) Execute(searcher index.GetSearcher, seriesID common.SeriesID, tr *index.RangeOpts) (posting.List, posting.List, error) {
	return execute(searcher, seriesID, an.node, an, tr)
}

func (an *andNode) ShouldSkip(tagFamilyFilters index.FilterOp) (bool, error) {
	for _, sn := range an.node.SubNodes {
		shouldSkip, err := sn.ShouldSkip(tagFamilyFilters)
		if err != nil {
			return shouldSkip, err
		}
		if shouldSkip {
			return true, nil
		}
	}
	return false, nil
}

func (an *andNode) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["and"] = an.node.SubNodes
	return json.Marshal(data)
}

func (an *andNode) String() string {
	return convert.JSONToString(an)
}

type orNode struct {
	*node
}

func newOr(size int) *orNode {
	return &orNode{
		node: &node{
			SubNodes: make([]index.Filter, 0, size),
		},
	}
}

func (on *orNode) merge(list ...posting.List) (posting.List, error) {
	var result posting.List
	for _, l := range list {
		// If a predicator is not indexed, all predicator are ignored.
		// The tagFilter will take up this job to filter this items.
		if _, ok := l.(*bypassList); ok {
			return bList, nil
		}
		if result == nil {
			result = l
			continue
		}
		var err error
		result, err = posting.Union(result, l)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (on *orNode) Execute(searcher index.GetSearcher, seriesID common.SeriesID, tr *index.RangeOpts) (posting.List, posting.List, error) {
	return execute(searcher, seriesID, on.node, on, tr)
}

func (on *orNode) ShouldSkip(tagFamilyFilters index.FilterOp) (bool, error) {
	for _, sn := range on.node.SubNodes {
		shouldSkip, err := sn.ShouldSkip(tagFamilyFilters)
		if err != nil {
			return shouldSkip, err
		}
		if !shouldSkip {
			return false, nil
		}
	}
	return true, nil
}

func (on *orNode) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["or"] = on.node.SubNodes
	return json.Marshal(data)
}

func (on *orNode) String() string {
	return convert.JSONToString(on)
}

type leaf struct {
	index.Filter
	Expr logical.LiteralExpr
	Key  fieldKey
}

func (l *leaf) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["index"] = l.Key.IndexRule.Metadata.Name + ":" + l.Key.IndexRule.Metadata.Group
	data["expr"] = l.Expr.String()
	return json.Marshal(data)
}

type not struct {
	index.Filter
	Inner index.Filter
	Key   fieldKey
}

func newNot(indexRule *databasev1.IndexRule, inner index.Filter) *not {
	return &not{
		Key:   newFieldKeyWithIndexRule(indexRule),
		Inner: inner,
	}
}

func (n *not) Execute(searcher index.GetSearcher, seriesID common.SeriesID, tr *index.RangeOpts) (posting.List, posting.List, error) {
	s, err := searcher(n.Key.Type)
	if err != nil {
		return nil, nil, err
	}
	all, allTS, err := s.MatchField(n.Key.toIndex(seriesID, tr))
	if err != nil {
		return nil, nil, err
	}
	list, _, err := n.Inner.Execute(searcher, seriesID, tr)
	if err != nil {
		return nil, nil, err
	}
	all, err = posting.Difference(all, list)
	if err != nil {
		return nil, nil, err
	}
	// Timestamp postings are a pruning hint, not an ID-to-timestamp relation.
	// Subtracting the inner timestamps independently can discard a timestamp
	// shared by a retained document and an excluded document. Keep the
	// field-present candidate timestamps conservative; the ID postings above
	// remain the exact field-aware NOT result.
	return all, allTS, err
}

func (n *not) ShouldSkip(_ index.FilterOp) (bool, error) {
	return false, nil
}

func (n *not) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["not"] = n.Inner
	return json.Marshal(data)
}

func (n *not) String() string {
	return convert.JSONToString(n)
}

type eq struct {
	*leaf
}

func newEq(indexRule *databasev1.IndexRule, values logical.LiteralExpr) *eq {
	return &eq{
		leaf: &leaf{
			Key:  newFieldKeyWithIndexRule(indexRule),
			Expr: values,
		},
	}
}

func (eq *eq) Execute(searcher index.GetSearcher, seriesID common.SeriesID, tr *index.RangeOpts) (posting.List, posting.List, error) {
	s, err := searcher(eq.Key.Type)
	if err != nil {
		return nil, nil, err
	}
	return s.MatchTerms(eq.Expr.Field(eq.Key.toIndex(seriesID, tr)))
}

func (eq *eq) ShouldSkip(tagFamilyFilters index.FilterOp) (bool, error) {
	return !tagFamilyFilters.Eq(eq.Key.Tags[0], eq.Expr.String()), nil
}

func (eq *eq) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["eq"] = eq.leaf
	return json.Marshal(data)
}

func (eq *eq) String() string {
	return convert.JSONToString(eq)
}

type match struct {
	*leaf
	opts *modelv1.Condition_MatchOption
}

func newMatch(indexRule *databasev1.IndexRule, values logical.LiteralExpr, opts *modelv1.Condition_MatchOption) *match {
	return &match{
		leaf: &leaf{
			Key:  newFieldKeyWithIndexRule(indexRule),
			Expr: values,
		},
		opts: opts,
	}
}

func (match *match) Execute(searcher index.GetSearcher, seriesID common.SeriesID, tr *index.RangeOpts) (posting.List, posting.List, error) {
	s, err := searcher(match.Key.Type)
	if err != nil {
		return nil, nil, err
	}
	bb := match.Expr.Bytes()
	matches := make([]string, len(bb))
	for i, v := range bb {
		matches[i] = string(v)
	}
	return s.Match(
		match.Key.toIndex(seriesID, tr),
		matches,
		match.opts,
	)
}

func (match *match) ShouldSkip(_ index.FilterOp) (bool, error) {
	return false, nil
}

func (match *match) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["match"] = match.leaf
	return json.Marshal(data)
}

func (match *match) String() string {
	return convert.JSONToString(match)
}

type rangeOp struct {
	*leaf
	Opts index.RangeOpts
}

func newRange(indexRule *databasev1.IndexRule, opts index.RangeOpts) *rangeOp {
	return &rangeOp{
		leaf: &leaf{
			Key: newFieldKeyWithIndexRule(indexRule),
		},
		Opts: opts,
	}
}

func (r *rangeOp) Execute(searcher index.GetSearcher, seriesID common.SeriesID, tr *index.RangeOpts) (posting.List, posting.List, error) {
	s, err := searcher(r.Key.Type)
	if err != nil {
		return nil, nil, err
	}
	return s.Range(r.Key.toIndex(seriesID, tr), r.Opts)
}

func (r *rangeOp) ShouldSkip(tagFamilyFilters index.FilterOp) (bool, error) {
	return tagFamilyFilters.Range(r.Key.Tags[0], r.Opts)
}

func (r *rangeOp) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	var builder strings.Builder
	if r.Opts.Lower != nil {
		if r.Opts.IncludesLower {
			builder.WriteString("[")
		} else {
			builder.WriteString("(")
		}
	}
	builder.WriteString(r.Opts.Lower.String())
	builder.WriteString(",")
	builder.WriteString(r.Opts.Upper.String())
	if r.Opts.Upper != nil {
		if r.Opts.IncludesUpper {
			builder.WriteString("]")
		} else {
			builder.WriteString(")")
		}
	}
	if r.Key.IndexRule != nil && r.Key.IndexRule.Metadata != nil && r.Key.Metadata != nil {
		data["key"] = r.Key.IndexRule.Metadata.Name + ":" + r.Key.Metadata.Group
	}
	data["range"] = builder.String()
	return json.Marshal(data)
}

func (r *rangeOp) String() string {
	return convert.JSONToString(r)
}

var (
	// ENode is an empty node.
	ENode = new(emptyNode)
	bList = new(bypassList)
)

type emptyNode struct{}

func (an emptyNode) Execute(_ index.GetSearcher, _ common.SeriesID, _ *index.RangeOpts) (posting.List, posting.List, error) {
	return bList, bList, nil
}

func (an emptyNode) String() string {
	return "empty"
}

func (an emptyNode) ShouldSkip(_ index.FilterOp) (bool, error) {
	return false, nil
}

type bypassList struct{}

func (bl bypassList) Contains(_ uint64) bool {
	// all items should be fetched
	return true
}

func (bl bypassList) IsEmpty() bool {
	return false
}

func (bl bypassList) Min() (uint64, error) {
	panic("not invoked")
}

func (bl bypassList) Max() (uint64, error) {
	panic("not invoked")
}

func (bl bypassList) Len() int {
	return 0
}

func (bl bypassList) Iterator() posting.Iterator {
	panic("not invoked")
}

func (bl bypassList) Clone() posting.List {
	panic("not invoked")
}

func (bl bypassList) Equal(_ posting.List) bool {
	panic("not invoked")
}

func (bl bypassList) Insert(_ uint64) {
	panic("not invoked")
}

func (bl bypassList) Intersect(_ posting.List) error {
	panic("not invoked")
}

func (bl bypassList) Difference(_ posting.List) error {
	panic("not invoked")
}

func (bl bypassList) Union(_ posting.List) error {
	panic("not invoked")
}

func (bl bypassList) UnionMany(_ []posting.List) error {
	panic("not invoked")
}

func (bl bypassList) AddIterator(_ posting.Iterator) error {
	panic("not invoked")
}

func (bl bypassList) AddRange(_ uint64, _ uint64) error {
	panic("not invoked")
}

func (bl bypassList) RemoveRange(_ uint64, _ uint64) error {
	panic("not invoked")
}

func (bl bypassList) Reset() {
	panic("not invoked")
}

func (bl bypassList) ToSlice() []uint64 {
	panic("not invoked")
}

func (bl bypassList) Marshall() ([]byte, error) {
	panic("not invoked")
}

func (bl bypassList) Unmarshall(_ []byte) error {
	panic("not invoked")
}

func (bl bypassList) SizeInBytes() int64 {
	panic("not invoked")
}
