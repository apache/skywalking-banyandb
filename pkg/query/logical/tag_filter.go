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
	"encoding/json"
	"fmt"
	"strings"

	"github.com/pkg/errors"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/nativeanalysis"
)

var errUnsupportedLogicalOperation = errors.New("unsupported logical operation")

// TagValueIndexAccessor provides accessor to get TagValue by two indexes, i.e. tagFamilyIndex and tagIndex.
// It works like a matrix.
type TagValueIndexAccessor interface {
	GetTagValue(tagFamilyIdx, tagIdx int) *modelv1.TagValue
}

// TagFamilies wraps a slice of TagFamily.
type TagFamilies []*modelv1.TagFamily

// GetTagValue gets TagValue from the underlying TagFamily slice.
func (tfs TagFamilies) GetTagValue(tagFamilyIdx, tagIdx int) *modelv1.TagValue {
	if len(tfs)-1 < tagFamilyIdx {
		return nil
	}
	tags := tfs[tagFamilyIdx].GetTags()
	if len(tags)-1 < tagIdx {
		return nil
	}
	return tags[tagIdx].GetValue()
}

// TagFamiliesForWrite wraps a slice of TagFamilyForWrite.
type TagFamiliesForWrite []*modelv1.TagFamilyForWrite

// GetTagValue gets TagValue from the underlying TagFamilyForWrite slice.
func (tffws TagFamiliesForWrite) GetTagValue(tagFamilyIdx, tagIdx int) *modelv1.TagValue {
	if len(tffws)-1 < tagFamilyIdx {
		return nil
	}
	tagVals := tffws[tagFamilyIdx].GetTags()
	if len(tagVals)-1 < tagIdx {
		return nil
	}
	return tagVals[tagIdx]
}

// TagFilter allows matching a tag based on a predicate.
type TagFilter interface {
	fmt.Stringer
	Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error)
}

// BuildSimpleTagFilter returns a TagFilter without any local-index, global index, sharding key support.
func BuildSimpleTagFilter(criteria *modelv1.Criteria) (TagFilter, error) {
	return BuildTagFilter(criteria, nil, nil, emptyIndexChecker{}, false, "")
}

// BuildTagFilter returns a TagFilter.
func BuildTagFilter(criteria *modelv1.Criteria, entityDict map[string]int, schema Schema,
	indexChecker IndexChecker, hasGlobalIndex bool, skippedTagNames ...string,
) (TagFilter, error) {
	if criteria == nil {
		return DummyFilter, nil
	}
	switch criteria.GetExp().(type) {
	case *modelv1.Criteria_Condition:
		cond := criteria.GetCondition()
		if schema != nil {
			if tagSpec := schema.FindTagSpecByName(cond.Name); tagSpec == nil {
				return nil, errors.WithMessagef(ErrTagNotDefined, "tag %q does not exist in the current schema", cond.Name)
			}
		}
		var expr ComparableExpr
		var err error
		_, indexRule := indexChecker.IndexRuleDefined(cond.Name)
		expr, err = parseExpr(cond.Value, indexRule.GetAnalyzer())
		if err != nil {
			return nil, err
		}
		if _, ok := entityDict[cond.Name]; ok && !hasGlobalIndex {
			return DummyFilter, nil
		}
		for _, skippedTagName := range skippedTagNames {
			if cond.Name == skippedTagName {
				return DummyFilter, nil
			}
		}
		return parseFilter(cond, expr, schema, indexChecker)
	case *modelv1.Criteria_Le:
		le := criteria.GetLe()
		left, err := BuildTagFilter(le.Left, entityDict, schema, indexChecker, hasGlobalIndex, skippedTagNames...)
		if err != nil {
			return nil, err
		}
		right, err := BuildTagFilter(le.Right, entityDict, schema, indexChecker, hasGlobalIndex, skippedTagNames...)
		if err != nil {
			return nil, err
		}
		if left == DummyFilter && right == DummyFilter {
			return DummyFilter, nil
		}
		switch le.Op {
		case modelv1.LogicalExpression_LOGICAL_OP_AND:
			and := newAndLogicalNode(2)
			and.append(left).append(right)
			return and, nil
		case modelv1.LogicalExpression_LOGICAL_OP_OR:
			if hasGlobalIndex {
				return nil, errors.WithMessage(errUnsupportedLogicalOperation, "global index doesn't support OR")
			}
			or := newOrLogicalNode(2)
			or.append(left).append(right)
			return or, nil
		}
	}
	return nil, ErrInvalidCriteriaType
}

func parseFilter(cond *modelv1.Condition, expr ComparableExpr, schema Schema, indexChecker IndexChecker) (TagFilter, error) {
	switch cond.Op {
	case modelv1.Condition_BINARY_OP_GT:
		return newRangeTag(cond.Name, rangeOpts{
			Lower: expr,
		}), nil
	case modelv1.Condition_BINARY_OP_GE:
		return newRangeTag(cond.Name, rangeOpts{
			IncludesLower: true,
			Lower:         expr,
		}), nil
	case modelv1.Condition_BINARY_OP_LT:
		return newRangeTag(cond.Name, rangeOpts{
			Upper: expr,
		}), nil
	case modelv1.Condition_BINARY_OP_LE:
		return newRangeTag(cond.Name, rangeOpts{
			IncludesUpper: true,
			Upper:         expr,
		}), nil
	case modelv1.Condition_BINARY_OP_EQ:
		return newEqTag(cond.Name, expr), nil
	case modelv1.Condition_BINARY_OP_MATCH:
		return newMatchTag(cond.Name, expr, indexChecker), nil
	case modelv1.Condition_BINARY_OP_NE:
		return newNotTag(newEqTag(cond.Name, expr)), nil
	case modelv1.Condition_BINARY_OP_HAVING:
		return newHavingTag(cond.Name, expr), nil
	case modelv1.Condition_BINARY_OP_NOT_HAVING:
		return newNotTag(newHavingTag(cond.Name, expr)), nil
	case modelv1.Condition_BINARY_OP_IN:
		if schema != nil {
			tagSpec := schema.FindTagSpecByName(cond.Name)
			if tagSpec != nil && (tagSpec.Spec.GetType() == databasev1.TagType_TAG_TYPE_STRING_ARRAY || tagSpec.Spec.GetType() == databasev1.TagType_TAG_TYPE_INT_ARRAY) {
				return nil, errors.WithMessagef(ErrUnsupportedConditionOp, "in condition is not supported for array type")
			}
		}
		return newInTag(cond.Name, expr), nil
	case modelv1.Condition_BINARY_OP_NOT_IN:
		if schema != nil {
			tagSpec := schema.FindTagSpecByName(cond.Name)
			if tagSpec != nil && (tagSpec.Spec.GetType() == databasev1.TagType_TAG_TYPE_STRING_ARRAY || tagSpec.Spec.GetType() == databasev1.TagType_TAG_TYPE_INT_ARRAY) {
				return nil, errors.WithMessagef(ErrUnsupportedConditionOp, "not in condition is not supported for array type")
			}
		}
		return newNotTag(newInTag(cond.Name, expr)), nil
	default:
		return nil, errors.WithMessagef(ErrUnsupportedConditionOp, "tag filter parses %v", cond)
	}
}

// textAnalyzers are the analyzer names a tag string is tokenized with; any
// other name, including empty, leaves the value as a literal.
var textAnalyzers = map[string]struct{}{
	index.AnalyzerKeyword:  {},
	index.AnalyzerSimple:   {},
	index.AnalyzerStandard: {},
	index.AnalyzerURL:      {},
}

func parseExpr(value *modelv1.TagValue, analyzerName string) (ComparableExpr, error) {
	if _, known := textAnalyzers[analyzerName]; known {
		if _, ok := value.Value.(*modelv1.TagValue_Str); ok {
			strArr, err := nativeanalysis.Tokens(analyzerName, []byte(value.GetStr().Value))
			if err != nil {
				return nil, err
			}
			return &strArrLiteral{
				arr: strArr,
			}, nil
		}
		return nil, errors.WithMessagef(ErrUnsupportedConditionValue, "tag filter parses %v", value)
	}

	switch v := value.Value.(type) {
	case *modelv1.TagValue_Str:
		return &strLiteral{v.Str.GetValue()}, nil
	case *modelv1.TagValue_StrArray:
		return &strArrLiteral{
			arr: v.StrArray.GetValue(),
		}, nil
	case *modelv1.TagValue_Int:
		return &int64Literal{
			int64: v.Int.GetValue(),
		}, nil
	case *modelv1.TagValue_IntArray:
		return &int64ArrLiteral{
			arr: v.IntArray.GetValue(),
		}, nil
	case *modelv1.TagValue_Null:
		return nullLiteralExpr, nil
	}
	return nil, errors.WithMessagef(ErrUnsupportedConditionValue, "tag filter parses %v", value)
}

// DummyFilter matches any predicate.
var DummyFilter = new(dummyTagFilter)

type dummyTagFilter struct{}

func (dummyTagFilter) Match(_ TagValueIndexAccessor, _ TagSpecRegistry) (bool, error) {
	return true, nil
}

func (dummyTagFilter) String() string { return "dummy" }

type logicalNodeOP interface {
	TagFilter
	merge(...bool) bool
}

type logicalNode struct {
	SubNodes []TagFilter `json:"sub_nodes,omitempty"`
}

func (n *logicalNode) append(sub TagFilter) *logicalNode {
	if sub == DummyFilter {
		return n
	}
	n.SubNodes = append(n.SubNodes, sub)
	return n
}

func isMatch(accessor TagValueIndexAccessor, registry TagSpecRegistry, n *logicalNode, lp logicalNodeOP) (bool, error) {
	var result *bool
	for _, sn := range n.SubNodes {
		r, err := sn.Match(accessor, registry)
		if err != nil {
			return false, err
		}
		if result == nil {
			result = &r
			continue
		}
		mr := lp.merge(*result, r)
		result = &mr
	}
	return *result, nil
}

type andLogicalNode struct {
	*logicalNode
}

func newAndLogicalNode(size int) *andLogicalNode {
	return &andLogicalNode{
		logicalNode: &logicalNode{
			SubNodes: make([]TagFilter, 0, size),
		},
	}
}

func (an *andLogicalNode) merge(bb ...bool) bool {
	for _, b := range bb {
		if !b {
			return false
		}
	}
	return true
}

func (an *andLogicalNode) Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error) {
	return isMatch(accessor, registry, an.logicalNode, an)
}

func (an *andLogicalNode) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["and"] = an.logicalNode.SubNodes
	return json.Marshal(data)
}

func (an *andLogicalNode) String() string {
	return convert.JSONToString(an)
}

type orLogicalNode struct {
	*logicalNode
}

func newOrLogicalNode(size int) *orLogicalNode {
	return &orLogicalNode{
		logicalNode: &logicalNode{
			SubNodes: make([]TagFilter, 0, size),
		},
	}
}

func (on *orLogicalNode) merge(bb ...bool) bool {
	for _, b := range bb {
		if b {
			return true
		}
	}
	return false
}

func (on *orLogicalNode) Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error) {
	return isMatch(accessor, registry, on.logicalNode, on)
}

func (on *orLogicalNode) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["or"] = on.logicalNode.SubNodes
	return json.Marshal(data)
}

func (on *orLogicalNode) String() string {
	return convert.JSONToString(on)
}

type tagLeaf struct {
	TagFilter
	Expr LiteralExpr
	Name string
}

func (l *tagLeaf) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["name"] = l.Name
	data["expr"] = l.Expr.String()
	return json.Marshal(data)
}

type notTag struct {
	TagFilter
	Inner TagFilter
}

func newNotTag(inner TagFilter) *notTag {
	return &notTag{
		Inner: inner,
	}
}

func (n *notTag) Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error) {
	b, err := n.Inner.Match(accessor, registry)
	if err != nil {
		return false, err
	}
	return !b, nil
}

func (n *notTag) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["not"] = n.Inner
	return json.Marshal(data)
}

func (n *notTag) String() string {
	return convert.JSONToString(n)
}

type inTag struct {
	*tagLeaf
}

func newInTag(tagName string, values LiteralExpr) *inTag {
	return &inTag{
		tagLeaf: &tagLeaf{
			Name: tagName,
			Expr: values,
		},
	}
}

func (h *inTag) String() string {
	return convert.JSONToString(h)
}

func (h *inTag) Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error) {
	expr, err := tagExpr(accessor, registry, h.Name, "")
	if err != nil {
		return false, err
	}
	return expr.BelongTo(h.Expr), nil
}

type eqTag struct {
	*tagLeaf
}

func newEqTag(tagName string, values LiteralExpr) *eqTag {
	return &eqTag{
		tagLeaf: &tagLeaf{
			Name: tagName,
			Expr: values,
		},
	}
}

func (eq *eqTag) Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error) {
	expr, err := tagExpr(accessor, registry, eq.Name, "")
	if err != nil {
		return false, err
	}
	return eq.Expr.Equal(expr), nil
}

func (eq *eqTag) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["eq"] = eq.tagLeaf
	return json.Marshal(data)
}

func (eq *eqTag) String() string {
	return convert.JSONToString(eq)
}

type rangeOpts struct {
	Upper         ComparableExpr
	Lower         ComparableExpr
	IncludesUpper bool
	IncludesLower bool
}

type rangeTag struct {
	*tagLeaf
	Opts rangeOpts
}

func newRangeTag(tagName string, opts rangeOpts) *rangeTag {
	return &rangeTag{
		tagLeaf: &tagLeaf{
			Name: tagName,
		},
		Opts: opts,
	}
}

func (r *rangeTag) Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error) {
	expr, err := tagExpr(accessor, registry, r.Name, "")
	if err != nil {
		return false, err
	}
	if r.Opts.Lower != nil {
		lower := r.Opts.Lower
		c, b := lower.Compare(expr)
		if !b {
			return false, nil
		}
		if r.Opts.IncludesLower {
			if c > 0 {
				return false, nil
			}
		} else {
			if c >= 0 {
				return false, nil
			}
		}
	}
	if r.Opts.Upper != nil {
		upper := r.Opts.Upper
		c, b := upper.Compare(expr)
		if !b {
			return false, nil
		}
		if r.Opts.IncludesUpper {
			if c < 0 {
				return false, nil
			}
		} else {
			if c <= 0 {
				return false, nil
			}
		}
	}
	return true, nil
}

func (r *rangeTag) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	var builder strings.Builder
	if r.Opts.Lower != nil {
		if r.Opts.IncludesLower {
			builder.WriteString("[")
		} else {
			builder.WriteString("(")
		}
		builder.WriteString(r.Opts.Lower.String())
	}
	if r.Opts.Upper != nil {
		builder.WriteString(",")
		builder.WriteString(r.Opts.Upper.String())
		if r.Opts.IncludesUpper {
			builder.WriteString("]")
		} else {
			builder.WriteString(")")
		}
	}
	data["key"] = r.tagLeaf.Name
	data["range"] = builder.String()
	return json.Marshal(data)
}

func (r *rangeTag) String() string {
	return convert.JSONToString(r)
}

func tagExpr(accessor TagValueIndexAccessor, registry TagSpecRegistry, tagName string, analyzerName string) (ComparableExpr, error) {
	tagSpec := registry.FindTagSpecByName(tagName)
	if tagSpec != nil {
		tagVal := accessor.GetTagValue(tagSpec.TagFamilyIdx, tagSpec.TagIdx)
		if tagVal != nil {
			// Trace treats a null text cell as a non-match. Other models can require a type error.
			if _, null := tagVal.Value.(*modelv1.TagValue_Null); null && analyzerName != "" {
				if policy, ok := registry.(interface{ NullTextIsNonMatch() bool }); ok && policy.NullTextIsNonMatch() {
					return nullLiteralExpr, nil
				}
			}
			return parseExpr(tagVal, analyzerName)
		}
		return nil, errors.WithMessagef(ErrTagNotDefined, "tag value is nil for tag %q, tagSpec: %+v", tagName, tagSpec)
	}
	return nil, errors.WithMessagef(ErrTagNotDefined, "tag %q does not exist in the current schema", tagName)
}

type matchTag struct {
	*tagLeaf
	indexChecker IndexChecker
}

func newMatchTag(tagName string, values LiteralExpr, indexChecker IndexChecker) *matchTag {
	return &matchTag{
		tagLeaf: &tagLeaf{
			Name: tagName,
			Expr: values,
		},
		indexChecker: indexChecker,
	}
}

func (m *matchTag) Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error) {
	_, indexRule := m.indexChecker.IndexRuleDefined(m.Name)
	expr, err := tagExpr(accessor, registry, m.Name, indexRule.GetAnalyzer())
	if err != nil {
		return false, err
	}
	return expr.Contains(m.Expr), nil
}

func (m *matchTag) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["match"] = m.tagLeaf
	return json.Marshal(data)
}

func (m *matchTag) String() string {
	return convert.JSONToString(m)
}

type havingTag struct {
	*tagLeaf
}

func newHavingTag(tagName string, values LiteralExpr) *havingTag {
	return &havingTag{
		tagLeaf: &tagLeaf{
			Name: tagName,
			Expr: values,
		},
	}
}

func (h *havingTag) Match(accessor TagValueIndexAccessor, registry TagSpecRegistry) (bool, error) {
	expr, err := tagExpr(accessor, registry, h.Name, "")
	if err != nil {
		return false, err
	}
	return expr.Contains(h.Expr), nil
}

func (h *havingTag) MarshalJSON() ([]byte, error) {
	data := make(map[string]interface{}, 1)
	data["having"] = h.tagLeaf
	return json.Marshal(data)
}

func (h *havingTag) String() string {
	return convert.JSONToString(h)
}
