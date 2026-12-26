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
	"context"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/index/nativeadapter"
	"github.com/apache/skywalking-banyandb/pkg/index/posting"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
)

type customNonNativeFilter struct{}

func (customNonNativeFilter) Execute(index.GetSearcher, common.SeriesID, *index.RangeOpts) (posting.List, posting.List, error) {
	return nil, nil, nil
}
func (customNonNativeFilter) String() string { return "custom" }

func (customNonNativeFilter) ShouldSkip(index.FilterOp) (bool, error) { return false, nil }

func TestBuildPostingFilterParityWithExecute(t *testing.T) {
	owner, err := native.NewOwner(native.OwnerOptions{Lease: streamLease{}})
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	adapter := &nativeadapter.Adapter{Owner: owner}

	statusRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "status-idx", Id: 1},
		Tags:     []string{"status"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
	}
	latencyRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "latency-idx", Id: 2},
		Tags:     []string{"latency"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
	}
	msgRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "msg-idx", Id: 3},
		Tags:     []string{"msg"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
		Analyzer: index.AnalyzerSimple,
	}

	var docs index.Documents
	rows := []struct {
		status  string
		msg     string
		id      uint64
		ts      int64
		latency int64
		hasMsg  bool
	}{
		{id: 1, ts: 100, status: "ok", latency: 10, msg: "alpha beta", hasMsg: true},
		{id: 2, ts: 200, status: "err", latency: 50, msg: "beta gamma", hasMsg: true},
		{id: 3, ts: 300, status: "ok", latency: 100, msg: "alpha gamma", hasMsg: true},
		{id: 4, ts: 400, status: "warn", latency: 200, hasMsg: false},
	}
	for _, r := range rows {
		fields := []index.Field{
			index.NewStringField(index.FieldKey{IndexRuleID: 1, SeriesID: 1}, r.status),
			index.NewIntField(index.FieldKey{IndexRuleID: 2, SeriesID: 1}, r.latency),
		}
		if r.hasMsg {
			fields = append(fields, index.NewStringField(index.FieldKey{IndexRuleID: 3, SeriesID: 1, Analyzer: index.AnalyzerSimple}, r.msg))
		}
		docs = append(docs, index.Document{DocID: r.id, Timestamp: r.ts, Fields: fields})
	}
	require.NoError(t, adapter.Batch(context.Background(), index.Batch{Documents: docs}))

	strExpr := func(val string) logical.LiteralExpr {
		e, parseErr := logical.ParseExpr(&modelv1.Condition{
			Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: val}}},
		})
		require.NoError(t, parseErr)
		return e
	}
	intExpr := func(val int64) logical.LiteralExpr {
		e, parseErr := logical.ParseExpr(&modelv1.Condition{
			Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: val}}},
		})
		require.NoError(t, parseErr)
		return e
	}

	tr := index.NewIntRangeOpts(100, 400, true, true)
	cases := []struct {
		filter     index.Filter
		name       string
		wantBypass bool
	}{
		{name: "eq", filter: newEq(statusRule, strExpr("ok"))},
		{name: "not-eq", filter: newNot(statusRule, newEq(statusRule, strExpr("ok")))},
		{name: "range-ge", filter: newRange(latencyRule, intExpr(50).RangeOpts(false, true, false))},
		{name: "and-eq-range", filter: func() index.Filter {
			a := newAnd(2)
			a.append(newEq(statusRule, strExpr("ok"))).append(newRange(latencyRule, intExpr(50).RangeOpts(false, true, false)))
			return a
		}()},
		{name: "or-eq", filter: func() index.Filter {
			o := newOr(2)
			o.append(newEq(statusRule, strExpr("err"))).append(newEq(statusRule, strExpr("warn")))
			return o
		}()},
		{name: "match-or", filter: newMatch(msgRule, strExpr("alpha gamma"), &modelv1.Condition_MatchOption{Operator: modelv1.Condition_MatchOption_OPERATOR_OR})},
		{name: "match-and", filter: newMatch(msgRule, strExpr("alpha gamma"), &modelv1.Condition_MatchOption{Operator: modelv1.Condition_MatchOption_OPERATOR_AND})},
		{name: "not-absent-field", filter: newNot(msgRule, newMatch(msgRule, strExpr("alpha"), nil))},
		{name: "and-with-enode", filter: func() index.Filter {
			a := newAnd(2)
			a.append(ENode).append(newEq(statusRule, strExpr("ok")))
			return a
		}()},
		{name: "or-with-enode-bypass", filter: func() index.Filter {
			o := newOr(2)
			o.append(ENode).append(newEq(statusRule, strExpr("ok")))
			return o
		}(), wantBypass: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pf, bypass, ok, buildErr := BuildPostingFilter(tc.filter, nativeadapter.DefaultMaxTerms)
			require.NoError(t, buildErr)
			require.True(t, ok)
			require.Equal(t, tc.wantBypass, bypass)
			if tc.wantBypass {
				return
			}
			searcher, searchErr := adapter.NewSearcher(context.Background(), nativeadapter.SearcherOptions{
				MaxTerms: nativeadapter.DefaultMaxTerms,
			})
			require.NoError(t, searchErr)
			defer func() { require.NoError(t, searcher.Close()) }()
			wantPL, _, execErr := tc.filter.Execute(func(databasev1.IndexRule_Type) (index.Searcher, error) {
				return searcher, nil
			}, 1, &tr)
			require.NoError(t, execErr)
			wantIDs := wantPL.ToSlice()
			sort.Slice(wantIDs, func(i, j int) bool { return wantIDs[i] < wantIDs[j] })

			iter, sortErr := searcher.SortFiltered(context.Background(), []common.SeriesID{1}, index.FieldKey{
				TagName:   nativeadapter.TimestampSortField,
				TimeRange: &tr,
			}, modelv1.Sort_SORT_ASC, nil, 2, pf)
			require.NoError(t, sortErr)
			var gotIDs []uint64
			for iter.Next() {
				gotIDs = append(gotIDs, iter.Val().DocID)
			}
			require.NoError(t, iter.Close())
			sort.Slice(gotIDs, func(i, j int) bool { return gotIDs[i] < gotIDs[j] })
			require.Equal(t, wantIDs, gotIDs)
		})
	}

	_, _, ok, err := BuildPostingFilter(customNonNativeFilter{}, nativeadapter.DefaultMaxTerms)
	require.NoError(t, err)
	require.False(t, ok, "unknown custom filters must report ok=false")
}
