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

// Package measure_test contains integration test cases of the measure.
package measure_test

import (
	"time"

	g "github.com/onsi/ginkgo/v2"
	gm "github.com/onsi/gomega"

	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	measureTestData "github.com/apache/skywalking-banyandb/test/cases/measure/data"
)

var (
	// SharedContext is the parallel execution context.
	SharedContext helpers.SharedContext
	verify        = func(args helpers.Args) {
		test.EventuallyConsistently(func(innerGm gm.Gomega) {
			measureTestData.VerifyFn(innerGm, SharedContext, args)
		}, flags.EventuallyTimeout).Should(gm.Succeed())
	}
)

var measureEntries = []any{
	g.Entry("filter hidden tag projection", helpers.Args{Input: "filter_hidden_tag", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("index mode filter hidden tag projection", helpers.Args{Input: "index_mode_filter_hidden_tag", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("all", helpers.Args{Input: "all", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("all only fields", helpers.Args{Input: "all_only_fields", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("the max limit", helpers.Args{Input: "all_max_limit", Want: "all", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("filter by tag", helpers.Args{Input: "tag_filter", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("filter by a integer tag", helpers.Args{Input: "tag_filter_int", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("filter by an unknown tag", helpers.Args{Input: "tag_filter_unknown", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantEmpty: true}),
	g.Entry("group and max", helpers.Args{Input: "group_max", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("group and min", helpers.Args{Input: "group_min", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("group and sum", helpers.Args{Input: "group_sum", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("group and count", helpers.Args{Input: "group_count", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("group and mean", helpers.Args{Input: "group_mean", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("group without field", helpers.Args{Input: "group_no_field", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("top 2 by id", helpers.Args{Input: "top", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("bottom 2 by id", helpers.Args{Input: "bottom", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("top 5 by entity id", helpers.Args{Input: "top_entity", Duration: 30 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("bottom 5 by entity id", helpers.Args{Input: "bottom_entity", Duration: 30 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("top 2 by entity id in svc_1", helpers.Args{Input: "top_entity_svc", Duration: 30 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("bottom 2 by entity id in svc_1", helpers.Args{Input: "bottom_entity_svc", Duration: 30 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("order by time asc", helpers.Args{Input: "order_asc", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("order by time desc", helpers.Args{Input: "order_desc", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("order by tag asc", helpers.Args{Input: "order_tag_asc", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("order by tag desc", helpers.Args{Input: "order_tag_desc", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	// A normal-mode measure ordered by an index rule with a limit: the series index returns only the first series of the rule's
	// order and the query asks for more of them when those hold too few points in the time range.
	g.Entry("order by tag asc limit 2", helpers.Args{Input: "order_tag_asc_limit2", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("order by tag asc limit 4 crosses a tie of the tag", helpers.Args{Input: "order_tag_asc_limit4", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("order by tag asc offset 2 limit 2", helpers.Args{Input: "order_tag_asc_offset2_limit2", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("order by tag desc limit 2", helpers.Args{Input: "order_tag_desc_limit2", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("order by tag desc limit 4 crosses a tie of the tag", helpers.Args{Input: "order_tag_desc_limit4", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("limit 3,2", helpers.Args{Input: "limit", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("match a node", helpers.Args{Input: "match_node", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("match nodes", helpers.Args{Input: "match_nodes", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("filter by entity id", helpers.Args{Input: "entity", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("filter by several entity ids", helpers.Args{Input: "entity_in", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("filter with bound parameters", helpers.Args{Input: "params_bind", Want: "entity_in", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("filter by entity id and service id", helpers.Args{Input: "entity_service", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("without field", helpers.Args{Input: "no_field", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("invalid logical expression", helpers.Args{Input: "err_invalid_le", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantErr: true}),
	g.Entry("linked or expressions", helpers.Args{Input: "linked_or", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("In and not In expressions", helpers.Args{Input: "in", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("float64 value", helpers.Args{Input: "float", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("float64 aggregation:min", helpers.Args{Input: "float_agg_min", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("float64 top 3 by value DESC", helpers.Args{Input: "float_top", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("float64 bottom 3 by value ASC", helpers.Args{Input: "float_bottom", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("float64 sum top 3 by value DESC", helpers.Args{Input: "float_top_sum", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("float64 count top 3 by value DESC", helpers.Args{Input: "float_top_count", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("float64 mean top 3 by value DESC", helpers.Args{Input: "float_top_mean", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("all_latency", helpers.Args{Input: "all_latency", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("duplicated in a part", helpers.Args{Input: "duplicated_part", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("match a tag belongs to the entity", helpers.Args{Input: "entity_match", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("all of index mode", helpers.Args{Input: "index_mode_all", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("all of index mode in a larger time range",
		helpers.Args{Input: "index_mode_all", Want: "index_mode_all_xl", Duration: 96 * time.Hour, Offset: -72 * time.Hour, DisOrder: true}),
	g.Entry("all in all segments of index mode",
		helpers.Args{Input: "index_mode_all", Want: "index_mode_all_segs", Duration: 96 * time.Hour, Offset: -72 * time.Hour, DisOrder: true}),
	// Window reaches ~11 days back, past the index_mode group's 7-day TTL. The
	// expired ids 901/902 seeded at now-10d (see test/cases/init.go) sit in a
	// fully expired segment and must be dropped by the retention filter, leaving
	// exactly the in-retention rows of index_mode_all_xl. Without the filter the
	// expired rows leak in and this case fails.
	g.Entry("index mode excludes data expired beyond TTL",
		helpers.Args{Input: "index_mode_all", Want: "index_mode_all_xl", Duration: 288 * time.Hour, Offset: -264 * time.Hour, DisOrder: true}),
	g.Entry("order by desc of index mode", helpers.Args{Input: "index_mode_order_desc", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	// An explicit ORDER BY on an index-mode measure orders by timestamp (apache/skywalking#14218); the multi-segments suite runs
	// these across two segments.
	g.Entry("index mode time order: one segment, ORDER BY DESC returns the newest first",
		helpers.Args{Input: "index_mode_time_order_one_desc", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("index mode time order: one segment, ORDER BY DESC LIMIT 2 returns the two newest",
		helpers.Args{Input: "index_mode_time_order_one_desc_limit2", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("index mode time order: one segment, ORDER BY ASC returns the oldest first",
		helpers.Args{Input: "index_mode_time_order_one_asc", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("index mode time order: one segment, ORDER BY ASC LIMIT 2 returns the two oldest",
		helpers.Args{Input: "index_mode_time_order_one_asc_limit2", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("index mode time order: one segment, ORDER BY TIME DESC is the same order",
		helpers.Args{Input: "index_mode_time_order_one_time_desc", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("index mode time order: two segments, ORDER BY DESC puts the older segment last",
		helpers.Args{Input: "index_mode_time_order_two_desc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, ORDER BY DESC LIMIT 2 returns the two newest",
		helpers.Args{Input: "index_mode_time_order_two_desc_limit2", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, ORDER BY ASC puts the older segment first",
		helpers.Args{Input: "index_mode_time_order_two_asc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, ORDER BY ASC LIMIT 2 returns the two oldest",
		helpers.Args{Input: "index_mode_time_order_two_asc_limit2", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, ORDER BY TIME DESC is the same order",
		helpers.Args{Input: "index_mode_time_order_two_time_desc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: one segment, ORDER BY DESC LIMIT 1 returns the newest",
		helpers.Args{Input: "index_mode_time_order_one_desc_limit1", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("index mode time order: one segment, ORDER BY ASC LIMIT 1 returns the oldest",
		helpers.Args{Input: "index_mode_time_order_one_asc_limit1", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("index mode time order: two segments, ORDER BY DESC LIMIT 1 returns the newest",
		helpers.Args{Input: "index_mode_time_order_two_desc_limit1", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, ORDER BY ASC LIMIT 1 returns the oldest",
		helpers.Args{Input: "index_mode_time_order_two_asc_limit1", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, WHERE layer = 1 DESC: a newer row that fails the criteria does not shadow the older one",
		helpers.Args{Input: "index_mode_time_order_two_layer_eq_desc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, WHERE layer = 1 ASC",
		helpers.Args{Input: "index_mode_time_order_two_layer_eq_asc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, WHERE layer = 1 DESC LIMIT 1",
		helpers.Args{Input: "index_mode_time_order_two_layer_eq_desc_limit1", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, WHERE layer = 1 ASC LIMIT 1",
		helpers.Args{Input: "index_mode_time_order_two_layer_eq_asc_limit1", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, WHERE layer > 1 DESC: a newer row that passes the criteria shadows the older one",
		helpers.Args{Input: "index_mode_time_order_two_layer_gt_desc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, WHERE layer > 1 ASC",
		helpers.Args{Input: "index_mode_time_order_two_layer_gt_asc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, WHERE layer > 1 DESC LIMIT 1",
		helpers.Args{Input: "index_mode_time_order_two_layer_gt_desc_limit1", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode time order: two segments, WHERE layer > 1 ASC LIMIT 1",
		helpers.Args{Input: "index_mode_time_order_two_layer_gt_asc_limit1", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode layer order: two segments, ORDER BY layer DESC, newer rows shadow older ones",
		helpers.Args{Input: "index_mode_layer_order_two_desc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode layer order: two segments, ORDER BY layer DESC LIMIT 2, newer rows shadow older ones",
		helpers.Args{Input: "index_mode_layer_order_two_desc_limit2", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode layer order: two segments, ORDER BY layer DESC LIMIT 1, newer rows shadow older ones",
		helpers.Args{Input: "index_mode_layer_order_two_desc_limit1", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode layer order: two segments, ORDER BY layer ASC, newer rows shadow older ones",
		helpers.Args{Input: "index_mode_layer_order_two_asc", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode layer order: two segments, ORDER BY layer ASC LIMIT 2, newer rows shadow older ones",
		helpers.Args{Input: "index_mode_layer_order_two_asc_limit2", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("index mode layer order: two segments, ORDER BY layer ASC LIMIT 1, newer rows shadow older ones",
		helpers.Args{Input: "index_mode_layer_order_two_asc_limit1", Duration: 96 * time.Hour, Offset: -72 * time.Hour}),
	g.Entry("range of index mode", helpers.Args{Input: "index_mode_range", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("none of index mode", helpers.Args{Input: "index_mode_none", WantEmpty: true, Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("query by id in index mode", helpers.Args{Input: "index_mode_by_id", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("multi groups: unchanged", helpers.Args{Input: "multi_group_unchanged", Duration: 35 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("multi groups: new tag and fields", helpers.Args{Input: "multi_group_new_tag_field", Duration: 35 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("filter by non-existent tag", helpers.Args{Input: "filter_non_existent_tag", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantErr: true}),
	g.Entry("project non-existent tag", helpers.Args{Input: "project_non_existent_tag", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantErr: true}),
	g.Entry("project non-existent field", helpers.Args{Input: "project_non_existent_field", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantErr: true}),
	g.Entry("write mixed", helpers.Args{Input: "write_mixed", Duration: 15 * time.Minute, Offset: 25 * time.Minute, DisOrder: true}),
	g.Entry("filter by tag with NE", helpers.Args{Input: "tag_filter_ne", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("filter by tag with NOT IN", helpers.Args{Input: "tag_filter_not_in", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("filter by tag with GE", helpers.Args{Input: "tag_filter_ge", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("complex AND/OR", helpers.Args{Input: "complex_and_or", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("group sum with filter", helpers.Args{Input: "group_sum_with_filter", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	// time_bucket_metric is seeded at now-100s..now (20s apart); a 1-minute
	// bucket deterministically splits them 2/3/1 across three buckets
	// regardless of which wall-clock minute `now` lands on (see
	// test/cases/init.go).
	g.Entry("group by time bucket", helpers.Args{Input: "group_time_bucket", Duration: 4 * time.Minute, Offset: -3 * time.Minute}),
	g.Entry("group by time bucket and tag", helpers.Args{Input: "group_time_bucket_with_tag", Duration: 4 * time.Minute, Offset: -3 * time.Minute}),
	g.Entry("top of the time buckets", helpers.Args{Input: "group_time_bucket_with_tag_top", Duration: 4 * time.Minute, Offset: -3 * time.Minute}),
	// The three-way shape: TIME_BUCKET + a GroupBy tag that is NOT the
	// routing key (id), with COUNT_DISTINCT targeting the routing key
	// (entity_id) instead. validateCountDistinctPushdown never inspects
	// GroupBy.time_bucket, so the target-covers-the-routing-key branch is
	// what legalizes this -- the bucket is orthogonal. Same 4 groups as
	// group_time_bucket_with_tag above, counted distinctly rather than summed.
	g.Entry("group by time bucket and a non-routing tag, count distinct the entity tag",
		helpers.Args{Input: "group_count_distinct_time_bucket_with_tag", Duration: 4 * time.Minute, Offset: -3 * time.Minute}),
	// The off-cadence disagreement fixture (design §11): two points for the
	// same entity, 34s apart, both inside the single 1-minute bucket
	// [now+1m, now+2m) (see test/cases/init.go — offset a full minute past
	// `now` so the base time_bucket_metric_data.json's boundary point at
	// `now` doesn't leak into this window). COUNT_DISTINCT(entity_id) must
	// report 1 (one distinct entity) while COUNT(entity_id) reports 2 (two
	// rows) — the exact case a "one row per (entity, bucket)" assumption
	// would get wrong.
	g.Entry("group by time bucket, count distinct off-cadence",
		helpers.Args{Input: "group_count_distinct_off_cadence", Duration: time.Minute, Offset: time.Minute}),
	g.Entry("group by time bucket, count off-cadence",
		helpers.Args{Input: "group_count_off_cadence", Duration: time.Minute, Offset: time.Minute}),
	// GROUP BY entity_id (the routing key), COUNT_DISTINCT over an unrelated
	// normal tag -- decomposable via §7.4's "GroupBy covers the routing key"
	// branch, not "target covers the routing key" (see test/cases/init.go).
	g.Entry("group by entity, count distinct a normal tag",
		helpers.Args{Input: "group_count_distinct_by_entity", Duration: time.Minute, Offset: 2 * time.Minute}),
	g.Entry("group by entity, count a normal tag",
		helpers.Args{Input: "group_count_by_entity", Duration: time.Minute, Offset: 2 * time.Minute}),
	// composite_entity_metric's entity is [tag_b, tag_a]. GROUP BY tag_b,
	// COUNT_DISTINCT(tag_a): tag_b is covered because it's a GroupBy key,
	// tag_a is covered because it's the Agg target -- the two entity
	// components covered by *different* branches of §7.4's per-routing-tag
	// check simultaneously (see test/cases/init.go).
	g.Entry("group by one entity tag, count distinct the other entity tag",
		helpers.Args{Input: "group_count_distinct_composite_entity", Duration: 2 * time.Minute, Offset: -time.Minute}),
	g.Entry("group by one entity tag, count the other entity tag",
		helpers.Args{Input: "group_count_composite_entity", Duration: 2 * time.Minute, Offset: -time.Minute}),
	// index_mode_distinct_metric carries a real IndexRule on tag_x (a
	// non-entity tag) and is itself index_mode=true. GROUP BY the indexed
	// tag_x, COUNT_DISTINCT(entity_id): the target covers the routing key on
	// its own, so an indexed-but-unrelated GroupBy tag must not block
	// acceptance (see test/cases/init.go).
	g.Entry("group by an indexed tag, count distinct the entity tag",
		helpers.Args{Input: "group_count_distinct_index_mode", Duration: 2 * time.Minute, Offset: -time.Minute}),
	g.Entry("group by an indexed tag, count the entity tag",
		helpers.Args{Input: "group_count_index_mode", Duration: 2 * time.Minute, Offset: -time.Minute}),
	// cardinality_metric's entity is [user_id]; GROUP BY TIME_BUCKET('1m'),
	// user_id combines the time-bucket and tag-group branches of §7.4's
	// per-routing-tag pushdown check at once (design §7.2+§11 together).
	// See test/cases/init.go's cardinalityBase comment for the exact
	// per-bucket layout.
	g.Entry("group by time bucket, count distinct api key",
		helpers.Args{Input: "group_count_distinct_time_bucket", Duration: 3 * time.Minute, Offset: 5 * time.Minute}),
	// Same query, narrower bucket width -- proves the width is actually
	// read (5 rows spanning finer-grained buckets, some now empty), not
	// silently ignored.
	g.Entry("group by a narrower time bucket, count distinct api key",
		helpers.Args{Input: "group_count_distinct_time_bucket_30s", Duration: 3 * time.Minute, Offset: 5 * time.Minute}),
	// GROUP BY user_id (no time bucket), TOP 2 ranked by the COUNT_DISTINCT
	// tag-Agg's own output column (api_key) DESC, then LIMIT/OFFSET paginate
	// beneath TOP's truncation: user1 (3 distinct keys) ranks above user2
	// (2), and OFFSET 1/LIMIT 1 skips user1 to return user2 alone --
	// exercises convertTOP's widened tag-output resolution together with
	// pagination.
	g.Entry("top by count distinct api key, paged",
		helpers.Args{Input: "group_count_distinct_top_by_user", Duration: 3 * time.Minute, Offset: 5 * time.Minute}),
	g.Entry("top N with filter", helpers.Args{Input: "top_with_filter", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("index mode filter by NE", helpers.Args{Input: "index_mode_ne", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("index mode filter by LE on int", helpers.Args{Input: "index_mode_le", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("offset beyond results", helpers.Args{Input: "offset_empty", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantEmpty: true}),
	g.Entry("empty result for unmatched filter", helpers.Args{Input: "empty_result", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantEmpty: true}),

	// Generated test cases (Layer 1: leaf conditions)
	g.Entry("gen: leaf EQ string", helpers.Args{Input: "gen_leaf_eq_str", Want: "gen_leaf_eq_str", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: leaf NE string", helpers.Args{Input: "gen_leaf_ne_str", Want: "gen_leaf_ne_str", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: leaf LT string", helpers.Args{Input: "gen_leaf_lt_str", Want: "gen_leaf_lt_str", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: leaf GT string", helpers.Args{Input: "gen_leaf_gt_str", Want: "gen_leaf_gt_str", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: leaf LE string", helpers.Args{Input: "gen_leaf_le_str", Want: "gen_leaf_le_str", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: leaf GE string", helpers.Args{Input: "gen_leaf_ge_str", Want: "gen_leaf_ge_str", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: leaf IN str array", helpers.Args{Input: "gen_leaf_in_str_array", Want: "gen_leaf_in_str_array", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: leaf NOT IN str array",
		helpers.Args{Input: "gen_leaf_not_in_str_array", Want: "gen_leaf_not_in_str_array", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: leaf EQ int", helpers.Args{Input: "gen_leaf_eq_int", Want: "gen_leaf_eq_int", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("gen: leaf NE int", helpers.Args{Input: "gen_leaf_ne_int", Want: "gen_leaf_ne_int", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("gen: leaf LT int", helpers.Args{Input: "gen_leaf_lt_int", Want: "gen_leaf_lt_int", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("gen: leaf GT int", helpers.Args{Input: "gen_leaf_gt_int", Want: "gen_leaf_gt_int", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("gen: leaf LE int", helpers.Args{Input: "gen_leaf_le_int", Want: "gen_leaf_le_int", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("gen: leaf GE int", helpers.Args{Input: "gen_leaf_ge_int", Want: "gen_leaf_ge_int", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("gen: leaf IN int array",
		helpers.Args{Input: "gen_leaf_in_int_array", Want: "gen_leaf_in_int_array", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("gen: leaf NOT IN int array",
		helpers.Args{Input: "gen_leaf_not_in_int_array", Want: "gen_leaf_not_in_int_array", Duration: 25 * time.Minute, Offset: -20 * time.Minute, DisOrder: true}),
	g.Entry("gen: leaf MATCH string", helpers.Args{Input: "gen_leaf_match_str", Want: "gen_leaf_match_str", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: err IN with scalar value", helpers.Args{Input: "gen_err_in_scalar", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantErr: true}),
	g.Entry("gen: err MATCH on int field", helpers.Args{Input: "gen_err_match_int", Duration: 25 * time.Minute, Offset: -20 * time.Minute, WantErr: true}),
	// Generated test cases (Layer 2: tree conditions)
	g.Entry("gen: tree depth 1 leaf", helpers.Args{Input: "gen_tree_depth1_leaf", Want: "gen_tree_depth1_leaf", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: tree depth 2 AND",
		helpers.Args{Input: "gen_tree_depth2_and", Want: "gen_tree_depth2_and", DisOrder: true, Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: tree depth 2 OR",
		helpers.Args{Input: "gen_tree_depth2_or", Want: "gen_tree_depth2_or", DisOrder: true, Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: tree depth 3 AND/OR",
		helpers.Args{Input: "gen_tree_depth3_and_or", Want: "gen_tree_depth3_and_or", DisOrder: true, Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: tree depth 3 OR/AND",
		helpers.Args{Input: "gen_tree_depth3_or_and", Want: "gen_tree_depth3_or_and", DisOrder: true, Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: tree depth 5 deep AND",
		helpers.Args{Input: "gen_tree_depth5_deep_and", Want: "gen_tree_depth5_deep_and", DisOrder: true, Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: tree depth 5 deep OR", helpers.Args{Input: "gen_tree_depth5_deep_or", WantErr: true, Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	// Generated test cases (Layer 3: feature combinations)
	g.Entry("gen: mean top desc group order asc",
		helpers.Args{
			Input: "gen_feat_mean_top_desc_group_order_asc_0", Want: "gen_feat_mean_top_desc_group_order_asc_0",
			Duration: 25 * time.Minute, Offset: -20 * time.Minute,
		}),
	g.Entry("gen: mean top asc group order desc filter",
		helpers.Args{
			Input: "gen_feat_mean_top_asc_group_order_desc_filter_1", Want: "gen_feat_mean_top_asc_group_order_desc_filter_1",
			Duration: 25 * time.Minute, Offset: -20 * time.Minute,
		}),
	g.Entry("gen: mean group",
		helpers.Args{Input: "gen_feat_mean_group_2", Want: "gen_feat_mean_group_2", DisOrder: true, Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: mean top desc group order desc",
		helpers.Args{
			Input: "gen_feat_mean_top_desc_group_order_desc_3", Want: "gen_feat_mean_top_desc_group_order_desc_3",
			Duration: 25 * time.Minute, Offset: -20 * time.Minute,
		}),
	g.Entry("gen: mean top asc group order asc",
		helpers.Args{Input: "gen_feat_mean_top_asc_group_order_asc_4", Want: "gen_feat_mean_top_asc_group_order_asc_4", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: mean group order asc",
		helpers.Args{Input: "gen_feat_mean_group_order_asc_5", Want: "gen_feat_mean_group_order_asc_5", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: max group order desc",
		helpers.Args{Input: "gen_feat_max_group_order_desc_6", Want: "gen_feat_max_group_order_desc_6", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: min group order desc",
		helpers.Args{Input: "gen_feat_min_group_order_desc_7", Want: "gen_feat_min_group_order_desc_7", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: count group order desc",
		helpers.Args{Input: "gen_feat_count_group_order_desc_8", Want: "gen_feat_count_group_order_desc_8", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	g.Entry("gen: sum group order desc",
		helpers.Args{Input: "gen_feat_sum_group_order_desc_9", Want: "gen_feat_sum_group_order_desc_9", Duration: 25 * time.Minute, Offset: -20 * time.Minute}),
	// COUNT_DISTINCT closes the design's own flagged gap (§11): the layer-3
	// pairwise generator hard-coded {MEAN,MAX,MIN,COUNT,SUM} and would have
	// silently under-covered the sixth function. BydbQL now supports
	// COUNT_DISTINCT/tag-Agg (apache/skywalking#14091), so RenderQL's
	// generated .ql renders correctly and this case verifies end to end.
	g.Entry("gen: count distinct group order desc",
		helpers.Args{
			Input: "gen_feat_count_distinct_group_order_desc_10", Want: "gen_feat_count_distinct_group_order_desc_10",
			Duration: 25 * time.Minute, Offset: -20 * time.Minute,
		}),
}

// RegisterTable registers the measure test table with the given description.
func RegisterTable(description string) bool {
	return g.DescribeTable(description, append([]any{verify}, measureEntries...)...)
}

// RegisterStreamTable registers the measure test table against the streamed query, which must return what the unary
// query and the fixtures do. Suites opt in, because every entry runs once for each chunk size.
func RegisterStreamTable(description string) bool {
	return g.DescribeTable(description, append([]any{func(args helpers.Args) {
		gm.Eventually(func(innerGm gm.Gomega) {
			measureTestData.VerifyStreamFn(innerGm, SharedContext, args)
		}, flags.EventuallyTimeout).Should(gm.Succeed())
	}}, measureEntries...)...)
}

var _ = RegisterTable("Scanning Measures")
