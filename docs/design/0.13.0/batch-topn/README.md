# Batch TopN aggregation for historical data

Status: proposal. Issue: [apache/skywalking#13286](https://github.com/apache/skywalking/issues/13286).

## 1. Problem

TopN aggregation is maintained only while data is written. The write-path processor in
`banyand/measure/topn.go` watches a source measure and writes ranked results into the hidden
`_top_n_result` measure (`pkg/schema/topnschema/topnschema.go`). Data that is imported in bulk, or
that already moved to a warm or cold lifecycle stage, never passes through that processor, so its
TopN results do not exist. Running a TopN query over the raw source rows at read time is not a
substitute: `MeasureService.TopN` reads the pre-aggregated result, and scanning every historical row
on each query is the cost the pre-aggregation exists to avoid.

## 2. Current path

- A `TopNAggregation` schema names a source measure, ranking field, sort direction (top, bottom, or
  both), group-by tags, criteria, counter count, and LRU size
  (`api/proto/banyandb/database/v1/schema.proto`).
- For each source write, the processor keeps ranked counters per time window. At flush it writes
  one row to `_top_n_result` per group and direction. The row's entity is
  `(name, direction, group, parameters)`, its timestamp is the down-sampled window start, and its
  value is the encoded counter list.
- Queries read `_top_n_result` through `MeasureService.TopN`. A group's shards span the lifecycle
  stage nodes, so the ordinary measure query path can already reach data in every stage.

## 3. Goals

- Fill the TopN result of an existing `TopNAggregation` for an explicit historical time range.
- Cover data in every lifecycle stage without copying it back to hot storage.
- Produce rows with the same identity and encoding as the live processor, so one query reads both.
- Be safe to rerun, to cancel, and to run against a live cluster.

## 4. Non-goals

- Changing the `TopNAggregation` schema or the `_top_n_result` format.
- Replacing the live write-path processor or the generic materialized-view work in
  [`docs/design/0.12.0/measure-aggregation-mv/README.md`](../../0.12.0/measure-aggregation-mv/README.md).
- Backfilling arbitrary views. This is the TopN-specific step that the materialized-view plan lists
  as phase 4, and it can later be expressed as `BACKFILL <view>`.
- Automatic scheduling or continuous backfill. The command runs on demand.

## 5. Proposal

### 5.1 Reuse the aggregation schema as the job definition and output identity

`TopNAggregation` already defines everything the job needs: source measure, field, sort, group-by
tags, criteria, and counter count. The command names one of these schemas and a time range, and the
job writes rows under that schema's name. No new schema resource and no separate result name are
needed. A user who wants a distinct result creates a second `TopNAggregation` with the desired name
and the same parameters, then backfills it. This also keeps the live and batch paths from writing
two identities for the same ranking.

### 5.2 Command

```sh
bydbctl topn backfill -g sw_metric -n service_instance_cpm_minute_top_bottom_100 \
  --start 2026-01-01T00:00:00Z --end 2026-02-01T00:00:00Z \
  --window 1h --parallelism 2 --dry-run
```

- `--start` and `--end` are required and must be UTC. The range is half-open.
- `--window` is the aggregation window. It defaults to the source measure's `interval`, the same
  value the live processor uses. Windows are aligned to that interval. The last partial window is
  processed as written, with `--end` as its exclusive end.
- `--parallelism` bounds the number of windows in flight. It defaults to 1.
- `--dry-run` resolves the schema and prints the planned window count without reading or writing
  data.
- `--timeout` and `--batch-size` bound one window's read and write.

### 5.3 Execution

The command calls a new server-streaming RPC, `MeasureService.BackfillTopN`. The liaison handles it
because it already plans measure queries across data nodes and owns the write fan-out:

1. Load and validate the `TopNAggregation` schema and its source measure.
2. Split the range into aligned windows.
3. For each window, run the ordinary measure query over the source measure with the aggregation's
   criteria, projecting the ranking field and the group-by tags.
4. Feed the rows into the same ranking code the live processor uses, with one bounded counter set
   per group and direction. No LRU is needed because a window is processed once.
5. Encode each group's counter set with `TopNParameters` and write one `_top_n_result` row per group
   and direction at the window start. The row is routed with `topNResultShard`, so every window of
   a group lands on the same data node, as it does today.
6. Stream progress after each window: window start and end, rows read, groups written, and the
   overall window count.

The job adds no stage-specific code and does not read data files directly. It reads through the
normal query planner and writes through the normal write path, so it also works with future stages.

### 5.4 Idempotency and concurrency

- A window's output depends only on the source rows and the schema. Rerunning a window writes the
  same values with a newer version, which the existing merge resolves to the same result.
- Two jobs writing the same `(group, aggregation, window)` could race. The liaison holds a per
  `(group, aggregation)` job lock for the duration of the call and rejects a second job with
  `FailedPrecondition`. Windows inside one job are independent and may run in parallel.
- A live processor writing the same window uses a newer version. Users should backfill windows
  older than the live data, or use a separate aggregation name.
- Cancellation stops new windows, closes the in-flight query, and leaves already written windows in
  place. They are valid partial results, and a rerun overwrites them.

### 5.5 Memory and load

- One window holds at most `counters_number` rows per group and direction. The job also enforces an
  explicit group cap so that a window with very many groups fails with an error instead of growing
  without bound.
- `--parallelism` and `--batch-size` bound concurrent scans and writes. The job queries with the
  normal read path, so the memory protector and query quotas apply.
- Cold stages are read-only for the source. Results are written through the normal write path to
  the group's current stage.

## 6. Alternatives considered

- **Client-side aggregation in `bydbctl`.** It needs no RPC, but it moves every historical row to
  the client and makes the client responsible for server-side writes. The server path reuses the
  planner and the memory protector.
- **A new batch-task schema.** It duplicates the `TopNAggregation` fields and adds a second way to
  name the same result. Reusing the schema keeps one definition.
- **Reading snapshots like the lifecycle agent.** It would require the job to run beside each data
  node and to understand stage layouts. A normal query already spans the stages.

## 7. Testing

- Unit: one window, both directions, ties, criteria, group-by tags, int and float fields, and an
  empty window.
- Integration on a standalone node: backfill a range, query it through `MeasureService.TopN`, and
  compare with the live processor's rows for the same input.
- Integration with lifecycle: migrate a range to a warm stage, backfill it, and assert the query
  returns the same result as before migration.
- Rerun the same range and assert the result is unchanged.
- Cancel mid-range and assert written windows remain queryable, and a rerun completes.
- Concurrency: a second job for the same aggregation is rejected, and a job running beside live
  writes does not corrupt the result.
- Bounds: a window with more groups than the cap fails with the documented error.

## 8. Compatibility

- No schema, file-format, or `_top_n_result` changes.
- The new RPC is additive. Older clients keep the current behavior.
- Implementation follows in slices: the RPC and single-window aggregation, then window parallelism,
  then progress and cancellation.

## 9. Open questions

1. Should the job reject a range that overlaps the source measure's live retention, or only warn?
2. Should `--window` be allowed to differ from the source measure `interval`? A different window
   produces a different timestamp key from the live processor, so the default should stay tied to
   the schema.
3. Is a per `(group, aggregation)` job lock enough, or should a job also require the group to be
   outside an active lifecycle migration? A migration moves source data, not existing
   `_top_n_result` rows, so a concurrent migration should be safe, but the interaction needs a
   test.
