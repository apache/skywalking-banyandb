# Top over time buckets in bounded memory

Part of [#14298](https://github.com/apache/skywalking/issues/14298). Implemented; "today" below is the liaison before it.

## Problem

A distributed time-bucketed aggregation is reduced bucket by bucket, for one group or several (#1534). Adding a `Top`
turns that off: the liaison keeps every bucket of the time range until all scans end, then picks N rows.

`Top` does need every bucket before it can answer. It does not need to keep them.

## Proposal

Reduce the buckets as they stream, and feed each finished bucket to the existing `BatchTop`, which keeps the best N rows.
The result is returned when the scans end, as today.

The liaison then holds the open buckets and N rows, however long the time range is. Nothing changes on the wire or on the
data nodes: they already get the query without its `Top`.

## Memory

`Top` and the open buckets below it charge the query's memory tracker before they allocate:

- each kept row with its strings and bytes, its heap slot and its slot in the sorted result. When a row replaces another,
  the new one is charged before the old one is returned, since both exist for a moment;
- each group of an open bucket: the flat 512 bytes of today, plus its key and tags at their real size and its place in the
  tie order;
- the copy of the key kept per shard and storage group to drop replicas, and the buffers the keys are built in;
- one batch of a finished bucket's rows and one batch of output, 1,024 rows each by default. A finished bucket is read one
  batch at a time and sorted in place.

A bucket's charge is returned once its rows have gone to `Top`. The rest is returned when the result ends or is closed, also
after an error or a cancel. A query over the limit fails with the usual memory budget error.

A prototype that charges an estimate of these, in a unit test: two groups, one node and one shard each, 32 services per
bucket, one bucket per chunk, the default batch size, Top 10. "Tracker" is the peak charge. "Heap" is the live heap after a
GC, sampled about 20 times per node between chunks, so it misses short peaks inside a step.

| key size | buckets | today: tracker | today: heap | proposed: tracker | proposed: heap |
|---|---|---|---|---|---|
| 8 B | 50 | 2.2 MB | 2.1 MB | 1.4 MB | 1.1 MB |
| 8 B | 400 | 7.9 MB | 8.4 MB | 1.4 MB | 1.1 MB |
| 8 B | 1,600 | 27.6 MB | 30.6 MB | 1.4 MB | 1.1 MB |
| 1 KB | 50 | 2.3 MB | 9.0 MB | 1.8 MB | 1.4 MB |
| 1 KB | 400 | 8.0 MB | 64.1 MB | 1.8 MB | 1.4 MB |
| 1 KB | 1,600 | 27.7 MB | 253.4 MB | 1.8 MB | 1.4 MB |

The time range no longer matters. These still do, each changed alone from the setup above, with 8 B keys unless noted:

| change | proposed: tracker | proposed: heap |
|---|---|---|
| 5,000 services, 50 or 400 buckets | 12.5 MB | 7.1 MB |
| 32 buckets per chunk, which are then all open together (1,600 buckets) | 3.5 MB | 1.7 MB |
| 8 shards, 1 KB keys (400 buckets) | 3.9 MB | 2.2 MB |
| Top 5,000 (400 buckets) | 3.9 MB | 3.4 MB |
| 1 MB keys, 4 services, 10 or 40 buckets | 66.4 MB | 46.4 MB |
| one 1 MB key that enters and leaves the top, the others 1 KB (400 buckets) | 12.3 MB | 6.6 MB |

Nodes that are far apart in time also keep more buckets open, as without `Top`.

**Some queries that pass today will be refused.** With 1 KB keys, 400 buckets, Top 10,000 and a limit of 8 MiB, today's query
passes while it holds 64 MB, because the keys are not counted. With this change it is refused. The real sizes are charged
only for a bucketed query with `Top`; doing it for the other aggregations is a separate change.

## Same rows as today?

**Ties stay as today.** The earlier bucket wins, then the first scan that has the key, then the key's position in that scan.
Each group remembers that place, and a finished bucket is sorted by it before `Top` sees it. A replica's row that is dropped
as a duplicate still counts for the place, because today it would have come first.

**Values are those of the same query without `Top`.** `Top` ranks what the streaming bucket reducer computes, so for the same
chunks adding `Top` does not change a number. Compared with today's `Top`, other rows can win when:

- replicas of a shard disagree: the copy the liaison reads first counts, not the one of the first scan;
- a float total depends on the order of adding;
- a projected tag that is not a group key differs between partials: it comes from the one read first.

Which one is read first depends on how the nodes cut their chunks, as it already does for bucketed queries without `Top`. The
release notes will name both this and the refused queries.

In the prototype, 600 random layouts with ties and agreeing replicas gave the same rows as today. In 300 with disagreeing
replicas, the top 5 were the best 5 values of the query without `Top`; today's `Top` computes other values in all of them.
Floats, nulls and projected tags are not in the prototype.

## Not included

- An earlier first row. `Top` still answers at the end.
- Index-mode buckets. Their rows have no time order, so no bucket is known to be finished early.
- `Top` without time buckets, standalone multi-group queries, and the separate TopN API.

## Tests

- Same rows as the current path for integer aggregates with agreeing replicas and group-key tags, for one group and
  several, ascending and descending, with nulls and ties, wherever the chunks are cut.
- Disagreeing replicas, close float totals and projected non-group tags: the winners are the top rows of the same input
  without `Top`.
- Peak memory stays flat from 50 to 1,600 buckets, with short and 1 KB keys and several shards. A large row that enters
  and leaves the top is charged and refunded.
- The tracker is back at zero after the end, a close, a cancel, an error and an exhausted budget.
- `Top` larger than the row count, `Top` 0 (returns every row today) and no rows at all.
