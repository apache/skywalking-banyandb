# Top over time buckets in bounded memory

Part of [#14298](https://github.com/apache/skywalking/issues/14298).

## Problem

A distributed time-bucketed aggregation is reduced bucket by bucket, for one group or several (#1534). Adding a `Top`
turns that off: the liaison keeps every bucket of the time range until all scans end, then picks N rows.

`Top` does need every bucket before it can answer. It does not need to keep them.

## Proposal

Reduce the buckets as they stream, and feed each finished bucket to the existing `BatchTop`, which keeps the best N rows.
The result is returned when the scans end, as today.

The liaison then holds the open buckets and N rows, however long the time range is. Nothing changes on the wire or on the
data nodes: they already get the query without its `Top`.

A quick prototype in a unit test, with two groups, one node each, 32 services, one chunk per bucket and Top 10 (peak of the
query memory tracker):

| buckets | today | proposed |
|---|---|---|
| 50 | 0.87 MB | 0.08 MB |
| 400 | 6.6 MB | 0.08 MB |
| 1,600 | 26.3 MB | 0.08 MB |

The tracker does not count the N rows `BatchTop` holds, today or in the prototype. The change should charge them.

## Same rows as today?

**Ties.** When rows tie, the first one wins. Today that is the earlier bucket, then the first scan that
has the key, then its position there. With streaming, the order inside a bucket depends on where the chunks are cut, so a
tie can pick another row. Proposed: put the rows of a finished bucket back in that order before `Top` sees them.

**Values.** Streaming also changes the order partials are added up. A float sum can differ slightly, and if two replicas
of a shard disagree, the other copy can be the one that counts. A projected tag that is not a group key can also come from
another partial. Bucketed queries without `Top` already work this way (one group since #1455, several since #1534), so `Top`
would rank the values they compute.

## Not included

- An earlier first row. `Top` still answers at the end.
- Index-mode buckets. Their rows have no time order, so no bucket is known to be finished early.
- `Top` without time buckets, standalone multi-group queries, and the separate TopN API.

## Tests

- Same rows as the current path for integer aggregates when replicas agree and only group-key tags are projected, for one
  group and several, ascending and descending, with nulls and ties.
- Ties stay the same wherever the chunks are cut.
- Peak memory stays flat from 50 to 1,600 buckets.
- `Top` larger than the row count, `Top` 0 (returns every row today), no rows at all, and cancelling halfway.

## Question

Is keeping today's tie order worth the extra step, or may ties change?
