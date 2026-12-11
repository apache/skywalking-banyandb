# Exact deduplication for streaming queries

Status: research and implementation options. The explicit timestamp-window option
is now specified in [the public API design](public-query-protobuf.md#stream-timestamp-window-deduplication);
no runtime implementation is included. Primary sources checked on 2026-12-10. This note focuses on
preserving the existing stream rule: the first occurrence of an element ID in
query merge order wins. Network arrival order must not replace query order.

## Decision to investigate

Can we avoid a query-wide, growing in-memory ID set without losing records,
returning duplicates, or delaying every result until the scan finishes?

Yes, by putting exact membership state on temporary disk with bounded working
memory, or by proving an ordering invariant that lets us forget IDs safely.
Simply evicting old IDs is incorrect: input `A, B, C, A` would emit A twice after
forgetting it. These are algorithmic conclusions, not guarantees supplied by a
particular storage library.

## Alternatives

| Approach | Exact first-occurrence semantics | Progressive output | Memory limitation |
|---|---|---|---|
| In-memory exact set with budget | Yes; error on exhaustion | Yes | Stops growing by failing the query |
| Exact temporary disk index with bounded caches | Yes, with serialized membership/insert decisions | Yes; lookup latency can increase | Must budget every cache, write buffer and metadata structure |
| Bloom filter alone | No: false positives discard legitimate records | Yes, but incorrect for this contract | Compact does not mean exact |
| Bloom filter plus exact disk index | Yes; positive filter answers require exact lookup | Yes | Filter and index working memory both need limits |
| External sort or partitioned hash dedup | Yes, if winner and original order are retained | Generally blocking for arbitrary query order | Trades memory for disk and extra passes |
| Compressed integer set | Yes for the complete integer identity | Yes | Still grows; compression depends on ID distribution |
| Forget IDs after a completed key range | Only with a proved duplicate/order invariant | Yes | Bounded by the active range, which can itself be large |

## Temporary exact index: strongest general option

SQLite documents temporary indices that check whether a result already exists
and discard it if present. Its temporary indices are deleted at statement end.
This establishes a mature database precedent for external exact duplicate state;
it is not a recommendation to add SQLite to BanyanDB. [SQLite temporary indices](https://www.sqlite.org/tempfiles.html#transient_indices)

Proposed algorithm for BanyanDB:

1. Consume records in the existing ordered merge, retaining its tie behavior.
2. Perform `contains-or-insert(full identity)` against the query's exact set.
3. Skip existing identities. Apply offset/limit to new identities and emit eligible
   records in their original merge order.
4. Begin with an in-memory set; when its reserved budget is reached, migrate it
   into a temporary disk index. Stop emission during the transition or explicitly
   query both tiers until migration completes. A plain cache miss never means
   “not seen.”
5. Release the set and temporary files on success, cancellation or error.

A single merge owner avoids races between membership checks and inserts. If work
is parallelized, an atomic decision plus ordered output sequencing is required.
Read-after-write visibility is essential; crash durability is not necessary for
a query that fails when its process dies. The set stores identities, not whole
log bodies. Preserve string identity on fallback paths; hashing arbitrary strings
to 64 bits without collision checks changes exact semantics.

A disk-backed library does not automatically impose a hard RAM cap. RocksDB
identifies block cache, indexes/filters, memtables and iterator-pinned blocks as
separate consumers. Its documentation warns that index/filter memory can be
outside the configured block cache. A prototype must measure and account for
all of these, background construction/compaction, and process-level concurrency.
[RocksDB memory accounting](https://github.com/facebook/rocksdb/wiki/Memory-usage-in-RocksDB)

Proposed operational requirements: per-query and global temporary-disk quotas;
bounded active writers and caches; no success trailer after disk-full or lookup
failure; cleanup after cancellation and abandoned-query cleanup after restart.
Include filesystem cache in process/host measurements rather than claiming heap
alone represents total memory. Disk spill bounds RAM, not total storage or I/O.

## Bloom filters are an accelerator, not a decision-maker

RocksDB uses filters to avoid unnecessary exact reads. Its documented example
uses about 9.9 bits/key for roughly 1% false positives. A positive answer means
“possibly present”; only an exact lookup can justify dropping the record.
[RocksDB Bloom filters](https://github.com/facebook/rocksdb/wiki/RocksDB-Bloom-Filter)

For illustration, ten million identities at ten bits/key need about 12.5 MB of
filter bits, excluding overhead and the exact index. That filter alone could
incorrectly reject new IDs. This is arithmetic, not a BanyanDB benchmark.

Proposed rules: a negative answer may bypass a read only if the filter covers
all previously inserted identities without false negatives. A fixed-size filter
can saturate and become ineffective; resizing or adding filters consumes memory.
Prefer storage-engine filters/cache budgeting over an unbounded additional
query-wide filter. Benchmark mostly-new and duplicate-heavy inputs separately:
existing IDs still require exact positive verification.

## External sort and hash partitioning

PostgreSQL allows sorts and hash operations to spill after their operation memory
allowance; it explicitly notes that concurrent operations multiply memory use.
[PostgreSQL resource limits](https://www.postgresql.org/docs/17/runtime-config-resource.html)
DuckDB's external aggregation partitions state and lets its buffer manager offload
pages; the described algorithm consumes input before its partition-combination
phase. [DuckDB external aggregation](https://duckdb.org/2024/03/29/external-aggregation)

Applied to this query contract, attach a merge ordinal to each row, partition or
sort by full identity, retain the smallest ordinal per identity, and restore
ordinal order for output. This is an inferred adaptation, not either engine's
promised streaming DISTINCT contract. It can preserve first-wins results, but
usually adds a blocking pass and potentially another external sort. Keeping
payloads or reread references also costs storage. It is a possible bulk-export
fallback, not the preferred low-first-result-latency path.

## Compressed integer sets: measure before choosing

Go Roaring64 supports exact membership and checked insertion. Its implementation
partitions by the high 32 bits and stores a Roaring bitmap for lower bits.
[Roaring64 operations](https://github.com/RoaringBitmap/roaring/blob/master/roaring64/roaring64.go),
[Roaring64 container representation](https://github.com/RoaringBitmap/roaring/blob/master/roaring64/roaringarray64.go)

Inference: dense or clustered identities can compress well; uniformly scattered
64-bit identities can create many tiny containers and substantial metadata.
Do not assume “compressed bitmap” is smaller than a Go map for this workload.
Benchmark actual element IDs, dense counters and random 64-bit keys separately.
A bitmap does not make cardinality growth disappear. String-to-integer interning
also needs an exact dictionary and shifts, rather than removes, memory cost.

## Ordering can eliminate most state only with a proof

If every copy of an element ID has the same sort key, and every input is sorted
by that key, an ID set can be cleared once all inputs have passed that key.
For `A@10, B@10, A@10, C@11`, keep IDs for key 10, then release them before key 11.
If `A@20` can occur later, clearing after key 10 changes existing behavior.
This is a proof obligation for ingestion, updates, lifecycle copies and custom
sort fields, not something to infer from common datasets. Chunk boundaries and
wall-clock timeouts provide no such proof. Even a correct key-local algorithm
needs a budget/spill policy for an exceptionally large equal-key run.

## Proposed experiment matrix

First compare the existing exact set with an exact spill prototype while holding
query ordering and identity semantics constant. Include native integer IDs,
protobuf/mixed string IDs, duplicates separated by many chunks, equal sort keys,
large offsets, small limits, full scans and debug-tracing behavior. Use tiny RAM
budgets to force migration. Verify exact result equality, offset/limit behavior,
first-wins selection and cleanup under cancellation/disk failure.

Report peak heap, process RSS, concurrent-query memory, temporary bytes,
read/write bytes, first-row latency, total time and CPU. Vary distinct cardinality,
duplicate ratio, ID distribution and projected row width independently. No memory
or latency improvement is claimed until these measurements exist.

## BanyanDB evidence and implementation priorities

Code baseline: `4fe230f0a596ae272d8dc7bc47637e518e7de2f3`. Findings below describe
that checkout, not an assertion that future main has the same implementation.

### What must be preserved

- The liaison drains node streams before merging. It uses a uint64 seen-set when
  every response is a native frame and a string seen-set for protobuf/mixed
  responses. Deduplication happens before offset/limit. Without debug tracing,
  merge stops after `offset + limit` distinct IDs; tracing continues to count
  distinct IDs. Thus a small page does not intrinsically require remembering the
  whole dataset, although node replies have already been collected.
  [Distributed stream merge](https://github.com/apache/skywalking-banyandb/blob/4fe230f0a596ae272d8dc7bc47637e518e7de2f3/pkg/query/logical/stream/stream_plan_distributed.go#L170)
- The local vectorized `Distinct` also keeps IDs across batches and expects
  globally merged, already-filtered input. Changing its location relative to
  filtering or ordering can select the wrong first surviving row.
  [Distinct operator](https://github.com/apache/skywalking-banyandb/blob/4fe230f0a596ae272d8dc7bc47637e518e7de2f3/pkg/query/vectorized/stream/distinct.go#L26)
- `TestDistinctKeepsFirstAcrossBatches` explicitly repeats ID 1 at timestamps 1,
  3 and 6, and ID 2 at timestamps 2 and 4; the expected IDs are `[1, 2, 3]`.
  This disproves assuming that the current contract restricts duplicates to one
  timestamp. Per-run dedup would change tested behavior.
  [Independent hand-written fixture](https://github.com/apache/skywalking-banyandb/blob/4fe230f0a596ae272d8dc7bc47637e518e7de2f3/pkg/query/vectorized/stream/distinct_test.go#L45)
- Normal writes with a supplied ID hash `group|name|elementID` using xxHash64.
  Lifecycle replay can preserve a supplied raw storage ID; writes without a
  client ID use an ID generator. Do not characterize every workload as either
  dense or random. Test all applicable distributions. Existing storage hash
  identity is the compatibility boundary; a new dedup layer must not introduce
  additional lossy hashing, especially for arbitrary fallback string IDs.
  [Write identity](https://github.com/apache/skywalking-banyandb/blob/4fe230f0a596ae272d8dc7bc47637e518e7de2f3/banyand/stream/write_standalone.go#L186),
  [hash implementation](https://github.com/apache/skywalking-banyandb/blob/4fe230f0a596ae272d8dc7bc47637e518e7de2f3/pkg/convert/hash.go#L21)

The examined stream seen-set insertion sites do not explicitly charge each
insertion to the query budget, unlike measure index mode's `ChargeSeen` callback.
`Distinct.Close` sets a closed flag but does not clear the map; it remains
reachable while the operator remains reachable. These are accounting/ownership
review targets, not proof of an unbounded lifetime leak. Measure's 64-byte charge
must not be quoted as stream's actual map footprint.
[Stream insertion/close](https://github.com/apache/skywalking-banyandb/blob/4fe230f0a596ae272d8dc7bc47637e518e7de2f3/pkg/query/vectorized/stream/distinct.go#L57),
[measure charging](https://github.com/apache/skywalking-banyandb/blob/4fe230f0a596ae272d8dc7bc47637e518e7de2f3/pkg/query/vectorized/measure/plan/distributed_rows.go#L503)

### Recommended sequence

1. **Remove whole-node result retention on the new public streaming path.** Use
   bounded per-node heads/batches and an incremental ordered merge. Keep first-win
   identity semantics. This removes retained row payloads but does not solve the
   growing seen-set; measure those costs separately.
2. **Make exact dedup explicitly budgeted and owned.** Account for growth and
   resizing peaks, make close release references/reservations, and preserve early
   exit for ordinary bounded pages. Fail explicitly at the limit until a spill
   backend is available. Audit all duplicate maps, including data-node operators;
   fixing only the liaison does not bound the whole query.
3. **Prototype exact spill for large queries.** Retain a small in-memory fast path,
   spill complete identities to a temporary exact index at a configured threshold,
   and bound its cache/write/metadata/compaction memory. Membership must include
   both pending writes and disk state. Emit no new row before its insert succeeds;
   lookup or spill failure terminates the query. A serialized merge owner keeps
   first-win order simple. Do not pick a new dependency until comparative results
   and repository integration costs are available.
4. **Optimize after measuring.** Compare a compact integer hash set and Roaring64
   on real IDs. Add a bounded Bloom accelerator only if avoided reads justify its
   memory and CPU. Do not use probabilistic membership, LRU eviction, time expiry
   or per-timestamp clearing as the exact answer.

An append-only ID file alone is not an efficient membership index: checking every
new ID by rescanning the whole file makes lookup work grow with history. Choose
an indexed on-disk representation, and account for its index memory too. Offline
hash partitioning can be useful for bulk processing, but processing partitions
independently changes global output order unless results are reordered afterward.
Moving the seen-set to another node likewise moves its cost without eliminating
it, and requires the same global winner/order proof.

A useful memory model for experiments is:

```text
query working memory = input/merge batches + output chunk
                     + exact-set RAM/cache + temporary-write buffers
                     + index/filter metadata + other operator state
```

For perspective, storing one million raw uint64 IDs contiguously takes 8 MB of
key bytes; ten million take 80 MB. A practical exact lookup structure adds
occupancy/control data, allocation overhead and possibly resize copies. These are
payload calculations, not measured Go map footprints or lower bounds on every
possible representation. A fixed RAM cap trades this growth for disk space and
I/O; it cannot guarantee completion after disk or query quotas are exhausted.

### Required oracle and benchmark additions

Use hand-written expected first-win sequences for cross-node and cross-batch
`A@1, B@2, A@3`, both sort directions, offset boundaries, identical timestamps,
and duplicates occurring after the spill threshold. Include uint64 high bits,
string fallback identities and mixed wire responses. Force repeated spills,
cache eviction, lookup/insert errors, disk-full, cancellation during spill, and
client backpressure. Require identical output order and cardinality to the
current reference, and cleanup of every temporary resource on all exits.

Compare baseline collection, incremental merge with an in-memory exact set, and
incremental merge with spill. Add 100k/1M/10M distinct-ID microbenchmarks and paired
end-to-end full scans where feasible. Sweep duplicate ratios 0/50/99 percent,
near/far duplicate distances, narrow/wide rows, offset 0/large offset, small/full
limits, tracing on/off, and 1/4/16 concurrent queries. For fixed RAM budgets
(e.g. 16/64/256 MiB), report peak query-accounted memory, heap, RSS, cgroup/host
file-cache usage, spill bytes and I/O, first-result latency, throughput and cleanup
latency. A bound must include transient migration peaks and concurrency, not only
the final size of a cache. Report slow-disk cases and capacity failures explicitly.

No benchmark result is available from this research. A focused existing test was
attempted:

```sh
go test ./pkg/query/vectorized/stream \
  -run '^TestDistinct(KeepsFirstAcrossBatches|HighBitElementID|PreservesOrderWithinBatch)$' \
  -count=1
```

It failed during setup because generated Go protobuf packages under
`api/proto/banyandb/{model,stream,cluster,common,database,measure}/v1` are absent in
this checkout. Source inspection supplies the current behavior evidence; no
runtime pass is claimed. Generating the full project was not needed for this
research-only task.

### Consequence for the public streaming proposal

The existing design's claim that stream duplicates can always be removed inside
an equal-key run needs correction before implementation. Preserve the current
query-wide element-ID semantics unless a separately reviewed invariant proves a
narrower scope safe. Exempt this growing exact set from a flat-memory benchmark
until spill is implemented; then test the complete bounded-memory implementation,
including disk/cache costs. This research does not itself amend the protocol or
publish changes to the design PR or implementation issues.

## Follow-up: event-time-window deduplication and VictoriaLogs

Checked on 2026-12-10. The user's proposed optimization is valid under an explicit
bounded event-timestamp assumption. It must be distinguished from what the
VictoriaLogs sources currently establish.

### What VictoriaLogs actually documents

At VictoriaLogs master `2526fa8048119728ac5a879ff170a3f79ba6e903`, the repository
has no `pipe_deduplicate.go`. The matching [PR #1690](https://github.com/VictoriaMetrics/VictoriaLogs/pull/1690)
is open, with head `385d309a3ee5c39c359f52e94cf423f41a4a1306`. Its proposed operator
compares all fields by default, or selected fields with `by (...)`; its proposed
documentation says remembered distinct entries remain in memory during the query.
A `_time:5m` filter limits the selected query range; it is not a rolling eviction
window inside a longer query. The proposal also allows an arbitrary duplicate
winner, unlike BanyanDB's first-in-merge-order rule.

In [issue #18](https://github.com/VictoriaMetrics/VictoriaLogs/issues/18), the
maintainer describes the difficulty of exact log deduplication across independently
processed blocks and storage nodes. An earlier comment discusses time-interval
deduplication in **VictoriaMetrics**, while saying the VictoriaLogs approach is
still a topic for discussion. VictoriaMetrics documents keeping a sample per
series per discrete dedup interval; that is a metrics-specific rule, not evidence
of a shipped bounded-window log-ID query algorithm.
[VictoriaMetrics interval semantics](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#deduplication)

These findings do not establish that no other branch or implementation uses the
user's idea. They do establish that the cited public query-dedup proposal is not
proof of that optimization. Do not confuse finite query-range selection,
ingestion-time duplicate suppression, and event-time eviction during an ordered
historical query.

A related shipped mechanism exists in **live tailing**: VictoriaLogs polls
overlapping ranges, retains the last emitted timestamp per stream, and skips
rows at or below that timestamp on later polls. It prevents overlap replay;
it is not a windowed exact ID set and does not remove duplicates inside a single
poll. Newly arriving distinct rows behind that watermark can also be skipped.
The implementation buffers up to 10,000 rows per check and overlaps five seconds.
[Live-tail source at pinned master](https://github.com/VictoriaMetrics/VictoriaLogs/blob/2526fa8048119728ac5a879ff170a3f79ba6e903/app/vlselect/logsql/logsql.go#L695),
[official live-tail documentation](https://docs.victoriametrics.com/victorialogs/querying/#live-tailing).
Those live-ingestion assumptions should not be imported into a finite historical
query, where every selected row must be considered under its declared semantics.

### A precise version of the proposed BanyanDB optimization

Assume for every ID, the maximum event timestamp of any copy minus the minimum
event timestamp of any copy is at most W. All participating node inputs are
ordered by event timestamp, and the liaison merges them in that order.

For ascending order:

1. Maintain an exact map `ID -> expiry timestamp` and an expiry queue.
2. For each merged row at timestamp t, first expire IDs whose expiry is strictly
   less than t. Processing this row is safe only after the merge has established
   that no input can later produce a smaller timestamp.
3. If the ID is present, skip the duplicate. Otherwise insert it with expiry
   `t + W`, apply offset/limit to this distinct row, and emit if eligible.
4. Do not extend expiry on duplicate rows under this bounded-total-span
   assumption. All copies must fit inside W of the first encountered copy.

The strict comparison keeps the boundary inclusive: a duplicate exactly W after
the first copy is still suppressed. For descending order, retain an identity
until the globally ordered merge has moved strictly below its first encountered
timestamp minus W. Timestamp arithmetic needs overflow handling.

Example with W = 60 seconds:

```text
10:00:00  A   emit A; remember until 10:01:00 inclusive
10:00:20  B   emit B; remember until 10:01:20 inclusive
10:00:40  A   skip
10:01:01  C   forget A; emit C
```

A at 10:05:00 violates the assumed bound. A window-only algorithm now emits it
again, whereas the current global set suppresses it. Once A is forgotten, the
algorithm cannot reliably detect this violation itself and switch back to exact
whole-query behavior. A producer/storage invariant or explicitly different query
semantics is therefore required; an optimistic assumption with silent eviction is
not a compatibility-preserving optimization.

Event time is the timestamp stored on the row, not arrival time at the liaison.
A retry arriving an hour later with the original timestamp does not require a
one-hour event-time window in a correctly ordered historical scan. Conversely, a
retry assigned a new timestamp can violate W. Heartbeats or wall-clock timers
must not advance the merge frontier while a slow input might still contain older
rows. Boundary ties, empty nodes, and input exhaustion need explicit handling.

This retains IDs, not the whole window's row payloads. For stream first-wins
semantics a new row can be emitted when it is next in global query order; it need
not wait W before emission. The ID remains to suppress later copies. This does
not automatically apply to trace assembly, where a later copy can add new spans.

### Memory bound and applicability

The seen-map size is the number of distinct identities whose first occurrence is
within W of the current timestamp frontier. With an illustrative steady rate of
100,000 new IDs per event-time second and W = 60 seconds, this can still mean six
million live IDs. A burst at one timestamp can exceed any rate-based estimate.
Windowing bounds history duration, not bytes: keep a memory quota and an explicit
spill/failure policy. An expiry queue must hold bounded metadata per live ID, not
one retained allocation per duplicate forever.

If copies are guaranteed to preserve the same timestamp, W = 0 reduces the map to
one timestamp group, released only when all inputs have passed it. That is the
best fast path to investigate, but current BanyanDB fixtures deliberately include
same-ID rows at different timestamps. Timestamp assignment and lifecycle replay
alone do not establish an enforced immutability rule for every write path.

This optimization is directly applicable only to timestamp-ordered rows. Sorting
by severity, duration or another indexed field does not make timestamp windows
contiguous; it needs another plan or exact global membership. For unrestricted
current semantics, retain the global exact-set fallback, with spill if needed.

Recommended design decision: investigate whether ingestion can enforce an
immutable timestamp per element ID without changing existing supported behavior.
If not, offer bounded-window dedup only as an explicit opt-in semantic contract,
with timestamp-order validation and a reported effective window. Do not silently
replace unary or default StreamQuery deduplication. The updated public design includes this explicit option in the public streaming
API scope, with a caller-selected window and no default semantic change.

Required tests: W-boundary equality and just-outside cases, duplicates across
batches/nodes, a stalled node, descending order, a huge single-timestamp burst,
large offsets, cancellation, and identical IDs outside W. Compare exact output to
the global-set oracle for fixtures satisfying the invariant; pin the deliberate
result difference for an opt-in window contract. Use the same timestamp density
but progressively longer query ranges to demonstrate bounded retained history,
and separately increase density to expose the remaining memory growth.
