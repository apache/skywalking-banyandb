# Stream StreamQuery verification

This report accompanies the indexed streaming fixes for [#1578](https://github.com/apache/skywalking-banyandb/pull/1578).
It separates evidence of progressive execution from latency and memory measurements.

## Pipeline checks

The native index now walks ordered dictionary terms and posting containers incrementally.
It keeps bounded dictionary pages, posting cursors, source heads and a small predicate-membership cache.
Numeric ordering visits full-precision numeric terms; it does not scan coarse numeric trie terms before returning a descending result.

The public gRPC regression test blocks a later posting read **inside the first native segment**.
It requires a useful client chunk before releasing that read, in ascending and descending order.
The stream-layer test also uses index keys whose ordering differs from timestamps and element IDs.
Together these tests check early output, exact full results, early LIMIT termination and cancellation.
Blocking only a later segment would not detect a scan that materializes every match in the current segment.

A separate regression drains 100,000 indexed rows in both directions with a fresh 2 MiB budget per pull.
It covers the final missing-value sweep as well as ordinary pages. The previous implementation
exhausted the last pull's budget after returning 99,968 rows: it projected present values while looking for missing ones.
The sweep now checks presence before decoding or reserving a projected value.

## Benchmark setup

Each resource-limited Docker container has 4 CPUs and 6 GiB RAM, with no additional swap.
It runs two data-node processes, a liaison process and a client process; each server has a 1.5 GiB allowance.
The host has 32 logical CPUs and 32 GiB RAM. Other development work ran on it, and the comparison overlapped
the large test's initial ingestion, so these are not isolated-host measurements.

The comparison uses 10,000 and 100,000 elements, three fresh-process repetitions and five seconds per case and mode.
Unary and streaming execution order alternates between repetitions. Cases cover a 100-element time window,
a full scan, a full scan with 20 ms deduplication, and a selective indexed scan in each direction.
The indexed cases filter `service_id = svc-0` and order by `duration`.
Every successful call checks count, values and order against an independently generated fixture oracle.
These measurements cover the native public API; they do not establish BydbQL performance.

The large gate loads 10 million unique elements, one millisecond apart, on fresh servers for each repetition.
It uses timestamp ordering and an explicit 20 ms deduplication window. Streaming is the first data query;
unary runs afterwards. The gate requires three correct streamed scans, at most 64 MiB retained query heap
per server, at most 384 MiB RSS growth per server, and a clean unary capacity refusal.
A timeout, crash or OOM kill does not count as a capacity refusal.

See the [manifest](benchmarks/stream-2026-12-26/manifest.json) for exact revisions, binary hashes and configuration.
The final comparison and large rerun use the same frozen binary. The initial failed large run has its own revision recorded separately.

## Comparison results

All 4,823 calls succeeded with zero mismatches across 66 case/mode/repetition samples.
At 100,000 elements, median timings in milliseconds were:

| Case | Unary first result | Streaming first result | Unary completion | Streaming completion |
| --- | ---: | ---: | ---: | ---: |
| 100-element window | 24.97 | 24.91 | 25.22 | 25.16 |
| Full scan | 1265.94 | 98.93 | 1445.86 | 972.81 |
| Full scan, 20 ms deduplication | 1206.15 | 101.54 | 1382.05 | 875.49 |
| Indexed filter, ascending | 1238.19 | 447.37 | 1286.09 | 1116.85 |
| Indexed filter, descending | 1211.54 | 378.47 | 1254.96 | 1068.48 |

Thirteen of the twenty paired completion/throughput gates pass; seven are inconclusive.
No gate establishes a regression, but this short three-repetition run does **not** establish that every performance gate passes.
The inconclusive gates cover both 100-element windows, indexed descending at 10,000 elements,
and indexed ascending completion at 10,000 elements. Their confidence intervals cross the thresholds.

The generated [comparison report](benchmarks/stream-2026-12-26/comparison.md) includes confidence intervals,
per-role CPU, allocation and RSS measurements. Its later-case RSS values include the process history of earlier queries;
use the separate first-query large-scan gate for the bounded-memory claim.
[Raw comparison samples](benchmarks/stream-2026-12-26/comparison.json.gz) are gzip-compressed JSON.

```sh
DQB_ENGINE=stream DQB_STREAM_COMPARE=1 DQB_CARDINALITIES=10000,100000 \
  DQB_STREAM_REPEATS=3 DQB_STREAM_CASE_SECONDS=5 \
  test/integration/distributed/querybench/run-docker.sh --cpus 4 --memory 6g
```

## Initial 10M failure

The initial large run at `d6bfa81dc` failed its first streamed scan after 15.2 seconds.
It delivered the first data after 301 ms, then a data node hit the 48 MiB per-query reservation limit
while requesting another 2.6 MiB. Unary was also refused. There was no OOM kill or server crash.
The remaining repetitions were stopped for diagnosis; this run does not pass the memory gate.

The initial report measured 145.6 MiB and 116.7 MiB of query-attributed heap on the data nodes,
and 18.0 MiB on the liaison. Its zero row count is a diagnostic limitation: the old harness discarded
partial counts on an error. The harness now preserves partial progress and saves idle/peak heap profiles.

Artifacts: [initial large report](benchmarks/stream-2026-12-26/large-before-fix.md)
and [raw sample](benchmarks/stream-2026-12-26/large-before-fix.json.gz).

## Timestamp merge regression

The large scan exposed a second retention point: timestamp merge heads kept full decoded
payload blocks for overlapping storage parts. The replacement keeps timestamp/element-ID
columns for ordering, selects one bounded output window, and loads projected payload from
one contributing block at a time, with an LRU cache capped at eight entries and
8 MiB of admitted decoded-block sizes. Cached blocks keep their reservations and are
evicted under allocation pressure. This bound does not include all slice and metadata
overhead; the distributed heap/RSS gate measures the complete process impact.
It preserves the raw storage path, including records
that have no secondary-index entry.

A deterministic regression uses sixteen overlapping parts with 5,000 rows per block and
300-byte payloads. The old implementation exhausted a 4 MiB additional allowance after 5,805 rows;
the replacement drains the fixture under the same allowance. Separate tests cover ascending
and descending order, partial time ranges, repeated identical IDs and timestamps, LIMIT,
cancellation, and output ownership after the source is released. These are source-level
checks; the distributed 10M memory gate must still be measured independently.

The first distributed replay of the window implementation exposed a decoder lifecycle bug:
`blockCursor.reset` cleared row lists but left the byte decoder populated, so reuse appended
new payload to old payload. At one million input rows, that version failed after returning
147,456 rows; a saved heap profile attributed approximately 555 MiB on one data node to
decoder backing. Reset now discards that backing at cursor boundaries. A regression
repeatedly loads real blocks through 64-row windows and verifies both a one-block decoder
bound and zero decoder backing after release. This failed diagnostic is not evidence of
a passing memory gate.

With the decoder reset applied to both source versions, the adverse 80,000-row overlap
fixture takes approximately 108 ms with whole-payload heads and 224 ms with windowed payloads,
while admitted peak memory falls from 5.71 MB to 2.87 MB under an 8 MiB allowance. This
source-level tradeoff is separate from public RPC performance. A bounded eight-entry
cache reduces the same test to approximately 95 ms, while keeping the tight 4 MiB
regression correct through eviction.

## Large rerun status

The bounded-cache one-million-row diagnostic returned every expected row in 13.6 seconds.
Query-attributed heap peaked at 55.0/50.7 MiB on the data nodes and 19.9 MiB on the liaison;
server RSS growth stayed below 101 MiB. This smaller diagnostic does not satisfy the
formal ten-million-row gate. The first ten-million-row repetition then returned every expected row in 558.2 seconds,
but its data-node query heap peaked at 67.9/68.2 MiB and failed the 64 MiB gate.
RSS growth stayed below 145 MiB, and unary was refused cleanly. The remaining repetitions
were stopped for diagnosis. The cache limit counted stored block sizes rather than all
decoded backing; the saved profile attributes 47.3 MiB to payload block loading on one
data node, including 14.8 MiB of copied tag-value slices.

Artifacts: [windowed large run](benchmarks/stream-2026-12-26/large-window-before-cap.md)
and [raw sample](benchmarks/stream-2026-12-26/large-window-before-cap.json.gz).
The large memory gate is not yet passing.

## Scope and limits

- The 10M memory gate uses bounded timestamp-window deduplication. Exact query-wide deduplication retains
  unique element IDs and is not constant-memory.
- Large equal-key runs still need an admitted tie-order buffer. Neither the fixed-window gate nor the
  distinct-key index scaling test proves constant memory for arbitrarily many equal keys.
- Indexed keyword and numeric sort values use the progressive term path. Analyzed strings and raw sort-only
  values absent from the dictionary retain a compatibility scan; they are not covered by the all-stage progress claim.
- Prefix, wildcard and range membership checks are bounded in retained memory but may revisit dictionary terms
  for each candidate. Bounded memory does not establish constant work per candidate.
- Benchmarks complement the deterministic stall and cancellation tests; a fast first chunk alone does not
  prove that secondary-index selection is incremental.
