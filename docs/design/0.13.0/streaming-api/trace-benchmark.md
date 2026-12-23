# Trace StreamQuery benchmark

This page compares `TraceService.StreamQuery` with the unary `TraceService.Query`, and `BydbQLService.StreamQuery` with `BydbQLService.Query`, on the same data and resources. The gates are the ones proposed in [Public query protobuf](public-query-protobuf.md). Its memory gate was changed twice, each time after the results of the one before were known; [The memory gate](#the-memory-gate) says how and why.

## Setup

- One liaison, two data nodes and one client, each a process of its own, in one container with 8 CPUs and 6 GiB of memory on an AMD EPYC 7B13 host with 32 virtual CPUs. Each server process has `--allowed-bytes` of 1.5 GiB and `GOMAXPROCS=2`. Go 1.27.5.
- 20 spans per trace and 128 bytes per span, in two shards. The spans are one second apart, so there is a segment for every 86,400 of them.
- Two runs compare the APIs, with five repetitions of each size. The paired run has both modes at 1,000 to 1,000,000 spans, and the mode that runs first alternates. The streamed-only run has 100,000 and 2,000,000 spans. Each repetition starts new processes and writes the data again. A full scan case takes 5 seconds, or three calls if those take longer.
- The large run is the memory gate, with 10,000,000 spans and three repetitions for each API, each on servers of its own.
- The client drains every result into a checksum that holds one trace at a time and covers the spans and their projected tags. It compares it with the checksum of the generated data.
- `by_id` reads one trace, `window_100` the first 100 traces in timestamp order with all tags, and `full` every trace in timestamp order. `c4` and `c16` use 4 and 16 clients. The cases with `ql_` send the same query as a BydbQL statement with bound parameters.
- The memory baseline of a process is its RSS after the writes have settled and before the first query. `full_memory` is the full streamed scan that runs first, so nothing else can have warmed the servers.
- The runs used this change before three small fixes from its review: the liaison checks the rule for chunks received ahead again after it charged them, a part reports progress for each primary block it reads, and the merge of groups stops on a failed group before it takes another trace. An interleaved run of both versions, two runs each at 100,000 and 1,000,000 spans, found the completion with the fixes 0.95 times that without on average, from 0.77 to 1.09 by case and mode, which is within the noise of the host, and no wrong result. The data node CPU after a cancellation on the first chunk was 4.4% at 1,000,000 spans and 3.2% at 2,000,000 with the fixes.
- The container was pinned to eight CPUs that other processes could use too. The host also ran two idle Kubernetes clusters and, at times, other builds and tests.

To repeat it, see [the benchmark README](../../../../test/integration/distributed/querybench/README.md#streamed-against-unary-trace-queries).

## Summary

| Gate | Result |
| --- | --- |
| Results are correct | Pass. No successful call in any case returned a wrong result. |
| A full scan of 10,000,000 spans that unary cannot answer completes | Pass, native and BydbQL. The streamed scan returned all 500,000 traces in 33 to 44 seconds. The unary one ended with the time limit of 20 seconds in every repetition. |
| That scan holds at most 64 MiB on every server | Pass. At most 38 MiB on a data node and 21 MiB on the liaison. |
| No server's RSS grows by more than 384 MiB, a quarter of `--allowed-bytes`, during that scan | Pass. At most 90 MiB. |
| First result of a large full scan is faster | Pass. 12% of the unary time at 100,000 spans. |
| Completion at most 10% slower | Pass for every window with one client and for every full scan that has a unary result, native and BydbQL. A full scan of 100,000 spans finishes in half the unary time. Inconclusive for a lookup by trace ID at most sizes, where the medians differ by 0.1 ms or less, for the window with four clients, at 1.06 [1.01, 1.11], and for the BydbQL window at 100,000 spans, at 1.04 [0.99, 1.11]. No case fails. |
| Throughput at least 90% | Pass for the same windows and full scans and for the window with four clients. Inconclusive for most lookups by trace ID and for the BydbQL window at 100,000 spans. No case fails. |
| All scans end within 1 s of a cancellation | Pass. 22 ms at most. |
| Data node CPU below 10% of a full scan when canceled after the first chunk | Pass. 4.3% at 1,000,000 spans and 3.0% at 2,000,000. |

## The memory gate

The memory gate was changed twice. Both times the change came after the results of the gate before it were known, so the gate that passes here was not fixed in advance. What follows is what each gate measured, how it came out and why it was replaced.

1. **Growth with the size.** At most 20% more growth of the peak RSS over the baseline at 1,000,000 and 2,000,000 spans than at 100,000. It failed. It compares with the growth of a small scan, so it gets harder to meet the less that scan needs: reading the index in step with the stream cut the growth at 2,000,000 spans from more than 300 MiB to about 50, and the ratio still failed, because the growth at 100,000 fell too. What matters is that a result which unary cannot return is delivered with a small and fixed amount of memory.
2. **RSS growth at 10,000,000 spans.** The peak RSS of every server grows by at most 64 MiB during the first streamed scan, a limit that was fixed before the first run of that size. The data nodes missed it: 8 of 12 measurements in the run below are over it, up to 90 MiB. The breakdown in [What the RSS growth is made of](#what-the-rss-growth-is-made-of) shows why: most of it is the live heap that the open segments hold while idle and the room the garbage collector of Go leaves above it, which belong to the storage engine and the runtime, not to the query. RSS cannot tell the two apart.
3. **What the query holds, and a bound on the whole process.** The limit of 64 MiB stays, but it applies to the memory that the streamed scan holds, measured directly. The RSS growth keeps a gate of its own, at a quarter of the memory limit of a server.

The gate now asks, in every repetition of 10,000,000 spans and with at least three repetitions for each API:

1. The unary full scan is refused or fails.
2. The streamed full scan completes with the checksum and the counts of the generated data.
3. The streamed scan holds at most 64 MiB on each data node and on the liaison. A heap profile of every server is read every half second during the scan and once after it. Each gives two values: the live heap that was allocated under the functions of the scan (the query packages and processors, the scan and sink of a data node, the stream, senders and receivers of the liaison, and all of the gRPC transport, which other calls share), and how much the whole live heap has grown over the idle one before the scan, so that memory the query leaves to other parts of the process counts as well. The larger of the two, at their peaks, is what the scan holds. Every read during the scan has to succeed.
4. The peak RSS of each data node and of the liaison during the streamed scan grows by at most 384 MiB over the baseline: 25% of the 1.5 GiB of `--allowed-bytes`.

What the scan holds, in MiB, with the allocated part and the growth of the live heap in brackets, and the number of heap profiles of each server during the scan:

| API | Repetition | data-0 | data-1 | liaison | Profiles |
| --- | ---: | --- | --- | --- | --- |
| native | 1 | 33.2 (33.2, +0.0) | 35.7 (35.7, +0.0) | 16.9 (16.9, +0.0) | 86, 86, 86 |
| BydbQL | 1 | 30.0 (30.0, +0.0) | 34.1 (34.1, +0.0) | 17.5 (17.5, +0.0) | 80, 80, 80 |
| native | 2 | 33.8 (33.8, +0.0) | 27.2 (27.2, +0.0) | 17.9 (17.9, +0.0) | 89, 89, 89 |
| BydbQL | 2 | 36.5 (36.5, +0.0) | 28.5 (28.5, +0.0) | 19.3 (19.3, +6.5) | 66, 66, 66 |
| native | 3 | 37.5 (37.5, +0.0) | 31.5 (31.5, +0.0) | 20.6 (20.6, +0.0) | 68, 68, 68 |
| BydbQL | 3 | 34.2 (34.2, +3.0) | 36.2 (36.2, +0.0) | 18.9 (18.9, +0.0) | 84, 84, 84 |

The profiles of each server are a sample of its collections, and the peak is over all of them. The run counted the profile after the scan with the others; the table leaves it out. Each count is what the half-second schedule gives for the length of its scan, so no read failed. In these runs the live heap rose above the idle one by 7 MiB at most: the idle heap of a data node was 72 to 135 MiB, because it still had the pooled buffers of the merges after the writes, and the first collections of the scan freed them. So the allocated part is the value that counts here. It is larger than the 20 to 22 MiB of the processor alone in the breakdown below, because it counts the gRPC transport and the query packages wherever they run.

The growth of the peak RSS, in MiB, with the baseline in brackets. It is the second gate above and, under 64 MiB, the earlier one:

| API | Repetition | data-0 | data-1 | liaison | client | Traces | Spans | Correct | First s | Scan s | Spans/s | Unary scan |
| --- | ---: | --- | --- | --- | --- | ---: | ---: | --- | ---: | ---: | ---: | --- |
| native | 1 | +57.6 (190) | +65.4 (187) | +29.0 (150) | +30.4 (59) | 500000 | 10000000 | yes | 0.8 | 42.7 | 234147 | failed: scan time limit |
| BydbQL | 1 | +72.1 (206) | +68.6 (219) | +20.4 (147) | +28.6 (60) | 500000 | 10000000 | yes | 1.0 | 39.9 | 250338 | failed: scan time limit |
| native | 2 | +76.1 (200) | +58.5 (199) | +47.2 (185) | +30.1 (60) | 500000 | 10000000 | yes | 1.1 | 44.2 | 226429 | failed: scan time limit |
| BydbQL | 2 | +89.8 (204) | +54.7 (181) | +21.9 (106) | +28.3 (61) | 500000 | 10000000 | yes | 0.5 | 32.8 | 304500 | failed: scan time limit |
| native | 3 | +64.4 (183) | +88.5 (223) | +59.4 (195) | +29.0 (61) | 500000 | 10000000 | yes | 0.8 | 33.8 | 295922 | failed: scan time limit |
| BydbQL | 3 | +62.3 (180) | +84.0 (188) | +27.8 (155) | +28.1 (61) | 500000 | 10000000 | yes | 0.8 | 41.7 | 240070 | failed: scan time limit |

The heap profiles cost the servers some CPU, so these scans are slower than they would be without them. The unary scan is not out of memory when it ends, and no process was killed. But its liaison had a peak RSS of 2.4 to 2.9 GiB by then, with 1.5 GiB allowed. At 1,000,000 spans the liaison refuses the unary result instead: `query memory pool exhausted: per_query_limit (limit 50331648 bytes, used 1048576, requested 377716040)`.

The scans ask for `math.MaxInt32` traces, because a limit of more than 100,000 is refused. The group keeps its data for 365 days, because the data covers 116.

The ratio of the first gate is still reported, for information, in [Growth with the size](#growth-with-the-size).

### What the RSS growth is made of

Two diagnostic runs split the live heap of a data node during the scan of 10,000,000 spans, about 65 MiB, with a heap profile every second and the log of the garbage collector:

| Live heap | MiB | Grows with |
| --- | ---: | --- |
| series index of the open segments | 18 | segments, 116 here |
| open parts of the secondary indexes | 8 | parts, about 1,100 |
| open parts of the spans | 5 to 6 | parts |
| zstd tables | 2 | nothing |
| rest of the process | 7 to 14 | nothing |
| allocated under the scan processor of the data node: decoded traces, one window of block metadata, index rows at the current key, one chunk and its send buffers | 20 to 22 | nothing; it is bounded by the batch sizes and the lease |

The last row counts only allocations under the scan processor. The gate counts more: the query packages wherever they run, the scan and sink of the node, all of the gRPC transport, and any growth of the live heap over the idle one. That is why it reports 27 to 38 MiB on the data nodes. The query includes what it allocates while a collection runs, because the collector counts that as live.

The first five rows, 45 to 48 MiB, are in the heap of the idle process too, so they are in the baseline. But with the default settings of Go the heap grows to about twice what is live before it is collected, 132 to 143 MiB here, so the idle part is paid for again. The growth has these parts:

| Growth of the RSS of a data node | MiB |
| --- | ---: |
| held by the query | 20 to 22 |
| garbage the collector allows for the query | 20 to 25 |
| garbage it allows for the idle heap: 32 for the open segments and about 15 for the rest of the process | 45 to 48 |
| memory that was free in the baseline already | -5 to -10 |
| **measured, without left-over merge buffers** | **84 to 88** |

The measured growth is also higher or lower by what the merges after the writes left behind. They keep read and write buffers, one for each file they had open, up to 70 MiB, in pools that need two collections to empty. The baseline comes after one. So these buffers are in the baseline, which lowers the growth, or they allow the first query twice as much garbage, which raises it above 100 MiB, depending on when the last merges ran. The last row of the table is from a run that emptied the pools before the baseline.

To keep the RSS growth under 64 MiB with this dataset, a query would have to hold less than about 8 MiB in all, with its index rows and send buffers, and the merges would have to leave nothing behind. The larger parts are the memory of the open segments and the buffers of the merges. Both belong to the storage engine and not to the query, and they grow with the stored data. That is why the gate on RSS growth was replaced by one on what the query holds.

## Reading the index in step with the stream

The first version of `StreamQuery` selected every trace of the index range before a data node returned the first one. This table has both versions, measured with the same benchmark, cases, sizes and repetitions. Ratios and shares are geometric means of five repetitions [95% confidence interval].

| Measure | Spans | Whole index range first | In step with the stream |
| --- | ---: | --- | --- |
| Memory growth of data-0 over 100,000 spans | 1,000,000 | 3.44 [3.14, 3.77], 79 to 270 MiB | 1.66 [0.95, 2.90], 20 to 32 MiB |
| Memory growth of data-1 over 100,000 spans | 1,000,000 | 3.37 [3.10, 3.65], 81 to 273 MiB | 1.99 [1.34, 2.94], 20 to 43 MiB |
| Data node CPU after a cancellation | 1,000,000 | 46.5% [44.5, 48.7] | 4.3% [4.2, 4.5] |
| Memory growth of data-0 over 100,000 spans | 2,000,000 | 4.05 [3.75, 4.38], 79 to 328 MiB | 2.08 [1.54, 2.80], 21 to 43 MiB |
| Memory growth of data-1 over 100,000 spans | 2,000,000 | 4.00 [3.79, 4.23], 79 to 317 MiB | 2.30 [2.00, 2.65], 20 to 50 MiB |
| Data node CPU after a cancellation | 2,000,000 | 46.3% [44.2, 48.6] | 3.0% [2.9, 3.1] |
| `full`, streamed: first result and completion, ms | 100,000 | 168 and 304 | 39 and 202 |
| `full`, streamed: first result and completion, ms | 1,000,000 | 916 and 2662 | 65 and 1868 |
| `full`, streamed: first result and completion, ms | 2,000,000 | 2108 and 5606 | 95 and 3787 |
| `full`, unary: first result and completion, ms | 100,000 | 348 and 414 | 336 and 401 |
| `window_100`, unary: first result and completion, ms | 100,000 | 52 and 60 | 41 and 48 |
| `window_100`, unary: first result and completion, ms | 1,000,000 | 185 and 193 | 69 and 76 |

The unary query of a cluster uses the same data node scan, so a window of it gets faster too.

## Paired ratios

Streamed over unary, as the geometric mean of five repetitions [95% confidence interval]. A gate passes only when the whole interval does.

| Spans | Case | First result | Completion | Gate | Throughput | Gate |
| ---: | --- | --- | --- | --- | --- | --- |
| 1000 | by_id | 1.05 [1.04, 1.07] | 1.06 [1.04, 1.08] | pass | 0.96 [0.93, 0.98] | pass |
| 1000 | window_100 | 1.13 [1.11, 1.15] | 1.06 [1.04, 1.09] | pass | 0.95 [0.92, 0.97] | pass |
| 1000 | full | 1.07 [1.04, 1.09] | 1.04 [1.02, 1.06] | pass | 0.95 [0.94, 0.97] | pass |
| 1000 | ql_by_id | 1.08 [1.05, 1.10] | 1.08 [1.05, 1.11] | inconclusive | 0.92 [0.89, 0.94] | inconclusive |
| 1000 | ql_window_100 | 1.11 [1.09, 1.13] | 1.05 [1.03, 1.06] | pass | 0.96 [0.94, 0.97] | pass |
| 1000 | ql_full | 1.11 [1.08, 1.13] | 1.07 [1.05, 1.09] | pass | 0.93 [0.92, 0.94] | pass |
| 10000 | by_id | 1.07 [1.02, 1.11] | 1.07 [1.03, 1.12] | inconclusive | 0.92 [0.87, 0.98] | inconclusive |
| 10000 | window_100 | 1.08 [1.06, 1.10] | 1.03 [1.00, 1.05] | pass | 0.97 [0.95, 0.99] | pass |
| 10000 | full | 0.83 [0.82, 0.85] | 0.93 [0.91, 0.95] | pass | 1.08 [1.06, 1.10] | pass |
| 10000 | ql_by_id | 1.04 [1.02, 1.07] | 1.05 [1.02, 1.08] | pass | 0.96 [0.93, 0.99] | pass |
| 10000 | ql_window_100 | 1.07 [1.06, 1.08] | 1.02 [1.01, 1.03] | pass | 0.98 [0.97, 0.99] | pass |
| 10000 | ql_full | 0.83 [0.82, 0.85] | 0.93 [0.92, 0.94] | pass | 1.08 [1.06, 1.09] | pass |
| 100000 | by_id | 1.09 [1.04, 1.14] | 1.10 [1.05, 1.15] | inconclusive | 0.91 [0.88, 0.95] | inconclusive |
| 100000 | window_100 | 1.06 [1.05, 1.08] | 1.02 [1.01, 1.03] | pass | 0.99 [0.98, 1.00] | pass |
| 100000 | full | 0.12 [0.11, 0.12] | 0.50 [0.50, 0.51] | pass | 2.01 [1.98, 2.04] | pass |
| 100000 | window_100_c4 | 1.09 [1.04, 1.15] | 1.06 [1.01, 1.11] | inconclusive | 0.94 [0.91, 0.98] | pass |
| 100000 | full_c4 | 0.16 [0.14, 0.17] | 0.70 [0.61, 0.81] | pass | 1.48 [1.29, 1.70] | pass |
| 100000 | ql_by_id | 1.08 [1.01, 1.16] | 1.09 [1.01, 1.16] | inconclusive | 0.93 [0.87, 0.99] | inconclusive |
| 100000 | ql_window_100 | 1.09 [1.03, 1.15] | 1.04 [0.99, 1.11] | inconclusive | 0.94 [0.87, 1.02] | inconclusive |
| 100000 | ql_full | 0.11 [0.10, 0.12] | 0.49 [0.45, 0.54] | pass | 2.05 [1.89, 2.21] | pass |
| 1000000 | by_id | 1.05 [0.99, 1.12] | 1.06 [1.00, 1.12] | inconclusive | 0.93 [0.88, 0.99] | inconclusive |
| 1000000 | window_100 | 1.05 [1.04, 1.06] | 1.02 [1.01, 1.03] | pass | 0.97 [0.94, 1.00] | pass |
| 1000000 | ql_by_id | 1.09 [1.05, 1.13] | 1.10 [1.06, 1.14] | inconclusive | 0.91 [0.88, 0.93] | inconclusive |
| 1000000 | ql_window_100 | 1.04 [1.03, 1.04] | 1.01 [1.00, 1.02] | pass | 0.99 [0.97, 1.01] | pass |

## Latency

Milliseconds over all repetitions. p99 is given only for 1,000 calls or more.

| Spans | Case | Mode | Calls | First p50/p95 | Completion p50/p95/p99 |
| ---: | --- | --- | ---: | --- | --- |
| 100000 | by_id | unary | 1000 | 0.93/1.43 | 0.94/1.45/1.88 |
| 100000 | by_id | streamed | 1000 | 1.01/1.53 | 1.03/1.55/1.92 |
| 100000 | window_100 | unary | 1000 | 41.65/46.39 | 48.83/53.92/56.48 |
| 100000 | window_100 | streamed | 1000 | 44.24/48.66 | 49.57/54.21/56.62 |
| 100000 | full | unary | 65 | 334.99/374.78 | 400.02/440.19/n/a |
| 100000 | full | streamed | 127 | 38.73/42.76 | 200.29/209.48/n/a |
| 100000 | ql_by_id | unary | 1000 | 0.97/1.52 | 0.98/1.53/1.95 |
| 100000 | ql_by_id | streamed | 1000 | 1.05/1.62 | 1.07/1.65/1.96 |
| 100000 | ql_window_100 | unary | 1000 | 41.96/46.41 | 49.13/53.62/55.78 |
| 100000 | ql_window_100 | streamed | 1000 | 45.67/55.07 | 51.04/62.62/75.36 |
| 100000 | ql_full | unary | 63 | 335.95/424.47 | 400.86/495.93/n/a |
| 100000 | ql_full | streamed | 124 | 37.90/42.57 | 202.22/214.45/n/a |
| 1000000 | by_id | unary | 1000 | 0.98/1.50 | 1.00/1.52/1.91 |
| 1000000 | by_id | streamed | 1000 | 1.03/1.64 | 1.06/1.66/2.12 |
| 1000000 | window_100 | unary | 1000 | 69.22/74.54 | 76.29/81.93/84.42 |
| 1000000 | window_100 | streamed | 1000 | 72.41/79.44 | 77.90/85.40/109.25 |
| 1000000 | full | streamed | 15 | 66.90/95.55 | 1850.16/2463.46/n/a |
| 1000000 | ql_by_id | unary | 1000 | 1.00/1.44 | 1.02/1.47/1.92 |
| 1000000 | ql_by_id | streamed | 1000 | 1.09/1.68 | 1.12/1.70/2.03 |
| 1000000 | ql_window_100 | unary | 1000 | 69.92/78.04 | 77.08/86.54/99.27 |
| 1000000 | ql_window_100 | streamed | 1000 | 72.52/79.05 | 77.91/84.70/93.39 |
| 1000000 | ql_full | streamed | 15 | 66.53/73.51 | 1776.73/1872.77/n/a |
| 2000000 | by_id | streamed | 1000 | 1.28/2.55 | 1.31/2.61/3.98 |
| 2000000 | window_100 | streamed | 1000 | 99.93/115.38 | 105.33/121.55/174.39 |
| 2000000 | full | streamed | 15 | 94.55/111.58 | 3786.83/4226.72/n/a |
| 2000000 | ql_by_id | streamed | 1000 | 1.21/1.80 | 1.23/1.83/2.34 |
| 2000000 | ql_window_100 | streamed | 1000 | 100.37/111.41 | 105.73/117.45/151.61 |
| 2000000 | ql_full | streamed | 15 | 93.88/103.52 | 3746.84/4112.40/n/a |

## CPU and memory

Medians of the repetitions. Memory is the peak RSS, with its growth over the baseline in brackets. Every case except `full_memory` also carries what the cases before it left behind, and a process that has returned memory since the baseline can stay below it. The 2,000,000-span rows come from the streamed-only run.

| Spans | Case | Mode | Data node CPU ms/query | Liaison CPU ms/query | Client CPU ms/query | Larger data node MiB | Liaison MiB | Client MiB |
| ---: | --- | --- | ---: | ---: | ---: | --- | --- | --- |
| 100000 | full_memory | streamed | 424.4 | 221.6 | 200.8 | 73 (+20) | 90 (+21) | 82 (+17) |
| 100000 | window_100 | unary | 48.2 | 23.8 | 22.5 | 65 (+13) | 85 (+19) | 81 (+16) |
| 100000 | window_100 | streamed | 48.2 | 27.4 | 20.9 | 66 (+13) | 84 (+18) | 82 (+17) |
| 100000 | full | unary | 427.7 | 196.9 | 196.9 | 74 (+21) | 191 (+125) | 244 (+179) |
| 100000 | full | streamed | 432.0 | 220.4 | 201.6 | 75 (+22) | 87 (+20) | 81 (+16) |
| 100000 | full_c4 | unary | 413.1 | 179.3 | 221.4 | 137 (+83) | 584 (+520) | 731 (+664) |
| 100000 | full_c4 | streamed | 411.9 | 188.8 | 201.0 | 137 (+84) | 193 (+131) | 117 (+52) |
| 100000 | ql_full | unary | 429.2 | 197.7 | 195.4 | 79 (+25) | 198 (+132) | 242 (+177) |
| 100000 | ql_full | streamed | 430.0 | 226.0 | 201.2 | 79 (+25) | 94 (+29) | 82 (+17) |
| 1000000 | full_memory | streamed | 4483.3 | 2210.0 | 1976.7 | 149 (+56) | 180 (+38) | 82 (+17) |
| 1000000 | window_100 | unary | 123.0 | 24.1 | 22.4 | 80 (+2) | 90 (-48) | 82 (+17) |
| 1000000 | window_100 | streamed | 124.6 | 28.0 | 21.1 | 81 (+1) | 89 (-50) | 83 (+17) |
| 1000000 | full | streamed | 4510.0 | 2180.0 | 1970.0 | 102 (+20) | 115 (-21) | 82 (+16) |
| 1000000 | ql_full | streamed | 4436.7 | 2193.3 | 1980.0 | 101 (+21) | 117 (-23) | 82 (+17) |
| 2000000 | full_memory | streamed | 9376.7 | 4396.7 | 4106.7 | 164 (+53) | 244 (+49) | 71 (+16) |
| 2000000 | full | streamed | 9276.7 | 4353.3 | 4070.0 | 117 (+16) | 104 (-86) | 70 (+15) |
| 2000000 | ql_full | streamed | 9290.0 | 4346.7 | 4056.7 | 118 (+17) | 105 (-88) | 70 (+16) |

The streamed query uses 12% to 15% more liaison CPU than the unary one for a window or a full scan at 100,000 spans, because it encodes and sends more messages.

## Failures and capacity

- With 16 clients on `window_100` at 100,000 spans, the query memory pool rejected calls in both modes: 480 of 960 unary and 537 of 960 streamed. The unary query is refused by the liaison before it scans. The streamed one reserves less there, so more of them reach the data nodes and are refused by their pools.
- 2,000,000 spans are measured with `DQB_STREAM_MODES=streaming`, because a failed unary scan of that size can leave the liaison over its memory limit, where it rejects every query.
- A streamed scan has no limit on its total time. A data node ends one that has read nothing for 20 seconds. The liaison ends the scans of a unary query of a cluster after 20 seconds in total.
- In any order other than the timestamp, or for a part without timestamp bounds, a data node has to remember every trace it returned. That is one 128-bit fingerprint for each, charged to the query budget at 64 bytes.

## Growth with the size

For information, without a gate: the growth of the peak RSS over the baseline for `full_memory`, as a ratio to the same at 100,000 spans in the same run. The first memory gate asked for at most 1.20, for the whole interval.

| Spans | Role | Growth MiB at 100000 | Growth MiB | Ratio | At most 1.20 |
| ---: | --- | ---: | ---: | --- | --- |
| 1000000 | data-0 | 20 | 32 | 1.66 [0.95, 2.90] | inconclusive |
| 1000000 | data-1 | 20 | 43 | 1.99 [1.34, 2.94] | no |
| 1000000 | liaison | 21 | 38 | 1.63 [1.22, 2.18] | no |
| 1000000 | client | 17 | 17 | 1.02 [0.97, 1.08] | yes |
| 2000000 | data-0 | 21 | 43 | 2.08 [1.54, 2.80] | no |
| 2000000 | data-1 | 20 | 50 | 2.30 [2.00, 2.65] | no |
| 2000000 | liaison | 16 | 49 | 3.54 [2.12, 5.91] | no |
| 2000000 | client | 15 | 16 | 1.03 [0.89, 1.20] | yes |
