# Trace StreamQuery benchmark

This page compares `TraceService.StreamQuery` with the unary `TraceService.Query`, on the same data and resources. The gates are the ones proposed in [Public query protobuf](public-query-protobuf.md).

## Setup

- One liaison, two data nodes and one client, each a process of its own, in one container with 8 CPUs and 6 GiB of memory on an AMD EPYC 7B13 host with 32 virtual CPUs. Each server process has `--allowed-bytes` of 1.5 GiB and `GOMAXPROCS=2`. Go 1.27.5.
- 20 spans per trace and 128 bytes per span, in two shards. The spans are one second apart, so there is a segment for every 86,400 of them.
- Two runs with five repetitions of each size. The paired run has both modes at 1,000 to 1,000,000 spans, and the mode that runs first alternates. The streamed-only run has 100,000 and 2,000,000 spans. Each repetition starts new processes and writes the data again. A full scan case takes 5 seconds, or three calls if those take longer.
- The client drains every result into a checksum that holds one trace at a time and covers the spans and their projected tags. It compares it with the checksum of the generated data.
- `by_id` reads one trace, `window_100` the first 100 traces in timestamp order with all tags, and `full` every trace in timestamp order. `c4` and `c16` use 4 and 16 clients.
- The memory baseline of a process is its RSS after the writes have settled and before the first query. `full_memory` is the full streamed scan that runs first, so nothing else can have warmed the servers.
- The container was pinned to eight CPUs that other processes could use too. The host also ran two idle Kubernetes clusters and, at times, short test suites of other projects. The load average with the benchmark was 3 to 5.

To repeat it, see [the benchmark README](../../../../test/integration/distributed/querybench/README.md#streamed-against-unary-trace-queries).

## Summary

| Gate | Result |
| --- | --- |
| Results are correct | Pass. No successful call in any case returned a wrong result. |
| First result of a large full scan is faster | Pass. 12% of the unary time at 100,000 spans. |
| Completion at most 10% slower | Pass for every window with one client and for every full scan that has a unary result. Inconclusive for a lookup by trace ID at most sizes, where the difference is 0.1 ms or less, and for the window with four clients, at 1.04 [0.97, 1.12]. |
| Throughput at least 90% | Pass for the same windows and full scans. Inconclusive for most lookups by trace ID and for the window with four clients. |
| Memory growth at most 20% from 100,000 spans | **Fails.** At 1,000,000 spans one data node fails with 1.84 times the growth and the other is inconclusive at 1.70. At 2,000,000 both fail, with 2.5 and 2.6 times. In MiB that is 31 to 50 against 19 to 20. The liaison is inconclusive at 1,000,000 spans and fails at 2,000,000. The client passes. |
| All scans end within 1 s of a cancellation | Pass. 23 ms at most. |
| Data node CPU below 10% of a full scan when canceled after the first chunk | Pass. 4.2% at 1,000,000 spans and 2.9% at 2,000,000. |

A unary full scan of 1,000,000 spans failed with `RESOURCE_EXHAUSTED` in this setup, and the streamed one completed.

## Reading the index in step with the stream

The first version of `StreamQuery` selected every trace of the index range before a data node returned the first one. This table has both versions, measured with the same benchmark, cases, sizes and repetitions. Ratios and shares are geometric means of five repetitions [95% confidence interval].

| Measure | Spans | Whole index range first | In step with the stream |
| --- | ---: | --- | --- |
| Memory growth of data-0 over 100,000 spans | 1,000,000 | 3.44 [3.14, 3.77], 79 to 270 MiB | 1.70 [1.07, 2.70], 20 to 34 MiB |
| Memory growth of data-1 over 100,000 spans | 1,000,000 | 3.37 [3.10, 3.65], 81 to 273 MiB | 1.84 [1.32, 2.57], 19 to 31 MiB |
| Data node CPU after a cancellation | 1,000,000 | 46.5% [44.5, 48.7] | 4.2% [3.9, 4.5] |
| Memory growth of data-0 over 100,000 spans | 2,000,000 | 4.05 [3.75, 4.38], 79 to 328 MiB | 2.64 [2.22, 3.13], 19 to 50 MiB |
| Memory growth of data-1 over 100,000 spans | 2,000,000 | 4.00 [3.79, 4.23], 79 to 317 MiB | 2.54 [1.85, 3.49], 20 to 46 MiB |
| Data node CPU after a cancellation | 2,000,000 | 46.3% [44.2, 48.6] | 2.9% [2.8, 3.1] |
| `full`, streamed: first result and completion, ms | 100,000 | 168 and 304 | 41 and 201 |
| `full`, streamed: first result and completion, ms | 1,000,000 | 916 and 2662 | 66 and 1809 |
| `full`, streamed: first result and completion, ms | 2,000,000 | 2108 and 5606 | 100 and 4132 |
| `full`, unary: first result and completion, ms | 100,000 | 348 and 414 | 335 and 401 |
| `window_100`, unary: first result and completion, ms | 100,000 | 52 and 60 | 43 and 50 |
| `window_100`, unary: first result and completion, ms | 1,000,000 | 185 and 193 | 69 and 77 |

The unary query of a cluster uses the same data node scan, so a window of it gets faster too.

## Paired ratios

Streamed over unary, as the geometric mean of five repetitions [95% confidence interval]. A gate passes only when the whole interval does.

| Spans | Case | First result | Completion | Gate | Throughput | Gate |
| ---: | --- | --- | --- | --- | --- | --- |
| 1000 | by_id | 1.08 [1.05, 1.12] | 1.09 [1.06, 1.12] | inconclusive | 0.91 [0.89, 0.93] | inconclusive |
| 1000 | window_100 | 1.11 [1.08, 1.13] | 1.04 [1.02, 1.05] | pass | 0.96 [0.95, 0.97] | pass |
| 1000 | full | 1.07 [1.05, 1.08] | 1.04 [1.02, 1.05] | pass | 0.97 [0.96, 0.98] | pass |
| 10000 | by_id | 1.06 [1.00, 1.12] | 1.06 [1.00, 1.13] | inconclusive | 0.95 [0.90, 1.00] | inconclusive |
| 10000 | window_100 | 1.08 [1.07, 1.08] | 1.02 [1.02, 1.03] | pass | 0.97 [0.97, 0.98] | pass |
| 10000 | full | 0.84 [0.84, 0.85] | 0.94 [0.93, 0.95] | pass | 1.07 [1.06, 1.07] | pass |
| 100000 | by_id | 1.09 [1.04, 1.15] | 1.10 [1.05, 1.15] | inconclusive | 0.93 [0.87, 0.99] | inconclusive |
| 100000 | window_100 | 1.07 [1.02, 1.12] | 1.02 [0.98, 1.06] | pass | 0.98 [0.95, 1.01] | pass |
| 100000 | full | 0.12 [0.12, 0.12] | 0.50 [0.49, 0.51] | pass | 2.02 [2.00, 2.03] | pass |
| 100000 | window_100_c4 | 1.08 [0.99, 1.17] | 1.04 [0.97, 1.12] | inconclusive | 0.95 [0.88, 1.03] | inconclusive |
| 100000 | full_c4 | 0.16 [0.15, 0.17] | 0.66 [0.64, 0.68] | pass | 1.56 [1.48, 1.64] | pass |
| 1000000 | by_id | 1.06 [1.01, 1.12] | 1.07 [1.02, 1.13] | inconclusive | 0.93 [0.88, 0.98] | inconclusive |
| 1000000 | window_100 | 1.05 [1.04, 1.05] | 1.02 [1.01, 1.02] | pass | 0.98 [0.98, 0.99] | pass |

## Latency

Milliseconds over all repetitions. p99 is given only for 1,000 calls or more.

| Spans | Case | Mode | Calls | First p50/p95 | Completion p50/p95/p99 |
| ---: | --- | --- | ---: | --- | --- |
| 100000 | by_id | unary | 1000 | 1.03/1.63 | 1.05/1.66/2.01 |
| 100000 | by_id | streamed | 1000 | 1.11/1.72 | 1.14/1.74/2.02 |
| 100000 | window_100 | unary | 1000 | 43.25/48.96 | 50.50/56.77/61.21 |
| 100000 | window_100 | streamed | 1000 | 46.22/51.45 | 51.80/57.18/59.19 |
| 100000 | full | unary | 65 | 335.12/377.67 | 400.90/444.63/n/a |
| 100000 | full | streamed | 126 | 40.55/45.25 | 201.53/210.93/n/a |
| 1000000 | by_id | unary | 1000 | 0.96/1.48 | 0.98/1.50/1.85 |
| 1000000 | by_id | streamed | 1000 | 1.03/1.55 | 1.05/1.57/1.94 |
| 1000000 | window_100 | unary | 1000 | 68.89/74.68 | 76.19/82.02/84.77 |
| 1000000 | window_100 | streamed | 1000 | 71.84/77.60 | 77.35/83.55/85.65 |
| 1000000 | full | streamed | 15 | 66.95/70.02 | 1809.10/1968.60/n/a |
| 2000000 | by_id | streamed | 1000 | 1.29/1.95 | 1.32/1.98/2.48 |
| 2000000 | window_100 | streamed | 1000 | 107.30/118.11 | 112.94/124.14/132.77 |
| 2000000 | full | streamed | 15 | 99.78/107.88 | 4132.24/4716.06/n/a |

## CPU and memory

Medians of the repetitions. Memory is the peak RSS, with its growth over the baseline in brackets. Every case except `full_memory` also carries what the cases before it left behind, and a process that has returned memory since the baseline can stay below it. The 2,000,000-span rows come from the streamed-only run.

| Spans | Case | Mode | Data node CPU ms/query | Liaison CPU ms/query | Client CPU ms/query | Larger data node MiB | Liaison MiB | Client MiB |
| ---: | --- | --- | ---: | ---: | ---: | --- | --- | --- |
| 100000 | full_memory | streamed | 450.4 | 231.6 | 207.2 | 74 (+20) | 88 (+22) | 76 (+17) |
| 100000 | window_100 | unary | 50.4 | 24.8 | 23.3 | 67 (+13) | 85 (+19) | 76 (+17) |
| 100000 | window_100 | streamed | 50.8 | 28.8 | 21.6 | 67 (+13) | 84 (+19) | 76 (+17) |
| 100000 | full | unary | 439.2 | 200.8 | 199.2 | 74 (+21) | 190 (+125) | 234 (+176) |
| 100000 | full | streamed | 438.0 | 228.8 | 204.0 | 75 (+21) | 88 (+23) | 75 (+16) |
| 100000 | full_c4 | unary | 422.5 | 183.2 | 218.9 | 126 (+72) | 593 (+525) | 654 (+595) |
| 100000 | full_c4 | streamed | 414.4 | 188.3 | 201.5 | 127 (+74) | 247 (+179) | 112 (+55) |
| 1000000 | full_memory | streamed | 4543.3 | 2230.0 | 2020.0 | 119 (+34) | 100 (+32) | 77 (+17) |
| 1000000 | window_100 | unary | 122.3 | 24.3 | 22.8 | 78 (+5) | 91 (+10) | 77 (+17) |
| 1000000 | window_100 | streamed | 122.6 | 28.2 | 21.2 | 79 (+6) | 90 (+9) | 78 (+18) |
| 1000000 | full | streamed | 4530.0 | 2196.7 | 1990.0 | 100 (+27) | 115 (+32) | 77 (+18) |
| 2000000 | full_memory | streamed | 10626.7 | 4586.7 | 4190.0 | 170 (+55) | 256 (+52) | 67 (+17) |
| 2000000 | full | streamed | 10246.7 | 4456.7 | 4083.3 | 127 (+26) | 106 (-96) | 66 (+17) |

The streamed query uses 14% to 16% more liaison CPU for a window or a full scan at 100,000 spans, because it encodes and sends more messages.

## Failures and capacity

- With 16 clients on `window_100` at 100,000 spans, the query memory pool rejected calls in both modes: 480 of 960 unary and 493 of 960 streamed. The unary query is refused by the liaison before it scans. The streamed one reserves less there, so more of them reach the data nodes and are refused by their pools.
- 2,000,000 spans are measured with `DQB_STREAM_MODES=streaming`, because a failed unary scan of that size can leave the liaison over its memory limit, where it rejects every query. All 45 full scans of that size completed.

## Memory growth

Growth of the peak RSS over the baseline for `full_memory`, as a ratio to the same at 100,000 spans in the same run.

| Spans | Role | Growth MiB at 100000 | Growth MiB | Ratio | Gate |
| ---: | --- | ---: | ---: | --- | --- |
| 1000000 | data-0 | 20 | 34 | 1.70 [1.07, 2.70] | inconclusive |
| 1000000 | data-1 | 19 | 31 | 1.84 [1.32, 2.57] | **fail** |
| 1000000 | liaison | 22 | 32 | 1.49 [0.76, 2.93] | inconclusive |
| 1000000 | client | 17 | 17 | 1.01 [0.94, 1.09] | pass |
| 2000000 | data-0 | 19 | 50 | 2.64 [2.22, 3.13] | **fail** |
| 2000000 | data-1 | 20 | 46 | 2.54 [1.85, 3.49] | **fail** |
| 2000000 | liaison | 17 | 52 | 2.85 [1.29, 6.29] | **fail** |
| 2000000 | client | 16 | 17 | 1.06 [0.96, 1.17] | pass |

## Why the memory gate fails

What a query holds on a data node is now bounded: the index blocks at the current key, the metadata of one window of traces, which is at most 1,024 of them here, 64 decoded traces, one chunk and the transport buffers. A trace that was returned is forgotten once the scan has passed its timestamps. In diagnostic runs with the same data, the live heap after a collection in the middle of a full scan was 6 MiB above the idle heap at 100,000 spans, 10 MiB at 1,000,000 and 11 MiB at 2,000,000. That difference was not broken down further.

Most of the growth follows the stored data, not the query. With the default settings of Go, the garbage collector runs when the heap has grown by as much as was live after the last collection, so a busy process needs about twice its live heap, idle part included:

- The idle heap of a data node is 4 MiB at 100,000 spans, 9 MiB at 1,000,000 and 13 MiB at 2,000,000. It holds the open segments, one for each day here, with their parts, files and series index. A scan makes enough garbage to double it.
- The merges after the writes leave up to 60 MiB of pooled read buffers, one of about 150 KiB for each file that was open. The single collection before the baseline does not empty the pools, so the first query can allocate that much again before the next collection. How much is left depends on the last merges, so the growth varies between repetitions: from 21 to 52 MiB at 1,000,000 spans and from 41 to 71 MiB at 2,000,000.

Three diagnostic runs of each size that emptied the pools before the baseline had a growth of 24 to 26 MiB at 100,000 spans, 39 to 42 MiB at 1,000,000 and 50 to 55 MiB at 2,000,000. So the gate would fail without the pooled buffers too. To pass it, an open segment has to hold less memory while it is idle, and a merge has to size its read buffers by the files it reads.

The liaison and the client are not affected by this change. The liaison starts from a baseline of 87 to 328 MiB at 2,000,000 spans, depending on what the writes left behind, so its ratio says little.

In any order other than the timestamp, or for a part without timestamp bounds, a data node has to remember every trace it returned. That is one 128-bit fingerprint for each, charged to the query budget at 64 bytes: 3 MiB for the 50,000 traces each data node returned here at 2,000,000 spans.
