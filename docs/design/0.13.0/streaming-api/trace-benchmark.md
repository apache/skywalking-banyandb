# Trace StreamQuery benchmark

This page compares `TraceService.StreamQuery` with the unary `TraceService.Query` on the same data and resources. The gates are the ones proposed in [Public query protobuf](public-query-protobuf.md).

## Setup

- One liaison, two data nodes and one client, each a process of its own, in one container with 8 CPUs and 6 GiB of memory on an AMD EPYC 7B13 host with 32 virtual CPUs. Each server process has `--allowed-bytes` of 1.5 GiB and `GOMAXPROCS=2`. Go 1.27.5.
- 20 spans per trace and 128 bytes per span, in two shards.
- Two runs with five repetitions of each size. The paired run has both modes at 1,000 to 1,000,000 spans, and the mode that runs first alternates. The streamed-only run has 100,000 and 2,000,000 spans. Each repetition starts new processes and writes the data again. A full scan case takes 5 seconds, or three calls if those take longer.
- The client drains every result into a checksum that holds one trace at a time and covers the spans and their projected tags. It compares it with the checksum of the generated data.
- `by_id` reads one trace, `window_100` the first 100 traces in timestamp order with all tags, and `full` every trace in timestamp order. `c4` and `c16` use 4 and 16 clients.
- The memory baseline of a process is its RSS after the writes have settled and before the first query. `full_memory` is the full streamed scan that runs first, so nothing else can have warmed the servers.
- The two runs and a test suite shared the host, each on CPUs of its own.

To repeat it, see [the benchmark README](../../../../test/integration/distributed/querybench/README.md#streamed-against-unary-trace-queries).

## Summary

| Gate | Result |
| --- | --- |
| Results are correct | Pass. No successful call in any case returned a wrong result. |
| First result of a large full scan is faster | Pass. Half the unary time at 100,000 spans. |
| Completion at most 10% slower | Pass for every window, and for the full scans from 10,000 spans on that have a unary result. Inconclusive for `by_id`, where the difference is 0.1 to 0.2 ms, and for the full scan of 1,000 spans, where it is 0.6 ms. |
| Throughput at least 90% | The same. |
| Memory growth at most 20% from 100,000 spans | **Fails on both data nodes**, which grow 3.2 to 3.3 times as much at 1,000,000 spans and 3.9 times as much at 2,000,000. Inconclusive for the liaison and the client, which grow by 51 to 53 MiB and by 17 MiB at both sizes. |
| All scans end within 1 s of a cancellation | Pass. 164 ms at most. |
| Data node CPU below 10% of a full scan when canceled after the first chunk | **Fails.** 44% at 1,000,000 spans and 43% at 2,000,000. |

A unary full scan of 1,000,000 spans failed with `RESOURCE_EXHAUSTED` in this setup, and the streamed one completed.

## Paired ratios

Streamed over unary, as the geometric mean of five repetitions [95% confidence interval]. A gate passes only when the whole interval does.

| Spans | Case | First result | Completion | Gate | Throughput | Gate |
| ---: | --- | --- | --- | --- | --- | --- |
| 1000 | by_id | 1.07 [0.99, 1.16] | 1.08 [1.00, 1.17] | inconclusive | 0.90 [0.84, 0.97] | inconclusive |
| 1000 | window_100 | 1.09 [1.06, 1.12] | 1.03 [1.00, 1.06] | pass | 0.98 [0.94, 1.02] | pass |
| 1000 | full | 1.09 [1.05, 1.14] | 1.07 [1.03, 1.12] | inconclusive | 0.93 [0.90, 0.97] | inconclusive |
| 10000 | by_id | 1.06 [0.95, 1.17] | 1.06 [0.96, 1.18] | inconclusive | 0.93 [0.83, 1.03] | inconclusive |
| 10000 | window_100 | 1.08 [1.06, 1.10] | 1.03 [1.01, 1.06] | pass | 0.96 [0.94, 0.99] | pass |
| 10000 | full | 0.87 [0.85, 0.89] | 0.95 [0.93, 0.97] | pass | 1.05 [1.03, 1.06] | pass |
| 100000 | by_id | 1.09 [1.01, 1.19] | 1.10 [1.01, 1.20] | inconclusive | 0.92 [0.86, 1.00] | inconclusive |
| 100000 | window_100 | 1.05 [1.04, 1.07] | 1.02 [1.01, 1.04] | pass | 0.98 [0.97, 0.98] | pass |
| 100000 | full | 0.49 [0.47, 0.52] | 0.78 [0.76, 0.80] | pass | 1.30 [1.26, 1.34] | pass |
| 100000 | window_100_c4 | 1.05 [0.98, 1.12] | 1.02 [0.96, 1.08] | pass | 0.98 [0.93, 1.03] | pass |
| 100000 | full_c4 | 0.59 [0.56, 0.62] | 0.90 [0.86, 0.95] | pass | 1.16 [1.11, 1.21] | pass |
| 1000000 | by_id | 1.08 [0.98, 1.19] | 1.08 [0.98, 1.19] | inconclusive | 0.93 [0.85, 1.01] | inconclusive |
| 1000000 | window_100 | 1.01 [0.98, 1.04] | 1.00 [0.97, 1.03] | pass | 1.00 [0.97, 1.03] | pass |

## Latency

Milliseconds over all repetitions. p99 is given only for 1,000 calls or more.

| Spans | Case | Mode | Calls | First p50/p95 | Completion p50/p95/p99 |
| ---: | --- | --- | ---: | --- | --- |
| 100000 | by_id | unary | 1000 | 1.35/1.99 | 1.38/2.03/2.50 |
| 100000 | by_id | streamed | 1000 | 1.49/2.11 | 1.52/2.14/2.55 |
| 100000 | window_100 | unary | 1000 | 65.93/75.89 | 73.59/83.67/89.40 |
| 100000 | window_100 | streamed | 1000 | 69.54/78.91 | 75.34/84.73/89.86 |
| 100000 | full | unary | 55 | 400.95/450.51 | 467.77/516.63/n/a |
| 100000 | full | streamed | 71 | 198.31/218.29 | 362.67/389.23/n/a |

## CPU and memory

Medians of the repetitions. Memory is the peak RSS, with its growth over the baseline in brackets. Every case except `full_memory` also carries what the cases before it left behind. The 2,000,000-span row comes from the streamed-only run.

| Spans | Case | Mode | Data node CPU ms/query | Liaison CPU ms/query | Client CPU ms/query | Larger data node MiB | Liaison MiB | Client MiB |
| ---: | --- | --- | ---: | ---: | ---: | --- | --- | --- |
| 100000 | full_memory | streamed | 556.4 | 265.0 | 267.9 | 135 (+83) | 106 (+35) | 63 (+15) |
| 100000 | window_100 | unary | 98.0 | 27.0 | 26.9 | 86 (+33) | 91 (+20) | 64 (+17) |
| 100000 | window_100 | streamed | 97.9 | 32.1 | 25.2 | 71 (+19) | 90 (+20) | 64 (+18) |
| 100000 | full | unary | 533.6 | 205.5 | 228.2 | 136 (+86) | 182 (+113) | 226 (+180) |
| 100000 | full | streamed | 530.0 | 257.9 | 263.6 | 134 (+85) | 121 (+47) | 62 (+16) |
| 100000 | full_c4 | unary | 572.9 | 213.2 | 291.9 | 350 (+299) | 552 (+482) | 630 (+581) |
| 100000 | full_c4 | streamed | 590.4 | 243.2 | 299.2 | 368 (+317) | 236 (+171) | 92 (+46) |
| 1000000 | full_memory | streamed | 5670.0 | 2686.7 | 2726.7 | 363 (+265) | 178 (+53) | 66 (+17) |
| 2000000 | full_memory | streamed | 12936.7 | 5386.7 | 5473.3 | 430 (+324) | 191 (+51) | 54 (+17) |

The streamed query uses 19% to 26% more liaison CPU for a window or a full scan at 100,000 spans, because it encodes and sends more messages.

## Failures and capacity

- With 16 clients on `window_100` at 100,000 spans, the query memory pool rejected calls in both modes: 480 of 960 unary and 638 of 960 streamed. The unary query is refused by the liaison before it scans. The streamed one reserves less there, so more of them reach the data nodes and are refused by their pools.
- In an earlier run, a failed unary full scan of 2,000,000 spans left the liaison with 1.5 GiB of RSS, over its limit, and it then rejected every query, streamed ones too. That is why 2,000,000 spans are measured with `DQB_STREAM_MODES=streaming`. All 30 full scans of that size completed. Without the cold ones, they took 6.7 s at the median, with the first traces after 2.1 s.

## Why two gates fail

A data node reads the whole index range of the query, up to its limit, before it returns the first trace. That work is done by the time the first chunk arrives, so a cancellation then cannot save it, and the list of traces it keeps grows with the result. Reading the index in step with the stream would address both.

## Memory growth

Growth of the peak RSS over the baseline for `full_memory`, as a ratio to the same at 100,000 spans in the same run.

| Spans | Role | Growth MiB at 100000 | Growth MiB | Ratio | Gate |
| ---: | --- | ---: | ---: | --- | --- |
| 1000000 | data-0 | 83 | 263 | 3.28 [3.04, 3.54] | fail |
| 1000000 | data-1 | 83 | 264 | 3.21 [3.00, 3.44] | fail |
| 1000000 | liaison | 35 | 53 | 1.54 [0.92, 2.59] | inconclusive |
| 1000000 | client | 15 | 17 | 1.09 [0.98, 1.22] | inconclusive |
| 2000000 | data-0 | 81 | 323 | 3.91 [3.40, 4.48] | fail |
| 2000000 | data-1 | 80 | 320 | 3.94 [3.56, 4.36] | fail |
| 2000000 | liaison | 40 | 51 | 1.55 [0.81, 2.97] | inconclusive |
| 2000000 | client | 17 | 17 | 0.92 [0.70, 1.22] | inconclusive |
