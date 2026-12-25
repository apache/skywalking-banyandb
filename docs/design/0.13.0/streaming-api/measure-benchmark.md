# Measure StreamQuery benchmark

Compares `MeasureService.StreamQuery` with the unary `MeasureService.Query` on the same data and resources, against the first result, completion and throughput gates of [Public query protobuf](public-query-protobuf.md).

## Setup

- One liaison, two data nodes and one client, each its own process, in one container with 4 CPUs and 6 GiB on a laptop (Intel i5-12450HX) that was also running other work. Each server has `--allowed-bytes` of 1.5 GiB and `GOMAXPROCS=2`. Go 1.27.5, commit `92f558f4` with the data node fix of [#1564](https://github.com/apache/skywalking-banyandb/pull/1564) (`4e387d64`).
- The data of the benchmark matrix: one point per second per entity of `sw_metric.service_cpm_minute`, 16 services, at 10,000, 100,000 and 1,000,000 points (100, 1,000 and 1,000 entities). Five repetitions, each on new processes with the data written again.
- Cases: `window_100` (100 raw rows), `full` (every raw row), `buckets` (sum by service in 10 s buckets), and `buckets_slow_node` (the same, with one data node paused 30 ms of every 40 ms).
- One call at a time, 10 s or 400 calls per case and mode, and the mode that runs first alternates between repetitions.
- First result is the time to the first data row; for unary it's the whole response.
- Streamed chunks use the defaults: at most 1,024 rows or 2 MiB, sent after 100 ms if not full.
- Every result is checked against the generated data, the window only by its row count. No successful call returned a wrong result.

To repeat it, from the repository root, with #1564 merged. Without it the data nodes refuse full scans from 100,000 points on:

```sh
DQB_ENGINE=measure DQB_STREAM_COMPARE=1 DQB_CARDINALITIES=10000,100000,1000000 \
  test/integration/distributed/querybench/run-docker.sh --cpus 4 --memory 6g
```

It takes about 25 minutes. The report is written to `.omx/bench-reports/distributed-query/measure-stream-compare.md`, with latency percentiles and CPU and memory per role.

## Results

Streamed over unary, geometric mean of the repetitions with its 95% interval. Lower is better for first result and completion.

| Points | Case | First result | Completion | Throughput |
| ---: | --- | --- | --- | --- |
| 10,000 | full | 0.23 [0.22, 0.23] | 0.65 [0.64, 0.67] | 1.54 [1.50, 1.58] |
| 10,000 | window_100 | 0.96 [0.85, 1.08] | 0.94 [0.83, 1.06] | 1.05 [0.96, 1.15] |
| 10,000 | buckets | 0.98 [0.95, 1.01] | 0.97 [0.95, 1.00] | 1.03 [0.99, 1.07] |
| 10,000 | buckets_slow_node | 1.00 [1.00, 1.01] | 1.00 [1.00, 1.00] | 1.00 [0.99, 1.01] |
| 100,000 | window_100 | 1.00 [0.99, 1.02] | 1.00 [0.99, 1.01] | 1.00 [0.99, 1.01] |
| 100,000 | buckets | 1.00 [0.98, 1.01] | 1.00 [0.98, 1.01] | 1.00 [0.98, 1.01] |
| 100,000 | buckets_slow_node | 0.81 [0.73, 0.90] | 0.94 [0.85, 1.04] | 1.02 [1.00, 1.04] |
| 1,000,000 | window_100 | 1.00 [0.98, 1.02] | 1.00 [0.98, 1.02] | 1.00 [0.99, 1.01] |
| 1,000,000 | buckets | 0.58 [0.56, 0.60] | 0.98 [0.95, 1.01] | 1.02 [0.98, 1.05] |
| 1,000,000 | buckets_slow_node | 0.11 [0.09, 0.13] | 1.02 [0.92, 1.14] | 1.01 [0.92, 1.10] |

- **Gates.** 19 of the 20 completion and throughput gates pass. The slow-node completion at 1,000,000 points is inconclusive.
- **Full scans.** At 10,000 points the first rows come in 10 ms and the last in 35 ms, where the unary response takes 53 ms. Unary is refused at 100,000 and 1,000,000 points, on the per-query memory limit of 48 MiB (from the 1.5 GiB `--allowed-bytes`). Streamed, every scan completes, in 0.28 s and 2.6 s.
- **Liaison CPU.** A streamed full scan of 10,000 points takes 44 ms against 35 ms unary, 1.28 times, and allocates the same 17.4 MiB. Windows and buckets take 9 to 17% more streamed.

## What was fixed

**Memory.** Three things filled the 48 MiB of a query:

- The liaison kept every row it had converted to protobuf charged until the query ended. A streamed query now keeps the last two batches.
- A data node ran a merge whole when it only just fit, and the rest of the query then didn't (#1564).
- A data node that cut a merge into time slices copied the block cursors of all slices up front, 54 MB for 10M rows. It now opens one slice at a time (#1564).

**CPU.** Liaison profiles of the 10,000 point full scan, one 10 s run each, in ms per query:

| | Unary | Streamed before | Streamed now |
| --- | ---: | ---: | ---: |
| Total | 33 | 74 | 45 |
| Sizing rows | 4 | 18 | 10 |
| Waiting for the next row, with a deadline context each | none | 11 | under 1 |

Rows now cross to the sender a batch at a time, and a chunk is no longer sized again before it's sent. A batch is still handed over before the next is read, so a stalled node doesn't hold rows back. The rest of the extra is mostly sizing each row for the chunk limits.

## 10M row memory gate

10,000,000 points of 1,000 entities, three repetitions, each on new servers, also with #1564. Unary has to fail and the stream has to complete with every row correct.

| | Worst of 3 | Limit |
| --- | ---: | ---: |
| Rows correct | 10,000,000 | all |
| Memory the scan holds on a server | 31 MiB | 64 MiB |
| RSS growth of a server | 55 MiB | 384 MiB |
| Unary | refused in all 3 | must fail |

A scan takes 32 to 33 s, with the first row after 0.07 s. Unary is refused on the per-query memory limit.

```sh
DQB_ENGINE=measure DQB_STREAM_LARGE=1 DQB_STREAM_REPEATS=3 test/integration/distributed/querybench/run-docker.sh --cpus 4 --memory 6g
```

## Limits

- **The gate uses 1,000 entities.** With 10,000 entities overlapping in time, a data node still refuses the scan on the 48 MiB limit, in both modes: its time-ordered merge keeps a block of every entity open. That was one run, with `measureLargeEntities` changed.
- **Memory still grows a little with the scan.** From 100,000 to 1,000,000 points the data nodes' RSS growth goes from about 31 to 40 MiB, 1.26 and 1.34 times. It isn't a gate.
- **Not measured:** how fast a cancellation frees the servers, and 4 or 16 clients.

## Follow-up measurement: 1M points, ten repetitions

A Docker rerun on 2026-12-23–24 tested the previously inconclusive slow-node completion gate with ten repetitions at 1,000,000 points. It used PR #1555 at `e4d60a093`, with the source and test changes from #1564 (`f5a89b010` and `4e387d649`) applied locally. The harness and thresholds were unchanged. Go 1.27.5, one liaison, two data nodes and the client shared a container limited to 4 CPUs and 6 GiB; each server retained the 1.5 GiB allowance. Other containers were running on the host, so this was not an isolated-host measurement.

```sh
DQB_ENGINE=measure DQB_STREAM_COMPARE=1 DQB_CARDINALITIES=1000000 \
  DQB_STREAM_REPEATS=10 \
  test/integration/distributed/querybench/run-docker.sh --cpus 4 --memory 6g
```

Apply the two dependency commits before running this command on `e4d60a093`. The `dirty` revision in the report records that dependency overlay, not a benchmark modification. Each repetition starts fresh servers and seeds the data again; unary and streaming execution order alternates.

Ratios below are streamed over unary, with 95% confidence intervals. Completion must have an upper bound no greater than 1.10; throughput must have a lower bound no smaller than 0.90.

| Case | First result | Completion | Throughput | Completion / throughput gates |
| --- | --- | --- | --- | --- |
| window_100 | 1.00 [0.98, 1.02] | 1.00 [0.97, 1.02] | 1.00 [0.98, 1.03] | pass / pass |
| buckets | 0.40 [0.39, 0.42] | 1.00 [0.98, 1.03] | 0.99 [0.96, 1.02] | pass / pass |
| buckets_slow_node | 0.16 [0.15, 0.16] | 0.99 [0.97, 1.01] | 1.00 [0.98, 1.02] | pass / pass |

All six comparable gates passed. The slow-node completion interval is now below the 1.10 threshold; this rerun did not reproduce a significant completion regression. It does not establish the cause of the earlier uncertainty, whose results remain above.

All successful calls reported zero mismatches. The window checks only row count; the other cases also check contents. Unary full scans were refused by the 48 MiB per-query limit in all 1,625 attempts. All 30 streamed `full` calls succeeded, with median first-row latency of 41.07 ms and completion of 4.17 s. The separate `full_memory` case also completed all 30 calls: median peak RSS was 113 MiB on the largest data node (+44 MiB over baseline) and 125 MiB on the liaison (+36 MiB).

This rerun covers only 1M points. It does not replace the original cardinality matrix or repeat the 10M memory gate. The generated report's 100k-to-1M memory-growth rows are unavailable (`NaN`/inconclusive), because no 100k baseline was collected in this run.

Artifacts: [full report](benchmarks/measure-2026-12-24/report.md), [raw samples (gzip JSON)](benchmarks/measure-2026-12-24/samples.json.gz), and [revision, dependency and Docker image manifest](benchmarks/measure-2026-12-24/manifest.json). Decompress the samples with `gzip -dc samples.json.gz`.
