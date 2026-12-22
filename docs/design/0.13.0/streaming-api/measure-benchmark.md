# Measure StreamQuery benchmark

Compares `MeasureService.StreamQuery` with the unary `MeasureService.Query` on the same data and resources, against the first result, completion and throughput gates of [Public query protobuf](public-query-protobuf.md).

## Setup

- One liaison, two data nodes and one client, each its own process, in one container with 4 CPUs and 6 GiB on a laptop (Intel i5-12450HX) that was also running other work. Each server has `--allowed-bytes` of 1.5 GiB and `GOMAXPROCS=2`. Go 1.27.5, commit `4ac09d30`.
- The data of the benchmark matrix: one point per second per entity of `sw_metric.service_cpm_minute`, 16 services, at 10,000, 100,000 and 1,000,000 points (100, 1,000 and 1,000 entities). Five repetitions, each on new processes with the data written again.
- Cases: `window_100` (100 raw rows), `full` (every raw row), `buckets` (sum by service in 10 s buckets), and `buckets_slow_node` (the same, with one data node paused 30 ms of every 40 ms).
- One call at a time, 10 s per case and mode, and the mode that runs first alternates between repetitions.
- First result is the time to the first data row; for unary it's the whole response.
- Streamed chunks use the defaults: at most 1,024 rows or 2 MiB, sent after 100 ms if not full.
- Every result is checked against the generated data, the window only by its row count. No successful call returned a wrong result.

To repeat it, from the repository root:

```sh
DQB_ENGINE=measure DQB_STREAM_COMPARE=1 DQB_CARDINALITIES=10000,100000,1000000 \
  test/integration/distributed/querybench/run-docker.sh --cpus 4 --memory 6g
```

It takes about 25 minutes. The report is written to `.omx/bench-reports/distributed-query/measure-stream-compare.md`, with latency percentiles and CPU and memory per role.

## Results

Streamed over unary, geometric mean of the repetitions with its 95% interval. Lower is better for first result and completion.

| Points | Case | First result | Completion | Throughput |
| ---: | --- | --- | --- | --- |
| 10,000 | full | 0.28 [0.27, 0.29] | 1.00 [0.97, 1.03] | 1.00 [0.96, 1.05] |
| 10,000 | window_100 | 1.11 [1.07, 1.15] | 1.09 [1.05, 1.13] | 0.92 [0.88, 0.97] |
| 10,000 | buckets | 1.05 [1.02, 1.07] | 1.04 [1.01, 1.06] | 0.97 [0.95, 0.98] |
| 10,000 | buckets_slow_node | 1.01 [1.00, 1.01] | 1.01 [1.00, 1.01] | 0.99 [0.98, 1.00] |
| 100,000 | buckets | 1.00 [0.96, 1.04] | 1.00 [0.96, 1.04] | 1.01 [0.97, 1.05] |
| 100,000 | buckets_slow_node | 0.95 [0.82, 1.11] | 0.97 [0.89, 1.06] | 1.01 [0.93, 1.10] |
| 1,000,000 | window_100 | 1.04 [0.97, 1.11] | 1.04 [0.97, 1.11] | 0.97 [0.92, 1.02] |
| 1,000,000 | buckets | 0.57 [0.52, 0.62] | 0.99 [0.96, 1.03] | 1.01 [0.98, 1.04] |
| 1,000,000 | buckets_slow_node | 0.13 [0.09, 0.18] | 1.10 [0.80, 1.49] | 0.96 [0.82, 1.13] |

- **First result.** A full scan of 10,000 points gets its first rows in 13 ms, where the unary response arrives at 46 ms. With a slow data node at 1,000,000 points, the first buckets come in 180 ms instead of 1,590 ms.
- **Completion and throughput.** No completion or throughput gate fails: 13 of the 18 in the table pass, the other 5 are inconclusive. The 10,000 point window is the clear cost: about 0.25 ms more streamed (3.26 ms against 3.01 ms median), a completion ratio of 1.09 [1.05, 1.13]. The slow-node buckets at 1,000,000 points are too noisy to call.
- **Memory.** The largest data node's peak differs by at most 13 MiB between modes. In the full scan of 10,000 points the client peaks at 60 MiB streamed against 78 unary, but the liaison at 113 MiB against 96.

## What isn't good yet

- **Full scans above 10,000 points fail in both modes**, on the per-query memory limit of 48 MiB (from the 1.5 GiB `--allowed-bytes`). At 100,000 points both data nodes refuse the scan, though the whole result is about 10 MiB on the wire, ten times the 10,000 point one. At 1,000,000 the liaison refuses it, in the batch plan both modes read from, with the same 2 MiB request in both. This PR doesn't change the data nodes and only adds node counting to that plan, so neither failure is in its code. But until they're fixed, streamed measure scans can't answer a scan that unary can't, as streamed trace scans do, and the 10M row memory gate can't run.
- **The same data node limit refuses `window_100` at 100,000 points** in four of the five repetitions, every call in both modes, and none in the fifth. It varies between freshly written clusters, and a 100-row query can be refused. That's why the table has no window row at 100,000.
- **Liaison CPU of a streamed full scan is about 2.1 times unary**: 78 ms against 37 ms per query at 10,000 points, with 20.8 MiB allocated against 17.4. Windows and buckets take 17 to 40% more liaison CPU streamed, about 1 ms a query or less below 1,000,000 points, and 6 ms for buckets and 30 ms with the slow node at 1,000,000. The data nodes cost about the same in both modes, so the extra is in the liaison. Not profiled yet.
