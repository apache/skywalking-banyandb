# RCA: collect FODC metric windows

Status: proposal for [apache/skywalking#14225](https://github.com/apache/skywalking/issues/14225), part of [apache/skywalking#14222](https://github.com/apache/skywalking/issues/14222).

`bydbctl rca collect --source fodc-metrics` saves the metrics the FODC agents hold for an incident window. They live in the agents' memory, not in BanyanDB, so `data export` can't read them and this source makes its own HTTP call. Everything after that call follows the shared contract ([#14223](https://github.com/apache/skywalking/issues/14223), to be `README.md` in this folder), which wins if the two differ.

## Two fixes first

Each is its own PR, because without them the evidence is wrong or lost:

- **Agent:** it pairs samples with timestamps from the oldest end, so a series that started late or missed a scrape gets the wrong times.
- **Proxy:** a window request waits up to window + 5 s (at most 5 min) for a silent agent, and every other metrics request, `/metrics` included, waits behind it. The agents answer from memory, so the wait can stay below the proxy's 10 s write timeout. A request queued behind another round can still be cut off; that pod is then `unknown`.

The rest of this doc assumes both are in.

## Command

```text
bydbctl rca collect --source fodc-metrics --fodc <proxy URL>
    --start <RFC 3339> --end <RFC 3339> --node <pod> [--node <pod>]...
    [--max-bytes N] [--timeout D] --output DIR
```

`--node` is required and is a pod name. `/cluster/topology` can miss pods, so it isn't used to build the list. The proxy URL is not recorded.

## Reading the window

One `GET /metrics-windows?start_time&end_time&pod_name` per pod, one after the other. Each is tried once and gets at most 15 s; `--timeout` (default 2 min) covers the whole run. Samples outside `[start, end)` are dropped.

What the API doesn't give us:

- **Whether an agent answered.** A silent agent, an unknown pod and an agent with no samples all give an empty list.
- **How far back an agent's buffer goes.**
- **The metric type and unit.**
- **Metrics without a `pod_name` label**, today the optional KTM ones. The proxy filters them out.

A NaN or infinite value makes the proxy send a 200 with an empty body, which counts as a malformed reply.

## Output

`rca/fodc_metrics/samples.csv`, with the exporter's cell encoding:

```text
name,labels,pod_name,agent_id,timestamp,value
```

`labels` is one JSON cell and `timestamp` is Unix nanoseconds. Values are copied as received: no resampling, no filling. Each pod's rows are in time order.

The manifest's `rca` block gets one entry next to `native_log`:

```json
"fodc_metrics": {
  "scope": {"start": "...", "end": "...", "pods": ["data-0", "data-1"]},
  "limits": {"max_bytes": 33554432},
  "collected_at": "...",
  "tool_build": "...",
  "result_coverage": "partial",
  "pods": [
    {"pod": "data-0", "status": "observed", "interval": "10s", "first": "...", "last": "...", "gaps": [{"start": "...", "end": "..."}]},
    {"pod": "data-1", "status": "unknown", "reason": "no samples"}
  ],
  "files": [{"path": "rca/fodc_metrics/samples.csv", "bytes": 48211, "crc32": "..."}]
}
```

## Coverage and exit codes

A pod with samples in the window is `observed`, otherwise `unknown`: the API can't prove it was empty.

The interval is the median spacing of the pod's distinct sample times. A gap is more than 1.5 intervals between two samples, or more than one interval plus 1 s before the first or after the last one. With fewer than three sample times there is no interval, so coverage isn't proven. This is per pod: it doesn't prove every series was there each time, and a single scrape missed right at an edge can go unnoticed.

The first row that matches wins:

| Case | `result_coverage` | Exit |
| --- | --- | --- |
| bad flags | no entry | 1 |
| the folder can't take this source | no entry | 2 |
| every pod's request failed or gave a malformed reply, a write failed, or `--timeout` or Ctrl-C hit | no entry | 3 |
| a gap, or `--max-bytes` left something out | `partial` | 8 |
| a pod is `unknown` or its coverage isn't proven | `unknown` (question 2) | 8 |
| every pod observed, no gaps | `complete` | 0 |

`--max-bytes` (default 32 MiB) limits the CSV, header included. Only whole rows are written, so a cut pod keeps its earliest samples and gets a gap from the first row left out to `--end`. A pod with no room for any row is `unknown` with reason `over limit`. A single reply is read up to the same limit; a longer one can't be parsed, so that pod is `over limit` too. The run is `partial` even if it was the only pod.

## Adding to a folder

- A missing or empty folder becomes an export folder with no units and only the `rca` block.
- An existing one needs a manifest of a version we know and no `fodc_metrics` entry yet.
- The command takes the lock of the folder's default progress file, writes the CSV, then rewrites the manifest. Other files and `rca` entries stay as they are. An export with its own `--checkpoint` isn't kept out by that lock.
- If it fails, it removes its own files and the old manifest stays.

The new code is the HTTP call, the coverage check and this step. The rest is existing `pkg/transfer` code or comes with the #14223 PRs.

## Tests

`TestRCAMetricWindowCollect` runs the real command against a fake proxy with hand-written replies:

- one pod with 50, 80 and 95, an expired start and a sample exactly at `--end`, and one pod with no answer: exact values, both named in the coverage
- malformed reply, empty 200, timeout and Ctrl-C
- reply and CSV each exactly at the limit and one byte over
- a scrape missed in the middle and at each edge, and fewer than three sample times
- metrics only, with no native-log calls
- added to a native-log folder: the logs and their entry don't change
- a second run into the same folder is refused
- `data import` still reads a metrics-only folder and a combined one

Exit codes are also checked on the built binary. The proxy fix gets its own test with one silent and one healthy agent.

## Open questions

1. `data export` refuses a folder that isn't empty, so `native-log` has to run first. Is that fine, or should it learn to add to one?
2. #14223 reports `complete` with a per-node `unknown` when a requested node has no rows. Here an empty reply can also mean the agent never answered, so I'd use `unknown` for the whole result. OK?
3. The agent fix touches the ring buffer, which #14225 leaves out. Is a separate PR OK?
