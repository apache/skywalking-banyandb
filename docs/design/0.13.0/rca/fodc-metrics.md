# RCA: collect FODC metric windows

Status: proposal for [apache/skywalking#14225](https://github.com/apache/skywalking/issues/14225), part of [apache/skywalking#14222](https://github.com/apache/skywalking/issues/14222).

`bydbctl rca collect --source fodc-metrics` saves the metrics the FODC agents hold for an incident window. They live in the agents' memory, not in BanyanDB, so this source makes its own HTTP calls. The rest follows the [shared rules](README.md#91-what-later-collectors-share).

## Two fixes first

Each is its own PR:

- **Agent:** it pairs values with timestamps from the oldest end, so a series that started late or missed a scrape gets the wrong times. The fix keeps the scrape time with every value. Its tests cover a late series, a missed middle scrape, ring wraparound and capacity changes, and reading while a scrape is written.
- **Proxy** ([#1565](https://github.com/apache/skywalking-banyandb/pull/1565)): a silent agent can block every metrics request for up to 5 minutes. The fix stops waiting after 80% of the write timeout (8 s by default), queueing included.

An agent doesn't report its version, so the collector can't tell a fixed one from an older one. The entry therefore always says `"sampleTimes": "unverified"`. Trust the times only if you know every agent has the fix, and even then a late reply can add a wrong one (see below).

## Command

```text
bydbctl rca collect --source fodc-metrics --fodc <proxy URL>
    --start <RFC 3339> --end <RFC 3339> --pod <name> [--pod <name>]...
    [--max-bytes N] [--timeout D] --output DIR
```

- `--pod` is the agent's `pod_name`. It isn't the native-log `--node`, which is a `node_id`, and nothing joins the two. `--node` is refused for this source, and `--pod` for `native-log`.
- The pods come only from the flags. `/cluster/topology` can miss some.
- Pod names must be unique among the agents of one proxy, because agents don't report a namespace. If a reply has more than one `agent_id` for a pod, nothing of that pod is saved and it is `ambiguous`. If only one of the two agents answers, that can't be seen.
- `--start` and `--end` are whole seconds, like the times the API returns, and `--end` can't be in the future.
- A repeated `--pod` counts once. `--max-bytes` is at least 1 KiB.
- The proxy URL is not recorded.

## Reading the window

One `GET /metrics-windows?start_time&end_time&pod_name` per pod, one after the other, each tried once for at most 15 s. `--timeout` (default 2 min) covers the whole run: waiting in the proxy's queue, reading, decoding, sorting and writing. Samples outside `[start, end)` are dropped.

The pods are not one snapshot. An agent can drop old samples while an earlier pod is read, so each pod records when its request started and ended, by the collector's clock. The order of `--pod` matters: earlier pods use up `--max-bytes` first, and each silent agent costs about 8 s of `--timeout`. List the most important pod first.

What a reply can't tell us:

- **Whether the agent answered.** A silent agent, an unknown pod, an agent without samples and a reply the proxy dropped all give an empty list.
- **Whether it is the answer to this request.** Replies have no request id, so a late reply to an earlier request can be taken for ours. It can hold fewer samples or, if it answers a `/metrics` scrape, the latest values with the time of the reply instead of the scrape.
- **How far back the agent's buffer goes, or which scrapes it missed.** A series BanyanDB stopped exporting is deleted with its history.
- **The metric type and unit.**
- **Metrics without a `pod_name` label**, today the optional KTM ones. The proxy filters them out.

## Limits

| Limit | Value | When it is hit |
| --- | --- | --- |
| CSV, header included, whole run | `--max-bytes`, default 32 MiB | the pod keeps its earliest whole rows |
| one reply body | 32 MiB | nothing of the pod is saved |

The body limit also bounds memory. The reply is decoded sample by sample into a time, a value and a series number, 24 bytes for at least 47 bytes of JSON. Labels stay JSON text and a series without samples is dropped. A sample without a time or a value makes the reply malformed. Only one pod is in memory at a time.

## Output

`rca/fodc_metrics/samples.csv`, with the exporter's cell encoding:

```text
name,labels,pod_name,agent_id,timestamp,value
```

`labels` is one JSON cell and `timestamp` is Unix nanoseconds, although the API only has whole seconds. Nothing is resampled or filled. Each pod's rows are in time order. Without any row there is no file and `files` is empty.

The entry in the manifest, next to `native_log`:

```json
"fodc_metrics": {
  "version": 1,
  "tool": "bydbctl 0.13.0",
  "scope": {"start": "...", "end": "...", "pods": ["data-0", "data-1", "data-2"]},
  "limits": {"maxBytes": 33554432, "maxReplyBytes": 33554432},
  "resultCoverage": "partial",
  "history": "unknown",
  "sampleTimes": "unverified",
  "pods": [
    {"pod": "data-0", "status": "observed", "requestedAt": "...", "answeredAt": "...", "rows": 310,
     "first": "...", "last": "...",
     "observations": {"medianInterval": "10s", "gaps": [{"start": "...", "end": "..."}]}},
    {"pod": "data-1", "status": "no_samples", "requestedAt": "...", "answeredAt": "...", "rows": 0},
    {"pod": "data-2", "status": "failed", "reason": "http_error", "requestedAt": "...", "answeredAt": "...", "rows": 0}
  ],
  "files": [{"path": "rca/fodc_metrics/samples.csv", "bytes": 48211, "crc32": "0x1f4a03bb"}]
}
```

## Coverage

Two separate things:

- **What we saved.** Each pod has one `status`. If `--max-bytes` cut it, `cutFrom` is the time of the first row left out; every returned sample before that is saved.
- **What the agent had.** `history` is always `unknown`. The API can't prove it, even when every returned sample was saved.

| `status` | Meaning |
| --- | --- |
| `observed` | samples in the window came back |
| `no_samples` | no sample in the window came back, for whatever reason |
| `over_limit` | nothing saved; `reason` is `reply_bytes` or `csv_bytes` |
| `ambiguous` | more than one agent has this pod name |
| `failed` | an HTTP error, a timeout, or a malformed reply such as the empty 200 the proxy sends for a NaN; `reason` says which |

`observations` are hints, not proof, and never change the result. They come from all returned samples of the pod, before any cut. The interval is the median spacing of the pod's sample times, and a gap is more than 1.5 intervals. They miss a scrape that only one series lacks, and a 20 s interval can be every other scrape of a 10 s schedule.

`resultCoverage` is `partial` if a pod is `over_limit`, `ambiguous` or `failed`, or has `cutFrom`. Otherwise it is `unknown`. It is never `complete`, because today's API can't prove that.

## Exit codes

The first row that matches wins:

| Case | Manifest entry | Exit |
| --- | --- | --- |
| bad flags | no | 1 |
| the folder is refused or locked, or the proxy can't be reached at all | no | 2 |
| `--timeout`, Ctrl-C or a failed write | no | 3 |
| every pod `failed` | no | 3 |
| anything else | yes | 8 |

An `over_limit` pod is not `failed`: the proxy answered and we cut it. So it ends with 8, alone or next to a failed one. Exit 0 is kept for an API that can prove the history.

## Adding to a folder

A missing or empty folder becomes an export folder with no units and only the `rca` block, so metrics can always be collected on their own, also when collecting the logs failed. Its manifest has `format` `csv`, `compress` `none`, `exportedAt` set to the start of the run, and empty lists. An existing folder needs a manifest of a version we know, no `fodc_metrics` entry and no import progress file. `native-log` needs a new folder, so for a combined one it runs first.

**One writer at a time.** `data export` and the collector lock the folder itself while they write it, with `manifest.json.lock` and the exporter's existing lock code. `data export` takes it after the lock of its progress file, wherever `--checkpoint` puts that, and holds both until it ends. The collector takes it before its first request. A second writer is refused. On a file system without locks the collector is refused too, but an export only warns, because `--checkpoint` is there to export into one. The lock file doesn't count when a folder is checked for being empty.

**A resumed export keeps our entry.** With its progress file elsewhere, an export can die and be resumed after metrics were added, and it then writes the manifest again. It has to keep the `rca` entries it finds.

**Adding is all or nothing.** The command writes the CSV under a temporary name, syncs and renames it, and then replaces the manifest with the exporter's atomic write. Everything but its own entry is copied as raw JSON, so unknown fields survive. A run that fails before the manifest is replaced removes what it wrote, and the folder if it created it. If only the last sync of the folder fails, the entry stays, the error says so and the exit code is 3. After a kill, the old manifest, if any, is still valid. The next run removes the leftovers, and a folder with nothing else in it counts as empty.

Two limits:

- A `bydbctl` from before this change doesn't take the lock, and resuming an export with it can drop the entry.
- An import remembers the manifest it started with. If metrics are added after an import with its own `--checkpoint` started, that import can't be resumed or run again with that checkpoint. Collect first, then import.

## Tests

`TestRCAMetricWindowCollect` runs the real command against a fake proxy with hand-written replies:

- exact values, a sample at `--start` and one at `--end`, and a pod with an empty reply
- a scrape missing in one series only, and every other scrape missing: `history` stays `unknown`
- an empty pod next to a cut one: the result is `partial` and both keep their status
- each limit exactly reached and one over, with one pod and with several, also next to a failed one
- a full-size body of the smallest samples, and one of the smallest series, checked against a memory bound
- malformed reply, empty 200, HTTP error, and every pod failed
- `--timeout` hit while waiting, reading, decoding and writing, and Ctrl-C
- two agents with one pod name
- a late reply to another window: only samples inside this window are saved, and none gives `no_samples`
- a late reply to a `/metrics` scrape: its value can be saved, and `history` and `sampleTimes` stay as they are

For the folder:

- an export with its own `--checkpoint` and a collection at the same time, each starting first
- a kill after each step of adding, then a second run
- an export resumed after metrics were added keeps the entry
- added to a native-log folder: its files, its entry and unknown fields stay the same
- a plain export into a new and an empty folder still works with the new lock file
- `data import` reads a metrics-only folder and a combined one
