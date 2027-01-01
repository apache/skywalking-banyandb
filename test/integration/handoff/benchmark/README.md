# Trace handoff benchmark

Compares how two builds of the server handle trace writes while a data node is down, and how fast the
node catches up afterward. Both builds get the same indexed trace workload.

Each run starts a new cluster on an empty directory: a liaison and two data nodes, each in its own process. The
group has 2 shards and `replicas: 1`, so every part needs a copy on both data nodes.

| Scenario | What happens | What is measured |
| --- | --- | --- |
| `healthy` | Both data nodes are up. | Write throughput and latency. Nothing may be queued. |
| `outage` | One data node is down during the writes and started again afterward. | Write throughput and latency, queued parts and bytes, and the time to drain the queue. |
| `preload` | The handoff queue already holds the same parts for both builds, and the node is started. | The time to drain the queue. |

After `outage` and `preload`, the other data node is stopped, so that only the recovered one can answer. The benchmark
then counts the traces found by the indexed `service_id` tag and, for a sample, by trace ID.

## Running

It needs Linux or macOS, Git, Go, `make` and access to the network, to install the protobuf tools. From the root of the repository:

```sh
./test/integration/handoff/benchmark/run.sh <base commit> <PR commit>
```

The script builds both servers from clean worktrees and writes `report.md` and `report.json` to
`build/handoff-benchmark`, or to `$OUT_DIR`. Further arguments are passed to the benchmark:

| Flag | Default | Meaning |
| --- | ---: | --- |
| `-runs` | 5 | Runs of `healthy` and `outage` per build |
| `-replay-runs` | 3 | Runs of `preload` per build |
| `-traces` | 60000 | Traces to write in `healthy` and `outage` |
| `-spans` | 5 | Spans per trace |
| `-span-bytes` | 1024 | Payload of a span, which compresses to about half |
| `-services` | 200 | Distinct values of the indexed `service_id` tag |
| `-writers` | 4 | Concurrent writers |
| `-bulk-traces` | 100 | Traces per write stream |
| `-preload-parts` | 100 | Minimum number of parts to preload |
| `-work` | temporary directory | Where the servers keep their data |

Keep the machine idle while it runs: the clients, the liaison and the data nodes share its CPU and disk.

## Notes

- A writer opens a stream, sends one bulk, and waits for all acknowledgements before it sends the next one. The latency is
  that of a whole bulk. The liaison acknowledges a span before its part is sent to the data nodes, so the report also has
  the throughput until the last part has left the write queue.
- The liaison runs with `--trace-flush-timeout=500ms` and `--trace-sync-interval=1s`, so that a short run creates many parts.
- The queued bytes are the sizes of the files in the handoff queue. While a part is in the write queue too, both share
  the same disk space through hard links.
- The PR build creates the parts for `preload`. They are stored in the older layout `<part ID>/<part type>`, which both
  builds read.
- The liaison replays at most one batch per second, so the drain rate of small parts depends on the batch size rather than
  on the speed of the machine.
