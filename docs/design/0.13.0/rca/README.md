# RCA evidence collection: bounded native-log export

Status: **design** — not implemented. Targets 0.13.0.
Tracking issue: [apache/skywalking#14223](https://github.com/apache/skywalking/issues/14223),
umbrella [apache/skywalking#14222](https://github.com/apache/skywalking/issues/14222).

This document is the contract for the shared RCA collection rules and for the first collector,
native logs. It builds on [Data export and import](../../0.12.0/data-export-import/README.md) and
only describes what changes there. Code references are to `main` at `3ac4d044`.

## 1. Summary

`bydbctl rca collect` saves a bounded window of BanyanDB's self-stored logs (`_monitoring_log`,
stream `log`) as evidence for a root cause analysis. It is a thin command over the existing
exporter: same session, snapshot, `Export` stream, CSV files, checksums and `manifest.json`. The
exporter gains three optional abilities:

1. **Selection**: a time range and a list of entity tuples.
2. **Hard bounds**: a maximum number of rows and bytes for the whole run.
3. **RCA metadata**: an optional `rca` block in the manifest that says what the evidence covers.

An export that sets none of them behaves exactly as today.

Out of scope: a second query path, CSV writer, manifest or workspace; a refactor of the exporter;
collecting from a cluster with an unreachable data node; pagination and resume; several collectors
in one directory ([#14225](https://github.com/apache/skywalking/issues/14225)); sanitizing the
files.

### 1.1 What changes from the issue text

The body of #14223 was written before `data export` was considered. The review on #14223 and #1517
replaced these parts of it:

| Issue text | This design |
|---|---|
| Reuse the stream query API | Reuse the exporter, so there is a frozen snapshot and one artifact format |
| Read-only access to the source | Still holds: no log, schema or configuration is changed. The session snapshot adds temporary files on the data nodes, mostly links to existing ones, and the calls need `cluster:admin` |
| A separate workspace with its own manifest | The export layout with an optional `rca` block |
| Filter module and message locally | Not in this command; the CSV has both columns |
| Partial because of query scan limits and timestamp ties | Partial because of the limits of this command ([§7](#7-hard-bounds)); rows with the same time need no special rule, because a left-out row makes its whole segment incomplete |

## 2. The exporter today

What this design relies on:

- **Order of a run.** `RunExport` (`pkg/transfer/exporter/export.go`) checks the output directory
  and the groups, writes the schema, creates the session, exports, writes `manifest.json` last and
  releases the session. A failure keeps the session.
- **Stream.** `Export` (`banyand/transfer/export/export.go`) answers `Init` with an empty `Ready`
  and then produces units one at a time. A stream closed after `Ready`, without a unit, is legal.
  The liaison forwards every frame but a data chunk unchanged (`banyand/liaison/grpc/export.go`).
- **Checks of the client.** It compares the size and CRC-32 of every received file with what the
  node announced, and fails on a missing or unexpected frame (`pkg/transfer/exporter/receive.go`).
- **CSV.** The writer encodes a row before it opens a file, and writes the header only with the
  first row (`pkg/transfer/format/csvfmt/writer.go`). A unit without rows has no file.
- **Heartbeat.** It belongs to the session, not to a stream (`pkg/transfer/exporter/session.go`,
  `StartHeartbeat`), so many short streams do not end the session.

What is missing for RCA:

| Gap | Today |
|---|---|
| Selection | A selector names a catalog and groups, and a unit is a whole segment |
| Hard bounds | `max_file_size` is a soft limit for one file; there is no limit for a run |
| Coverage in the manifest | Units and files only. A row whose series metadata cannot be read is left out with a warning (`banyand/transfer/export/csv/series.go`, `subjectOf`) |

## 3. Terms

| Term | Meaning |
|---|---|
| Producer | The process that logged an event. Its identity is the `node_id` tag of the row: a data node, liaison, standalone server, `backup`, `lifecycle`, FODC agent or FODC proxy. |
| Storage node | The data node, or the standalone server, that holds the row on disk. It is the `node_id` of the `Plan` frames. |
| Tuple | One `(node_id, level)` pair, the entity of the `log` stream. |
| Unit | One segment of the group on one storage node, with the shards it holds there (`SegmentUnit`). |
| Relevant unit | A unit with at least one shard whose `[min_timestamp, max_timestamp]` overlaps the window. |

A producer is not a storage node. A data node stores its own events, but a liaison has no storage
and sends its events through the write path, and `backup`, `lifecycle` and FODC write to a node they
are configured with. So a producer's rows can be on any storage node, and `rca collect` never
derives where to look from `--node`. It reads the relevant units of **every** storage node in the
export plan and filters rows by tuple.

```mermaid
flowchart LR
    subgraph P["Producers: who logged it"]
        D0["data-0"]
        D1["data-1"]
        L["liaison-0"]
        F["FODC proxy"]
    end
    subgraph S["Storage nodes: who holds it"]
        S0[("data-0")]
        S1[("data-1")]
    end
    D0 -->|own logs| S0
    D1 -->|own logs| S1
    L -->|write path| S0
    F -->|through a liaison| S0
    S0 --> C["rca collect: read every storage node, keep the rows of the requested producers"]
    S1 --> C
```

## 4. Command

```shell
bydbctl rca collect --source native-log \
  --start 2026-12-22T10:00:00Z --end 2026-12-22T10:05:00Z \
  --node 10.0.0.5:17912 --level error --level warn \
  --nodes liaison-1:17912 --output ./incident
```

| Flag | Default | Meaning |
|---|---|---|
| `--source` | required | `native-log`; `fodc-metrics` has [its own design](fodc-metrics.md) |
| `--start`, `--end` | required | RFC 3339 with any offset, stored as UTC; `--start` is before `--end`; the window is `[start, end)`. At most millisecond precision, which is what the stream stores; a finer value is refused, not rounded |
| `--node` | required, repeatable | **producer**: the `node_id` stored in the row, not a liaison address or a pod name |
| `--level` | required, repeatable | `trace`, `debug`, `info`, `warn`, `error`, `fatal`, `panic` or `none` |
| `--output` | required | new directory; an existing path is refused and not touched |
| `--max-rows` | `10000` | hard limit for the whole run, at least 1 |
| `--max-bytes` | `32MiB` | hard limit for the CSV files of the whole run, headers included, at least 1KiB |
| `--timeout` | `2m` | from the start of the command until the manifest is written |

Repeated values of `--node` and `--level` are removed first. Then `--node` × `--level` gives the
tuples, at most 64. The connection and authentication flags and `--liaison-rate-limit` are those of
`data export`; `--nodes` there names the **liaisons** to connect to. Of a `--plan` file only the
`connection` part is used.

The command fixes the export options: group `_monitoring_log`, CSV, no compression, schema included.
It has no `--preempt`: taking over somebody else's session is a decision for `data export` or
`data release-session`, and it never asks to take one over. Like the `data` commands, it neither
reads nor creates the `~/.bydbctl.yaml` file; the `BYDBCTL_*` environment variables apply as for
`data export`. It turns the idle timeout of a node stream off, because a node that filters can read
for a long time without sending a frame; `--timeout` is the bound.

It needs the same permissions as `data export`, including `cluster:admin`, and it takes the
cluster's only export session while it runs.

## 5. Protocol

All fields are additions to `banyandb.transfer.v1`. Names may change in review of the first PR; the
behavior may not.

```protobuf
// Selection limits a CSV export of stream units to the matching rows.
message Selection {
  int64 begin = 1;                    // unix nanoseconds, inclusive
  int64 end = 2;                      // unix nanoseconds, exclusive
  string group = 3;                   // units of another group are refused
  string stream = 4;                  // rows of other streams in the group do not match
  repeated EntityTuple tuples = 5;    // 1 to 64; exact match, OR between tuples
}

message EntityTuple {
  repeated model.v1.TagValue values = 1;   // every entity tag, in entity order
}

message ExportRequest.Init {
  // existing fields 1-8
  Selection selection = 9;
  optional uint64 max_rows = 10;          // absent: unlimited
  optional uint64 max_total_bytes = 11;   // absent: unlimited; CSV bytes, headers included
}

message Ready {
  // The selection and limits this node applies, copied from Init. Unset when Init had none.
  Selection selection = 1;
  optional uint64 max_rows = 2;
  optional uint64 max_total_bytes = 3;
}

message UnitFinished {
  repeated string warnings = 1;
  SelectionResult selection = 2;      // set when Init carried a selection or a limit
}

message SelectionResult {
  repeated uint64 tuple_rows = 1;     // rows written per tuple, in request order, zeros included
  uint64 rows = 2;
  uint64 bytes = 3;                   // CSV bytes written, headers included
  Limit stopped_by = 4;               // unspecified, rows or bytes
  uint64 undecidable_rows = 5;        // rows left out because their stream or entity could not be read
}
```

- The options belong to `Init` because they are the same for every unit of a stream. The selection
  names its group and stream, so the node can check the tuples against the entity before any unit.
  `SegmentUnit` does not change.
- The limits are for one stream. The client keeps the budget of the run ([§7](#7-hard-bounds)).
- `INVALID_ARGUMENT` refuses: `begin >= end`, no tuple, more than 64 tuples, the same tuple twice, a
  tuple with the wrong number or types of values for the entity of the stream, a limit of zero, a
  selection or a limit with the native format or with a unit that is not a stream unit, and
  `max_total_bytes` with gzip, where the size of a file is not known before it is finished. These
  are rules of the protocol; `rca collect` itself always uses CSV without compression.
- The node applies the time range and the tuples to every row. It may also skip parts and blocks
  whose time range or series cannot match; that must not change the result. Without skipping, a
  window of minutes reads the segment of a whole day.

## 6. Selection and the export plan

1. The client creates a session. Every data node must answer ([§10](#10-session-and-cleanup)).
2. From the plan, it keeps the relevant units of every storage node. A unit is skipped only when all
   its shards are outside the window. A segment inventory split over several frames is joined first.
3. It opens one `Export` stream without units to **every** storage node that has a relevant unit and
   checks `Ready` ([§11](#11-compatibility)). No data is requested before all of them confirmed.
   Without any relevant unit there is nothing to read: the result is `complete`, every producer is
   `unknown` and the exit code is `8`.
4. It reads the units segment by segment: segments in order of their start time, and inside a
   segment the storage nodes in order of their id. Each unit has its own stream, one at a time,
   which carries what is left of the budget. Opening a stream may be retried through another
   liaison, as today, because no unit was requested yet. Once a unit was requested nothing is
   retried: a broken stream ends the run. So no unit is read or counted twice.

```mermaid
sequenceDiagram
    participant C as bydbctl rca collect
    participant A as data-0
    participant B as data-1
    Note over C,B: The liaison relays every call
    C->>A: create session
    C->>B: create session
    A-->>C: plan: segments, shards, time ranges
    B-->>C: plan: segments, shards, time ranges
    C->>A: Init(selection, limits)
    A-->>C: Ready(selection, limits)
    C->>B: Init(selection, limits)
    B-->>C: Ready(selection, limits)
    Note over C: Every node confirmed, data may flow
    loop each segment, oldest first
        C->>A: Init(budget left), unit
        A-->>C: files, SelectionResult
        C->>B: Init(budget left), unit
        B-->>C: files, SelectionResult
    end
    C->>C: write manifest.json
    C->>A: release session
    C->>B: release session
```

Reading segment by segment matters because of the shared budget. Node by node, the first node could
use the whole budget with its oldest to newest segments, and no segment would be complete. Reading
in time order gives the longest complete start of the window.

## 7. Hard bounds

- `--max-rows` and `--max-bytes` hold for the whole run, over all storage nodes, shards and
  segments. They are never exceeded.
- Only whole rows are written. Before a row, the node checks that the row, plus the header if the
  row opens a new file, still fits. If not, it writes neither. Every header counts: each shard of a
  unit has its own file, and `rca collect` does not split files by size.
- `stopped_by` is set only when a **matching row was left out**. After the last allowed row the node
  reads on until it finds one more matching row or the end of the unit. A unit that uses exactly the
  rest of the budget with nothing left out is complete.
- The first limit that stops a unit ends the reading, also when a later, smaller row would fit. The
  result is then a prefix in reading order, not a sample. If the same row breaks both limits, `rows`
  is reported.
- When a unit ends without being stopped and no budget is left, the client opens no more streams.
  The remaining relevant units are `not_collected`. The result is then `partial`, even if those
  units hold no matching row, because nobody looked. Using exactly the budget gives `complete` only
  when no relevant unit is left.
- Only one unit stream is open at a time. The client subtracts a unit from the budget after its
  `UnitFinished` passed the checks below, and only then opens the next stream with what is left.
- **Bytes** are guarded by the client before every chunk write. It counts all CSV bytes already
  written across nodes and units, including the current temporary file and each header. If the
  entire next chunk would exceed the remaining allowance, it rejects the chunk without writing
  any of it, ends with exit `3` and publishes no manifest; it does not wait for `UnitFinished`.
  Renaming a temporary file does not count its bytes again. After a unit finishes, the client
  reconciles this counter with the received file sizes, whose size and CRC-32 it already checks.
  **Rows** are counted by the node. The client does not read the CSV to count them; it checks that the numbers agree: `rows` is the sum of `tuple_rows` and the sum of
  the row counts the node reports for each file (`FileFinished.row_counts`, which exists today). The
  client accepts one file per shard and row counts of the selected stream only. A
  unit with more rows or bytes than it was allowed, or with numbers that do not agree, ends the run
  with exit `3` and no manifest.
- `--max-bytes` counts only CSV bytes, not the entire collection directory or process memory.
  Plan inventory, progress, schemas, warnings and manifest metadata can grow with the number of
  parts, shards and units, even when few rows match. They need separate guards for RCA collection:
  - the client accepts at most 32 MiB of cumulative serialized plan inventory per run, across all
    nodes and frames, checked before retaining each frame; splitting inventory across frames does
    not reset the counter;
  - all non-CSV files in the output directory together have a separate 32 MiB allowance, including
    progress, schemas, manifest and temporary files. Every write checks the remaining allowance;
    replacement files count alongside the old file until it is removed. The manifest is serialized
    through a bounded writer, not first assembled as an unbounded encoded buffer;
  - accumulated warnings and other variable-sized metadata are accounted for before retention
    against a separate 32 MiB serialized-metadata allowance. Essential provenance is never silently
    dropped to make it fit.

  These are internal RCA safety limits, not new CLI flags or limits on ordinary `data export`.
  Exceeding one fails with exit `3`, no published manifest, and the session cleanup instructions
  from §10. The error names the allowance exceeded and suggests a narrower time window. These
  guards bound retained metadata by encoded size, not exact Go heap usage; transport frame limits
  still apply before decoding. They do not bound server snapshot disk usage or scanning work.

## 8. Coverage

### 8.1 What the snapshot includes

`complete` always means **complete for the snapshot**, never "all logs that were produced".

| Included | Not included |
|---|---|
| Rows in parts that were on the disk of a storage node when that node took its snapshot | Rows still in memory on a storage node |
| | Rows still in a liaison's write queue, or in a producer's buffer |
| | Events the producer filtered or dropped (`banyandb_logging_native_log_dropped_total`) |
| | Rows removed by retention before the snapshot |
| | Rows written after the snapshot |
| | Rows on a data node that is not registered in the cluster when the run starts |

A registered data node that cannot be reached fails the run. One that has left the registry, because
it was removed or its discovery dropped it, is not asked and not missed: compare
`snapshot.storageNodes` with the nodes the cluster should have.

So for an incident that just happened, wait at least one flush interval before collecting. An
incident that takes a node down can lose its last events for good.

### 8.2 Snapshot time

Each storage node takes its own snapshot, group by group and segment by segment. The nodes do it at
about the same time, but there is **no cluster-wide atomic snapshot**, and the manifest does not
suggest one. It records what is available:

- per storage node, `startedAt` from the session lease: the node's clock just before it began its
  snapshot. The client reads it with `Sessions(ACTION_LIST)` right after the session is created; if
  that call fails, the run fails;
- `sessionRequestedAt` and `sessionReadyAt`: the client's clock before the create call and after the
  plan was received.

The clocks of the nodes and the client are not synchronized. The times are observations that help to
judge the evidence; they are not a common time line and prove no order.

### 8.3 Result coverage

A unit is complete when it finished without `stopped_by` and with `undecidable_rows` equal to zero.
A segment is complete when **every** relevant unit of it, on every storage node, is complete; a unit
covers all shards the node holds for the segment.

`undecidable_rows` matters because the exporter leaves out a row whose series metadata is missing or
cannot be decoded, and only adds a warning. The time of such a row is still readable, so only rows
inside the window count. Such a row might belong to a requested producer, so the unit is not proven
complete. Reading goes on after it, because it is not a limit. A row of the selected stream whose
number of entity values differs from the schema counts as undecidable too.

If the selected stream is no longer in the schema when a unit is read, the unit fails and the run
ends with exit `3`; its rows are never left out silently.

- `resultCoverage` is `complete` when every relevant unit is complete, else `partial`.
- `coveredUntil` (`covered_until` on the issue; the manifest uses camel case) is set only for
  `partial`. It is the earliest start of the segments of all incomplete units, but not before
  `--start`. A row is never older than the start of its segment, so every row of an incomplete unit
  is at or after `coveredUntil`. So all matching rows of the snapshot in `[start, coveredUntil)` are
  in the artifact, on every node and in every time zone.
- `coveredUntil` is a conservative boundary, not a cursor. Rows after it can be in the artifact too,
  and it can equal `--start`. A follow-up run is a new collection with a new snapshot.
- The start of a segment comes from its suffix and the time zone of its storage node, the way
  `data import` computes it. The same suffix can start at different times on nodes in different
  zones, so the earliest one counts. If a zone is missing or cannot be loaded, `coveredUntil` is
  `--start`. If the plan reports an earlier `min_timestamp` for an incomplete unit than the start of
  its segment, for example because the zone of the node was changed, that time counts instead.

`_monitoring_log` uses one-day segments, so for a window inside one day a partial result has
`coveredUntil` equal to `--start`. The rows are still useful evidence, but no part of the window is
proven complete. Row-level coverage would need time-ordered output inside a segment and is left out.

### 8.4 Producer coverage

This is the per-node coverage of the issue. For each requested producer the manifest records one
state, and the number of rows for each requested level, zeros included:

- `observed`: at least one matching row of this producer was found, in any requested level. It says
  nothing about whether the producer is up or answered anything.
- `unknown`: no matching row was found in any requested level. The producer may have been quiet, may
  not store native logs, may have lost events, may be misspelled in `--node`, or its rows may be in
  a unit that was not collected.

A zero for one level of an observed producer proves as little: it does not mean that nothing was
logged at that level. The exit code is `0` only when every requested producer has rows in every
requested level. There is no "healthy" or "no errors" state, because the data cannot prove it.

The exporter does not remove duplicates. If a write was retried, an event can appear twice with the
same `log_id`, and both rows count.

## 9. Artifact

The layout is that of `data export`: `manifest.json` (written last), `schema/` and one CSV file set
per storage node under `nodes/`. The manifest gets one optional block. `rca collect` passes the
scope; the exporter fills the rest from the unit results and writes the manifest once, as today.
`artifactVersion` stays `1`, because a reader that does not know the block still reads the artifact
correctly.

```json
{
  "artifactVersion": 1,
  "format": "csv",
  "units": ["... as today, only the units that were read ..."],
  "rca": {
    "version": 1,
    "sources": {
      "native_log": {
        "version": 1,
        "scope": {
          "group": "_monitoring_log",
          "stream": "log",
          "start": "2026-12-22T10:00:00Z",
          "end": "2026-12-22T10:05:00Z",
          "producers": ["10.0.0.5:17912"],
          "levels": ["error", "warn"]
        },
        "limits": {"maxRows": 10000, "maxBytes": 33554432},
        "snapshot": {
          "sessionRequestedAt": "2026-12-22T10:06:00.100Z",
          "sessionReadyAt": "2026-12-22T10:06:00.900Z",
          "storageNodes": [{"id": "data-0:17912", "startedAt": "2026-12-22T10:06:00.250Z"}]
        },
        "tool": "bydbctl 0.13.0",
        "fieldsEncoding": "base64",
        "resultCoverage": "partial",
        "coveredUntil": "2026-12-22T10:00:00Z",
        "stoppedBy": "rows",
        "producerCoverage": [
          {"producer": "10.0.0.5:17912", "state": "observed", "rows": {"error": 12, "warn": 9988}}
        ],
        "incompleteUnits": [
          {"storageNode": "data-0:17912", "segment": "20261222", "reason": "limit"},
          {"storageNode": "data-1:17912", "segment": "20261222", "reason": "not_collected"}
        ]
      }
    }
  }
}
```

- `sources` has one entry per kind of source. A collector writes only its own entry, needs no other
  entry and must not read the log stream for its own needs. Every entry has `version`, `tool` and
  `resultCoverage`; the rest belongs to the source. `rca.version` is the version of the block, and
  the `version` of an entry is the version of that source; both change independently of
  `artifactVersion`. How several collections share a directory, and how a source without an export
  session fills the other parts of the manifest, belongs to #14225.
- `units` lists the units that were read, `incompleteUnits` every relevant unit that is not
  complete. A unit that was stopped is in both. The time range, parts and sizes of a shard in
  `units` come from the plan and describe the whole shard; its row counts and files are those of the
  selected rows.
- `reason` in `incompleteUnits` is `limit`, `undecidable_rows` or `not_collected`. A unit that was
  stopped and also has undecidable rows has the reason `limit`.
- File paths in the manifest are the artifact IDs, with the size and CRC-32 they have today. CRC-32
  finds damaged files, not changed ones. Protection against tampering belongs to the sealed archive
  ([#14234](https://github.com/apache/skywalking/issues/14234)).
- The block holds no liaison address, user name or credential.
- The `fields` tag is binary, so it is base64 in the CSV like every binary tag, and `fieldsEncoding`
  says so. The bytes are kept as they are, also when they are not valid JSON. `log_id` is an
  ordinary column and identifies an event.
- **The files are private and not sanitized.** Logs can hold query values, internal addresses or
  secrets that were logged by mistake. The command creates the output directory with mode `0700` and
  its files with `0600`, uploads nothing and prints a reminder. They must not be uploaded or given
  to a hosted AI model before a later step has sanitized them.

### 9.1 What later collectors share

The rest of this document is about native logs. A later collector under #14222 follows only these
rules:

- The command is `bydbctl rca collect --source <name>`, with `--output` and `--timeout` as here.
  What `--node` names belongs to the source.
- It writes one entry under `rca.sources` with `version`, `tool` and `resultCoverage`, and nothing
  into the entry of another source. Keys are camel case, as in the rest of the manifest. It works
  when no native log was collected.
- `resultCoverage` is `complete` or `partial`. What the data cannot prove about one producer is
  `unknown`, and an empty result is never reported as healthy. Whether a source may report `unknown`
  for the whole result is decided with that source.
- Exit `0` satisfies the source's documented completeness conditions; `8` is evidence with gaps
  or uncertainty. For native logs, completeness is snapshot-scoped as in §8.1, not proof that every
  produced log was captured. A run without a finished manifest ends with neither.
- The output is private: directory `0700`, files `0600`, no credentials in the manifest or in
  errors, nothing uploaded.
- A file path in the manifest, with its size and CRC-32, identifies an artifact.

## 10. Session and cleanup

Creating the session fails when a data node cannot be reached, as in `data export`. The whole run
then fails: this first version does not collect from the nodes that are left. In an incident where a
data node is down, use the ordinary query API for the others.

| End of the run | Session | Artifact |
|---|---|---|
| Manifest written (exit `0` or `8`) | released | usable |
| Manifest written, release failed | kept; warning with the release command; the exit code does not change | usable |
| Session create failed | rolled back by the server and released by the client, as in `data export`; if one may be left, the release command is printed | no manifest |
| Failure, `--timeout`, Ctrl-C or SIGTERM after the session was created | kept; the release command is printed | no manifest; must not be used as evidence |
| `kill -9` or a crash | kept | no manifest |

A collection cannot be resumed, so a kept session is only in the way: the next export or collection
is refused with exit `2` until it is released. The cleanup is:

```shell
bydbctl data release-session --id <session-id> --nodes liaison-1:17912
rm -rf ./incident
```

The session id is printed as soon as it is known, and the exporter's progress file records it before
the session is used, so it can be found after a crash. A refused run names the session that is in
the way and its last heartbeat. A session nobody releases expires five days after its last
heartbeat. Until then its hard links keep the disk space of deleted parts.

A run that ends before it has a session, for example because the cluster is occupied, removes the
output directory it created, so the same command can run again.

The progress file has its own `kind`. `data export` resumes only its own kind, so every version of
it refuses the directory with exit `6`, and `rca collect` refuses any existing directory. Otherwise
`data export` could finish a filtered artifact with unfiltered units.

## 11. Compatibility

- **New client, old node.** An old node ignores the new `Init` fields and would send every row. It
  also sends an empty `Ready`. A filled `Ready` is the promise of the node that it applies exactly
  these values; the tests of the node prove that it does. The client compares `Ready` with what it
  asked for, on every storage node that has a relevant unit, before it sends the first unit, and
  again on every unit stream, where the limits are the budget that is left. Equal means the same
  time range, group, stream and tuples in the same order, and the same limits, where a missing limit
  is different from any value. `tuple_rows` uses that order too. Any difference ends the run with
  exit `3`, and no data was accepted. It checks `UnitFinished.selection` too: a unit without it is a
  failure.
- **Old liaison.** It relays the frames and keeps unknown fields, so it does not hide the answer of
  the node.
- **Old client, new node.** Without a selection and limits the node sends an empty `Ready` and no
  `SelectionResult`; the files are the same as today.
- **Readers.** `data import` ignores the block. A later tool that writes the manifest again must
  keep the parts it does not know. A filtered artifact can be imported like any other; it then holds
  only the selected rows.

## 12. Exit codes

Codes `1` to `7` are those of the exporter and keep their meaning
([data export](../../../interacting/bydbctl/bydbctl.md#data-export)); `4` to `7` belong to import
and resume and are not used here. `rca collect` adds `8`. A run without a manifest never ends with
`0` or `8`. A failed release after the manifest does not change the code. An existing `--output` is
`2` here, because it is refused before anything starts; `data export`, which may resume a directory,
uses `1` for one that is not empty.

| Code | Case |
|---|---|
| `0` | `complete`, and every requested tuple has rows |
| `8` | manifest written, but the evidence has gaps: `partial`, or a requested tuple has no rows |
| `1` | invalid flags, more than 64 tuples, `_monitoring_log` or its stream `log` does not exist |
| `2` | nothing was collected and this run left no session: `--output` exists, no liaison reachable, permission denied, no data export on the server, or another export session is held |
| `3` | failed at run time: a data node unreachable while the session is created, also when the rollback then fails and a session is left, a node that does not confirm the selection, a broken stream, `--timeout`, Ctrl-C |

## 13. Implementation plan

1. **Exporter extension**: protocol, node filter and limits, client budget and order, and the
   optional `rca` block filled from the unit results. No new command. `data export` is unchanged.
2. **`rca collect`**: flags and defaults, their translation into an export of `_monitoring_log`,
   exit code `8`, user documentation in `docs/interacting/bydbctl/bydbctl.md`. It replaces
   apache/skywalking-banyandb#1517.

## 14. Verification

**Selection**

- Rows at `begin` are included and at `end` excluded; several tuples; a tuple without rows is
  reported as zero.
- A row of a liaison and one of an FODC producer, stored on a data node with another id, are found
  and counted for the producer.
- A unit is skipped only when all its shards are outside the window, also when its inventory came in
  several frames. A data node that stores no logs has no unit and does not fail the run.
- With and without skipping of parts and blocks the result is the same.
- Entity values read from the part and, for parts without them, from the series index select the
  same rows.
- The scenario of #14223: L1 to L3 inside `[10:00, 10:05)`, L4 outside, L2 and L3 with the same
  timestamp, nested `data.fields` in L3. Without a limit the result is exactly L1 to L3, with every
  value equal after decoding; with a limit of two rows it is `partial`. The expected values are
  written by hand.

**Values and privacy**

- Messages with commas, quotes, line breaks and a literal `\N`, and `data.fields` that is not JSON,
  are read back from the CSV without a change.
- `--start` and `--end` with a time zone offset give the same result as in UTC, and a time finer
  than a millisecond is refused.
- An existing `--output`, a file or a directory, empty or not, is refused and stays as it was. No
  configuration file is read or created.
- The output directory has mode `0700` and every file in it `0600`, the schema files included.
- User name, password and credentials in an address never appear in the manifest or in an error.

**Bounds**, with at least two storage nodes and two segments

- The number of rows is exactly the limit: `complete` when it is used up in the last relevant unit,
  `partial` with one more matching row, and `partial` with `not_collected` when a relevant unit is
  left, also one without matching rows.
- The same for bytes, with one byte less, equal and one byte more than needed; the header of every
  file is counted.
- A header plus the first row does not fit: no file is created.
- A row that does not fit, followed by a smaller one that would: reading stops at the first.
- The expected sizes are counted by hand from the exact header and rows, with one limit at the last
  byte that fits and one a byte below.
- The budget ends on the first node: the units after it are `not_collected`, and the totals on disk
  are never above the limits.
- A node confirms the byte limit but sends an oversized chunk without `UnitFinished`: the chunk
  is rejected before writing, exit `3`, no manifest. Repeat with individually small chunks whose
  cumulative size crosses the limit over several files and units. Count temporary files as well
  as finalized files; a rename must not double-count bytes.
- A large inventory with few matching rows reaches each metadata allowance independently: plan
  frames, retained warnings, and output metadata including progress and temporary manifest files.
  Test just below, at and above each allowance, using smaller injected limits in unit tests.
  Splitting a plan into more frames must not evade its limit; no write or retention crosses its
  allowance. Failure is exit `3`, no published manifest, with a diagnostic and session cleanup
  instructions, not truncated provenance or a false `complete` result.
- Ordinary `data export` does not acquire the RCA-specific metadata allowances.

**Coverage**

- The first segment is complete on node A but not on node B: `coveredUntil` is not after its start.
- The second segment is stopped: `coveredUntil` is its start, and all matching rows before it are in
  the artifact.
- A row whose entity cannot be decoded makes its unit incomplete, with the reason
  `undecidable_rows`; outside the window it does not.
- No relevant unit: `complete`, all producers `unknown`, exit `8`.
- Two storage nodes with the same segment suffix and different time zones, each with an incomplete
  unit: `coveredUntil` is the earlier start, but not before `--start`. A missing time zone gives
  `--start`.
- A unit that is stopped and has undecidable rows has the reason `limit`.
- Rows that are still in memory are not in the result, and `startedAt` is recorded per node.

**Compatibility**

- A node with an empty `Ready` is refused before a unit is sent, also when the other nodes are new.
  The same for a changed limit, a missing limit and a missing tuple.
- A missing or second `UnitFinished`, counts that do not match the files, and more rows or bytes
  than asked for end with exit `3` and no manifest.
- A stream that breaks in the middle of a unit is not retried.
- An export without the new options has the same frames and files as before.
- A manifest with the `rca` block goes through `data import`, and one without it is read as before.

**Executable**, running the built `bydbctl` against a real cluster and checking the process exit
code

- `0`, `8` for each reason, `1`, `2` for an occupied cluster, and `3` for an unreachable data node.
- SIGINT and `--timeout` during a transfer: exit `3`, no `manifest.json`, the session is still held,
  the printed command releases it, and the next run works.
- The session cannot be created and its rollback fails: exit `3`, and the printed command with its
  session id releases it.
- After success no session is left. A failed release keeps the exit code and the manifest.
- `manifest.json` is written only after every file is complete.
- `data export` and `rca collect` refuse the directory of an interrupted collection.
- `_monitoring_log` does not exist: exit `1`, and nothing is created on the cluster.

## 15. Decisions

Agreed on [apache/skywalking#14223](https://github.com/apache/skywalking/issues/14223) on
2026-12-22:

1. The existing exporter is extended and `rca collect` stays thin. There are two PRs
   ([§13](#13-implementation-plan)).
2. Segment-level `coveredUntil` is enough. It is a conservative boundary, not a cursor.
3. The run fails when a data node is unreachable while the session is created. Partial collection is
   out of scope.
4. A workspace for several collectors belongs to #14225.
