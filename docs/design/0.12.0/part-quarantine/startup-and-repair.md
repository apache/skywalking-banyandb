# Startup Structural Check, Snapshot Authority and Offline Repair

Part of the [corrupt-part design](README.md). This document specifies what a data node checks when
it opens a table, how it fails, the evidence record it writes at runtime and reads at startup, the
persisted control-state schemas, and the offline repair tool for a node that is already down.

---

## 1. Principle

- A part is refused at open only for **deterministic structural evidence**: facts computed from the
  part's own metadata and file sizes, identical on every evaluation. No heuristics, no sampling, and
  no decoding of value payloads, except the one recorded-evidence case (section 6).
- A healthy part therefore cannot be refused. The only path to a false positive is a checker bug,
  which is guarded by invariant tests over every writer path.
- **Nothing is deleted at open.** Every open-time deletion in today's loaders is removed.

## 2. What is checked

**Referenced extent.** For a file F, RE(F) is the maximum `offset+size` over all metadata entries
that point into F, counting only entries with `size > 0`.

- `stat(F).size >= RE(F)`.
- A missing file with RE(F) > 0 is corrupt.
- A file with RE(F) = 0 may be empty or missing. This is the only "legitimately empty" rule, and it
  explains every empty file in healthy parts (for example a sidx `.tf` with no filter).

| Model | L0: stat only | L1: already read at open | L2: block metadata | L3: per-column metadata |
|---|---|---|---|---|
| Trace core `<shard>/<id>/` | `metadata.json` parses; aggregate pre-filter (section 2.1) | `meta.bin` gives RE(`primary.bin`) | `primary.bin` blocks give RE(`spans.bin`) and RE(`<tag>.tm`) | each `.tm` entry gives RE(`<tag>.t`) |
| Trace sidx `<shard>/sidx/<rule>/<id>/` | `manifest.json` parses; aggregate pre-filter | `meta.bin` gives RE(`primary.bin`) | RE(`data.bin`), RE(`keys.bin`), RE(`<tag>.tm`) | RE(`<tag>.td`), RE(`<tag>.tf`) |
| Stream | `metadata.json`; aggregate pre-filter | RE(`primary.bin`) | RE(`timestamps.bin`), RE(`<family>.tfm`) | RE(`<family>.tf`), RE(`<family>.tff`) |
| Measure, including TopN result measures | as stream | as stream | RE(`timestamps.bin`), RE(`fv.bin`), RE(`<family>.tfm`) | RE(`<family>.tf`) |
| Native index segments | already exact: `OpenSnapshotSegment` checks size and document count, then the footer and sections (`pkg/index/internal/nativeice/snapshot_segment.go:69 @ 3ac4d0444`) | — | — | — |
| Ancillary files (`tag.type`, `traceID.filter`, series metadata) | must parse when present; an empty `traceID.filter` is legal | | | |
| Snapshot consistency | every ID in the newest snapshot must have a directory | | | |

All levels are required. In the incident, `0x249` (`shared.tm`) is found only by L2; `0x24a`
(`query.t`) by L3 or the aggregate check; sidx `0x24e` (`parent_id.td`) by L3 or the aggregate check.

### 2.1 The aggregate pre-filter

`Σ size(files counted by the writer) == compressedSizeBytes` is kept as an L0 check. A mismatch sends
the part straight to L2 and L3 to produce a precise per-file finding. A mismatch alone never fails the
start; only a per-file RE violation does, so every reported finding names a file, the expected size
and the actual size.

## 3. Cost and bounds

Measured on the incident shard: 15,174 core parts and 2,724 sidx parts; about 96.5 MB of core
`primary.bin`, 105.4 MB of `.tm`, 0.9 MB of `meta.bin`, 3.7 MB of sidx metadata; about 395,000 files
in a 2.6 GB shard. The check reads about 205 MB (about 8 % of the data) plus one `stat` per file.
The expected wall time is a few seconds warm and 10-20 s cold (unverified; benchmarked in the
checker PR).

The checker must reach a typed verdict on any input, including random bytes, without exhausting
memory. Today's decode helpers are not bounded: the primary block buffer is sized from metadata and
decompressed without a limit (`banyand/trace/part_iter.go:341-352 @ 3ac4d0444`), and a tag map is
allocated with a size read from a varint (`banyand/trace/block_metadata.go:200-203 @ 3ac4d0444`). So
`partcheck` wraps them:

- **Checked extent arithmetic.** Every `offset+size` uses an overflow check. Overflow is a corrupt
  finding (`extent overflow`), never a panic.
- **Bounded decompression.** Every compressed metadata block is decompressed with
  `zstd.DecompressBounded` (`pkg/compress/zstd/zstd.go:117 @ 3ac4d0444`). The limit is the writer's
  own bound for that block kind times 2; for trace primary blocks the writer bound is 128 KiB
  (`banyand/trace/trace.go:46 @ 3ac4d0444`). Exceeding it is a corrupt finding: no healthy writer
  produces it. A declared compressed size larger than the file is already an RE violation and is
  reported without reading.
- **Bounded entry counts.** Every count decoded from bytes is validated before allocation against
  the part's own metadata (block count, `tag.type` entries, files present) and against the bytes
  remaining (each entry needs at least one byte). A violation is a corrupt finding.
- **Allocation and work limits.** Each worker has a fixed allocation budget (one decompressed block
  and its decoded metadata, 4 MiB) and a per-part work limit derived from the declared block count.
  Hitting a limit derived from the part's own metadata is a corrupt finding. Hitting a global safety
  cap that does not prove corruption is reported as **unverifiable**, and the start fails as for
  corruption, because an unchecked part may not be served. The repair tool can inspect such a part
  without limits.
- **Workers.** A node-wide pool of min(GOMAXPROCS, 16) checks parts across all shards and groups, so
  peak memory is at most 16 times the per-worker budget.
- **Cancellation.** Every loop checks the start context between blocks. A cancelled check reports
  `aborted`; that is not a finding.

**Report-all with an honest remainder.** Scanning continues after the first finding, up to 256
findings or 60 s of extra scan time. When it stops early (cap, time or cancellation) the report says
`shown=N, found>=N, unchecked=K parts` and that the remainder is unknown, and tells the operator to
run `banyand-repair scan`, which has no cap.

## 4. Snapshot authority

Today, `initTSTable` tries snapshots newest first and, when one fails to load, falls back to the
next older one (`banyand/trace/tstable.go:340-351 @ 3ac4d0444`). `loadSnapshot` then removes every
on-disk part that is not in *that* snapshot (`:113-123`, `gc.removePart` is `MustRMAll` at
`banyand/trace/gc.go:41-43 @ 3ac4d0444`) and deletes the failed newer snapshot files. After a flush
the older snapshot is perfectly valid, so the parts the newer snapshot committed are deleted
silently. When no snapshot loads, or none exists, every part is deleted. Stream and measure are the
same.

The newest snapshot is written with `fs.MustFlushAtomic` (temp file, fsync, rename, directory fsync;
`banyand/trace/tstable.go:213-224 @ 3ac4d0444`), so a crash never leaves it torn. An unreadable
newest snapshot is real damage. Therefore:

- **Only the newest snapshot (highest epoch) is loaded.** If it is unreadable, the start fails. There
  is no fallback.
- **Orphans are computed only against the newest snapshot.** A directory that it does not reference
  is the DB's own leftover (an output whose snapshot was never persisted, or an input after its
  replacement was persisted) and is moved to `.trash`, not deleted.
- **Part directories with no snapshot file at all** (a crash during a table's first flush) are moved
  to `.trash`, with one warning per directory.
- **Rolling back to an older snapshot** is only possible through `banyand-repair snapshot-recover`
  (section 8.3), which preserves every candidate part.

## 5. Classification at open

| Condition | Class | Action |
|---|---|---|
| `*fs.IOError` with EIO, EMFILE, ENFILE, ENOMEM, EACCES or EAGAIN; a `stat` or `open` failure other than ENOENT | Transient | Fail the open with a retryable error that wraps the errno. Not a finding. Exit code 4. Nothing deleted. |
| RE violation; referenced directory missing; metadata, manifest or ancillary parse failure; native size or document-count mismatch | Corrupt | The part is not opened; the start fails after report-all. |
| The newest snapshot is unreadable | Corrupt (snapshot) | Fail-stop, no fallback (section 4). |
| A part referenced by the newest snapshot fails metadata validation | Corrupt | Fail-stop. Today it is deleted. |
| Part directories exist but no snapshot file exists | Never-committed table | Moved to `.trash`. Today they are deleted. |
| A directory not referenced by the newest snapshot | Orphan | Moved to `.trash`. |
| Segment metadata empty or epoch-dated | Corrupt, unless the segment holds no shard data | Fail-stop. Today the segment is deleted. |
| A repair-tool intent file is present | Corrupt (repair incomplete) | Fail-stop: "rerun banyand-repair". |
| An eviction intent, evidence record or repair manifest with an unknown `schemaVersion` or malformed content | Corrupt (control state) | Intent: fail-stop, intent kept. Evidence record: ignored with an error log and a gauge; the structural check still runs. |
| An online eviction intent is present | — | Reconciled first, before the structural check and the orphan sweep ([Online eviction](eviction.md#7-restart-reconciliation)). |
| A corrupt finding on a part covered by an authorized eviction intent for the same incarnation, with the per-class re-check satisfied | Known, authorized | The DB completes the eviction at start; no fail-stop. |
| A corrupt finding on a part with a matching evidence record but no authorization | Known, unauthorized | Fail-stop: "quarantined at runtime since T; run `bydbctl part-health evict` before restarting, or `banyand-repair apply`". |
| A structural finding with no record and no intent | Unknown | Fail-stop. The only runtime path here is a crash between detection and the intent write. |

Required code changes: `initTSTable` returns an error (`newTSTable` already does); the fallback loop
and every deletion listed above are removed; `segment.initialize` wraps with `%w` (today errors are
flattened to strings); `mustOpenFilePart` keeps panicking only on conditions the check has already
excluded.

**Error format.** One line per finding, plus a structured artifact:

```
storage integrity check failed: model=trace group=<group> segment=seg-<date> shard=0
  part=0x0000000000000249 component=core file=shared.tm expected>=<RE> actual=0 level=L2
  remediation: stop the node and run `banyand-repair scan --root <root>`; see docs/operation/repair.md
```

### 5.1 Startup fail-stop signals

- **Exit codes.** 3 for "storage integrity: corrupt", 4 for "storage open: transient I/O";
  everything else keeps 1. Today every startup error exits with 1 through zerolog `Fatal`
  (`pkg/run/run.go:356 @ 3ac4d0444`). The fail-stop path should exit through a returned error so the
  supervisor shuts down and artifacts drain (unverified whether `Fatal` skips them).
- **Termination message.** The first 4 KiB of the report goes to `/dev/termination-log` when it is
  writable, so `kubectl describe pod` shows it under Last State.
- **Artifact.** A JSON report is written to the panic-diagnostics directory, which the FODC agent
  already watches and streams. It is a new record kind, `startup-integrity` (unverified whether the
  sink accepts non-panic kinds).
- **Readiness** never turns true, because gRPC and health endpoints start only after PreRun. The
  node's own metrics die with the process; the artifact and the termination message are the durable
  signals.

### 5.2 Runtime reopen of idle segments

The same check runs when a closed segment is reopened. To avoid adding to reopen latency, a
per-process verified-part cache, keyed by (path, part ID, metadata size and mtime, the file-size
vector), re-checks already verified parts with L0 only. A failure at reopen does not crash the
process: the reopen fails with the typed error, reads and writes to that segment return it, the
`storage_segment_open_failed` gauge is raised, and the next restart fail-stops.

## 6. The evidence record

The DB writes `<part>/quarantine.json` when it quarantines a part at runtime. It exists for three
reasons:

1. **Non-structural corruption** (sizes correct, a decode fails and a solo verify reproduces it) is
   invisible to the structural check. Without a record a restarted node would serve it again and
   re-hit it.
2. **The restart trap.** A running node with a quarantined, not-yet-evicted part must not lose that
   knowledge when it restarts.
3. **Pre-staged preservation.** The record points at the hard-link copy made at quarantine time.

Structural corruption gets a record too, but the record never causes a fail-stop for structural
corruption: the deterministic check does.

```
{schemaVersion: 1, partID, incarnation, class, structural, evidenceClass: structural|decode|part_io,
 component, file, op, offset, size, blockIndex, want, got, detail, firstSeen, binaryVersion,
 preservedAt?: "failed-parts/evicted/<id>.<nonce>", intent?: "<shard>/evict/<id>.<nonce>.json"}
```

- **Authorization lives in the eviction intent, not in the record.**
- **Write** with `fs.WriteAtomic`. A failed write is retried with backoff and raises
  `part_evidence_record_write_failed`; the part stays quarantined in memory.
- **At start**, the DB re-runs exactly the recorded check: read the extent and decode that one block.
  If it reproduces, it is a corrupt finding handled by the "known" rows of section 5. If it does not,
  the start continues, a warning says "evidence not reproduced; record removed", the record is
  deleted, and any preserved copy is kept. A false positive cannot block a start.
- **Incarnation.** A record whose incarnation differs from the part's current incarnation describes
  an earlier part with the same ID; it is ignored and never used as evidence against the current part.
- **Release** through the API deletes the record; if the delete fails, the Release fails.
- Part file discovery is extension-based, so the extra file is ignored by all formats and is not
  shipped by sync.

## 7. Persisted control-state schemas

Every DB-written control file carries `schemaVersion`, starting at 1. It is a format version for this
feature's own records, not rolling-upgrade negotiation: there is no reader for any other version.

| File | Unknown version or malformed | Why |
|---|---|---|
| `<shard>/evict/<id>.<nonce>.json` (intent) | Fail-stop, intent kept, the message names the file | An intent may authorize a removal: misreading it could lose data, ignoring it could leave a half-done eviction. A human decides with `banyand-repair reconcile`. |
| `<part>/quarantine.json` (evidence record) | Ignored with an error log and `part_evidence_record_invalid`; the structural check still runs | Evidence authorizes nothing by itself. |
| `failed-parts/evicted/<id>.<nonce>/eviction.json` (manifest) | Listed as `INVALID_MANIFEST`, never acted on, never counted as a completed request | Manifests feed the completed-request index. |
| `<shard>/repair-intent.json` | Fail-stop | As the eviction intent. |

Before acting on any persisted record:

- every path is relative, resolves inside the shard root, contains no `..`, and no component is a
  symlink (checked with `lstat` on each component);
- the part ID in the file equals the directory it names;
- the incarnation equals the live part's (or the one recorded in the preserved copy's manifest);
- the nonce in the file equals the nonce in its file name.

Any failure makes the record invalid, with the handling in the table.

## 8. Offline repair tool: `banyand-repair`

Scope: a node that will not start because the check found a corrupt part. Runtime corruption on a
running node is handled online ([Online eviction](eviction.md)) with no tool. The tool reads evidence
records and pre-staged copies, and finishes interrupted online evictions with the same reconciliation
code as the server.

### 8.1 Packaging and use

- A separate binary, `banyand/cmd/repair`, added to the image as `/repair` next to the existing
  backup, restore, lifecycle and migration binaries. The server root registers only `standalone`,
  `data` and `liaison`, and keeping repair out of the server keeps its flags and lifecycle separate.
- **Kubernetes:** preferably an ephemeral container in the crash-looping pod with the data volume
  mounted. While the tool holds the group locks, a server restart fails to take the lock and exits,
  which is benign. Otherwise a Job mounting the volume once the pod is gone.
- **Bare metal:** stop the service and run `/repair`.

### 8.2 Commands

```
repair scan   --root <data root> [--group G] [--model trace|stream|measure|property|all] [--json manifest.json]
repair apply  --root <data root> --manifest manifest.json [--group G]
repair reconcile --root <data root>
repair snapshot-recover --root <data root> --shard <path> --select-epoch E [--dry-run]
```

- `scan` is read-only and uncapped. It uses the same `partcheck` library as the server and prints a
  table plus a JSON manifest.
- `apply` requires a manifest produced by `scan` on the same root. It validates the manifest
  (section 7), re-scans each entry, checks the entry's incarnation against the part on disk, and
  refuses entries that no longer reproduce or whose incarnation differs.

**Manifest record:**

```
{schemaVersion: 1, model, group, segment, shard, partID, incarnation, component, path,
 findings: [{file, expected, actual, level}], action: "move|report", destination, sizeBytes, timeMin, timeMax}
```

The manifest ends with totals per model, group and shard, and the time ranges no longer served on
this replica. A scan that stopped early lists the unchecked parts as an unknown remainder.

### 8.3 `snapshot-recover`

Choosing an older snapshot can resurrect parts that a later merge replaced and drop parts that a
later flush committed, so it is an explicit, human-run recovery that preserves every candidate part.

1. `scan` lists every snapshot with its epoch, parse result and part set, and every part directory
   with its incarnation and time range.
2. `snapshot-recover --select-epoch E` takes the locks, writes an intent, then:
   - moves the unreadable newer snapshot files to `failed-parts/recovered-<nonce>/snapshots/`;
   - moves every part directory not in E to `failed-parts/recovered-<nonce>/parts/` (rename; nothing
     deleted), with a manifest listing each part, its incarnation and time range, and whether a newer
     snapshot is known to have referenced it;
   - writes a new snapshot at `max epoch + 1` equal to E's set, so E becomes the newest;
   - deletes the intent.
3. The tool prints the consequences: parts that a newer snapshot had but E does not (data not served,
   recoverable from the preserved directory or a peer), and old merge inputs in E whose replacement
   was moved aside (no duplicates are served, because the replacement is no longer live).
4. `--dry-run` prints the plan without changes. A re-run after a crash completes from the intent.

### 8.4 Lock, intent and crash safety of `apply`

- `apply` takes the same exclusive, non-blocking `flock` the server takes on every group it will touch,
  in sorted order. A held lock makes the tool refuse with "node is running". `scan` takes the locks
  too, unless `--no-lock` is given for forensics on a copy.
- Per shard:
  1. Write `<shard>/repair-intent.json` with the nonce, the moves and the snapshot epochs. The server
     refuses to start while it exists.
  2. Rename each corrupt core part and every sidx part with the same ID to
     `<shard>/failed-parts/evicted/<id>.<nonce>/{core,sidx-<rule>}/`, with an `eviction.json` manifest,
     and fsync both parents. This is the same layout as online eviction, so the API shows offline
     repairs as evicted after the restart. If a complete pre-staged copy exists, the source is unlinked
     instead, because its inodes are already linked.
  3. Write a new snapshot at `max epoch + 1` without the moved IDs.
  4. Delete the intent.
- Moving before re-snapshotting means a crash can never leave intact, unreferenced part directories
  for the orphan sweep. After a crash, the server refuses to start, and `reconcile` completes the
  moves (source present and destination absent: rename; destination present: done), then steps 3 and 4.
- A second `apply` with the same manifest has nothing to do. `scan` after `apply` reports clean.

### 8.5 Other models and the failed-parts directory

| Store | Behaviour |
|---|---|
| Stream and measure | As trace core, without sidx. The shared stream element index is not touched. |
| Native index | Report only. Removing a native segment loses index entries for all parts. |
| Property | Report only. The documented remedy is to move the shard aside offline and let replica repair re-sync it (unverified). |

- The failed-parts handler's oldest-first size-cap eviction runs only in liaison sync loops, and it
  must skip `failed-parts/evicted/` and `failed-parts/recovered-*/` entirely, even if a cap is ever
  enabled on a data node.
- On data nodes `failed-parts` lives inside the segment's shard directory, so retention removes it
  with the segment, and backups exclude it. Operators who want to keep the bytes beyond retention must
  copy them out; the tool says so, and reports the size of `failed-parts` per shard.
