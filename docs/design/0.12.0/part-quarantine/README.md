# Corrupt Parts: Startup Fail-Stop, Wedge-Proof Background Work and Online Eviction

Status: **proposed** for 0.12.0. This document is PR 1 of the work; the implementation roadmap is
in [section 11](#11-implementation-roadmap).

This design defines how a BanyanDB data node behaves when a stored part is damaged: how damage is
detected at startup and at runtime, how background work (merge, flush, finalize) stays bounded
when inputs are bad, how an operator inspects and removes a damaged part without a restart, and
how a node that is already down is repaired offline. It covers trace (core and sidx), stream,
measure (including TopN result measures), the native inverted index, property, and lifecycle
migration.

The design is split across several documents:

| Document | Contents |
|---|---|
| This README | Problem, goals, decisions, architecture, per-model adoption, compatibility, roadmap |
| [Failure handling](failure-handling.md) | Classification, the failure-charged retry policy, bounds, runtime flow |
| [Startup check and repair](startup-and-repair.md) | Startup structural check, snapshot authority, evidence record, `banyand-repair` |
| [Online eviction](eviction.md) | Admission, part incarnation, the eviction transaction, restart reconciliation, isolation |
| [Control API and signals](api-and-signals.md) | `PartHealthService`, RBAC, `bydbctl part-health`, metrics, alerts |
| [Test plan](test-plan.md) | Tests per roadmap PR, the eviction crash matrix, isolation tests |

Source references have the form `path:line @ 3ac4d0444` and were checked against that commit.
Claims that could not be checked are marked *unverified* and collected in
[section 10](#10-unverified-items).

---

## 1. Summary

A data node in a showcase deployment stopped merging trace data. Six parts had data files that
were empty or shorter than their own metadata said. Merges that read them panicked; the panic was
recovered as an untyped error, so the part was never attributed or quarantined and was selected
again on the next cycle. Each failed merge left its finished output directory behind, and the
leaked directories eventually exhausted inodes.

The same failure class exists in every model, in some cases worse: stream and measure crash the
process instead of wedging, and the node then crash-loops on the same input.

The design, in one list:

- **Startup fail-stop.** At open, every part of every model passes a deterministic, bounded
  structural check: each data file must be at least as long as the furthest extent that its own
  metadata references. A corrupt part stops the start with an exact report. Nothing is deleted at
  open, and the newest snapshot is authoritative: an unreadable newest snapshot stops the start
  instead of silently falling back to an older one.
- **Typed runtime failures.** Every read of a merge input is attributed to its part. Failures are
  classified as corruption, invariant violation, unattributed, or environmental, and each class has
  its own policy.
- **A failure-charged retry policy.** A deterministic failure is never retried automatically. An
  environmental failure backs off per failure class. Normal operations (merge, flush, finalize,
  query) run no failure-budget code at all.
- **Online eviction.** A confirmed corrupt part is removed from service on a running node through a
  DB-executed transaction that preserves every byte (hard links) before anything is removed.
  Structural corruption is authorized for eviction automatically, so a restart completes the
  eviction instead of failing.
- **A control API.** `PartHealthService` on the liaison, with `bydbctl part-health`, lists, verifies,
  releases and evicts parts. Destructive force eviction needs its own permission that no built-in
  role has.
- **An offline repair tool** (`banyand-repair`) for a node that is already down.
- **Level-triggered signals.** Gauges stay raised while a condition holds, and a page-level alert
  fires when a table stops merging.

![Architecture and data flow](images/architecture.png)

The diagram source is [`images/part-quarantine.drawio`](images/part-quarantine.drawio).

## 2. The incident

What was observed on the affected data node:

- **Six damaged parts.** Five trace core parts (`0x249`, `0x24a`, `0x24b`, `0x24c`, `0x24f`) each had
  one or two data files of 0 bytes (`shared.tm`; `debug.tm` and `duration.t`; `query.t`;
  `parent_id.tm`; `query.tm`) while their block metadata pointed into those files. One sidx part
  (`0x24e`, `parent_id.td`) was the same. All six were created within 45 seconds of each other and
  were in the live snapshot. The other 15,169 core parts and 2,723 sidx parts read cleanly.
- **Why the merges failed.** `seqReader.mustReadFull` returns silently on `io.EOF` without advancing
  its byte count (`banyand/trace/block_reader.go:64-75 @ 3ac4d0444`; stream, measure and sidx have
  the same code), so a read of an empty file was not an error. A later offset check panicked.
- **Why it wedged.** The lane worker recovers the panic into a plain error. Quarantine only matches
  a typed unreadable-part error, so the part was never attributed and was reselected forever
  (`banyand/trace/merger.go:603-620 @ 3ac4d0444`). Within about six minutes of the parts being
  created the recovered-panic counter was at 42; afterwards it grew by about 150,000 per hour.
- **Why it leaked.** Merges that included the sidx part completed the core output and then panicked
  in the sidx sub-merge. The core output cleanup ran only on the error branch, so each attempt left
  a directory behind: 12,515 identical orphan directories, about 150 per minute.
- **How it ended.** The orphans consumed inodes; a later "no space left on device" with free bytes
  available is consistent with inode exhaustion (an inference, not directly observed).

Two findings from the data shaped the design:

- **A whole-part size sum is not enough.** For four of the core parts, the sum of the counted file
  sizes differed from `metadata.json`'s `compressedSizeBytes` by exactly the missing bytes. For
  `0x249` it matched, because the bytes of the empty `shared.tm` had been written into another file
  of the same part (see below). Only a per-file check against the extents in the block metadata
  finds it.
- **Empty files are normal in healthy sidx parts.** An empty `.tf` or `keys.bin` is legal when
  nothing references it. "Empty" is not evidence; "shorter than a referenced extent" is.

**Probable cause.** The data node's receive writers wrote whole files into the wrong place. In
`0x249`, `timestamp_millis.t` is 307 bytes where its metadata expects 253, and its last 54 bytes
are a complete, valid copy of `shared.tm`. In the other parts every other file has exactly its
expected size, so the missing bytes were lost rather than misplaced inside the part. Files arrive
whole and in that order only on the sync receiver, which receives every `.t` file and then every
`.tm` file; the writers on the liaison interleave them per block.

The leading explanation is a pooled buffered file writer that has two owners. `seqWriter.Close`
returns its `bufio.Writer` to a shared pool and never clears the reference
(`pkg/fs/local_file_system.go:882-886 @ 3ac4d0444`), so a second `Close` returns the same buffer
again. Afterwards two writers share it: bytes meant for one file are flushed into the other, or a
reset discards them, and the victim file stays empty, is fsynced and reports no error. Scratch
tests reproduce both outcomes deterministically with the real receive writers. What is not
established is the code path that closed a writer twice at that moment: every writer holder
audited is guarded, and the node's logs for the window are gone. The defect itself is still on
`main`. The design therefore makes `Close` idempotent and verifies per-file byte counts on the
receiver (PRs 2 and 3), and treats the trigger as unverified ([section 10](#10-unverified-items)).

## 3. Goals and non-goals

Goals:

- A damaged part never wedges, storms or crashes background work, in any model.
- A damaged part is never served silently: a read that needs missing bytes returns an error.
- A node never starts with a known-corrupt part in service, and never deletes data at open.
- A corrupt part can be removed from a running node without a restart (zero downtime), and every
  removed byte is preserved until segment retention removes it.
- Retries are bounded by construction, and a correct operation pays nothing for the mechanism.
- Every condition is visible as a level (a gauge that stays raised), not as a rate.

Non-goals:

- Finding the code path that triggered the double ownership of a pooled writer (section 10). The
  design removes the defect it exposed and detects its effect either way.
- Repairing data in place. Salvage of the readable rows and peer repair from replicas are later
  work, outside the safety release.
- Rebuilding the native inverted index from parts (follow-up F1).
- A query-side warning about evicted ranges (follow-up F2; it would be a wire change).
- Rolling-upgrade support. 0.12 upgrades are whole-cluster.

## 4. Design decisions

### 4.1 Product decisions

| # | Decision |
|---|---|
| D1 | **Operators act through an API, never on files.** `PartHealthService` and `bydbctl part-health`; the DB is the only writer of its own files. |
| D2 | **Startup fail-stop.** A corrupt part at open stops the start with a precise report, exit code 3, a termination message and a FODC artifact. Transient I/O exits with code 4. Nothing is deleted at open. |
| D3 | **Online eviction is required** (zero downtime) for trace, stream and measure. An offline repair tool exists only for nodes that are already down. |
| D4 | **Salvage and peer repair** are separate, later work. |
| D5 | **Signals are level-triggered**: gauges stay above zero until the condition clears, with a bounded periodic re-log. |

### 4.2 Policy decisions

| Topic | Decision |
|---|---|
| Evidence record | Keep a DB-written `quarantine.json` per quarantined part. At startup the one recorded block is re-checked deterministically. |
| Salvaged tags | A tag dropped by salvage reads as null. No wire change. |
| Restart with known corruption | Failing to start on a known, unauthorized, non-structural quarantined part is accepted. Structural corruption is auto-authorized (below), so it does not block a restart. |
| Native index | Corruption is report-only for now. Runtime containment of native compaction is required. A rebuild from parts is follow-up F1. |
| Auto-authorization | Eviction is authorized automatically only for confirmed **structural** corruption: a data file shorter than an extent referenced by the part's own intact metadata. The authorization is durable before the hard-link copy, the copy exists before any removal, and the DB does not remove data online by itself; a restart or an operator `Evict` completes it. Everything else needs a human. |
| Force eviction | `ForceEvict` is a separate RPC with its own permission, `cluster:evict-force`, granted by no built-in role, and refused when RBAC is disabled. |
| Purge | There is no purge verb. Preserved bytes leave only by segment retention. |
| Query warning | None, and no wire change. Operators see affected ranges through alerts and `PartHealthService`. |
| Per-part I/O errors | An I/O error that reproduces on one part's extent, with a strict evidence bar, becomes a per-part **availability hold**, which bounded recovery probes release automatically. |
| Thresholds | Fixed constants with test hooks; no tuning flags. |
| Total merge failure | When every merge of a table fails, recovery is operator-only (Release or restart on a fixed build), with a page-level alert. |
| Blocked-set list | One list per table, keyed by attempt kind (hot, finalize, wave) and the sorted input IDs. |
| Overshoot | The number of failures already in flight when the first one lands is bounded by the lane count and accepted (36 on a 32-CPU node). |
| Empty cycles | An empty stream or measure merge cycle counts as a success for the breaker. |

### 4.3 Engineering decisions

- **The newest snapshot is authoritative.** Snapshots are written atomically
  (`banyand/trace/tstable.go:213-224 @ 3ac4d0444`), so an unreadable newest snapshot is real damage.
  Rolling back to an older snapshot is an explicit repair-tool operation that preserves every part.
- **Parts have a derived incarnation.** Part IDs are reused after the highest ID is removed and the
  node restarts. Every request, evidence record, intent and manifest is bound to a part incarnation
  derived from the part's inodes and metadata bytes, with no on-disk format change.
- **Failure state is published before inputs are unpinned**, so the same failed input set cannot be
  admitted twice.
- **Normal operations touch no failure-budget code.** Recovery work (probes, solo verifies,
  re-admissions) runs in a separate two-slot scheduler, which is a scheduling resource, not a
  budget.
- **No I/O under the merge pin lock.** Eviction admission pins under the lock, verifies outside it
  and revalidates under it.

## 5. Architecture

The mechanism has six parts. Each has its own document.

| Component | Where | Role |
|---|---|---|
| `partguard` | new `banyand/internal/partguard` | Attribution of reads to parts, typed evidence, classification, the recovery boundary (`Run`), the ownership scope and removal ledger, and the per-table failure state |
| `partcheck` | new `banyand/internal/partcheck` | The deterministic structural checker, shared by startup, runtime verification and the repair tool |
| Startup fail-stop | each model's table open | Snapshot authority, reconciliation of unfinished evictions, the structural check, typed exit codes |
| Eviction | each model's introducer and part wrappers | The eviction transaction, reclaim modes, restart reconciliation |
| `PartHealthService` | liaison, fanning out to data nodes over the bus | The operator API |
| `banyand-repair` | new `banyand/cmd/repair` | Offline scan, apply, reconcile, snapshot recovery |

The runtime path, from a failed attempt to a removed part:

![Runtime flow](images/runtime-flow.png)

The startup path:

![Startup fail-stop and repair](images/startup-failstop.png)

## 6. Failure classes in brief

| Class | Example | Policy |
|---|---|---|
| `CorruptConfirmed` | a short read where `stat` shows the file shorter than the extent; a decode error that a solo re-read of the same block reproduces | Quarantine. Readable data is still served; required reads return errors. Structural evidence is auto-authorized for eviction. |
| `CorruptSuspected` | a decode error not yet reproduced | One solo verify decides. |
| `Invariant` | an offset assertion with file sizes intact; a runtime error inside a read scope | The exact input set is never retried automatically; a part in 3 failed sets is held; 4 consecutive failures stop the table's merges (page). |
| `Unattributed` | a panic outside any read scope (writer, encoder) | As `Invariant`. |
| `Environmental` | ENOSPC, EDQUOT, EMFILE, ENOMEM, EIO not tied to one part | A per-class table hold with backoff (30 s up to 600 s), released by its own probe. |
| Part I/O availability | EIO that reproduces on one part's extent while a control read succeeds | A per-part hold, released automatically by bounded recovery probes. Never treated as corruption. |

Details, the bounds and the constants are in [Failure handling](failure-handling.md).

## 7. Per-model adoption

| Model | Startup check | Runtime policy | Online eviction | Notes |
|---|---|---|---|---|
| Trace core | L0-L3 per-file extents | lanes, dispatch and finalize under `partguard.Run` | yes, together with every sidx part of the same ID | Finalize gets its own breaker. Quarantined parts present `BoundsKnown=false` to the fragment guard, so no destructive sampling runs next to them. |
| Trace sidx | L0-L3 | inherits the trace lane | yes, in the same transaction as core | Membership is derived from the trace snapshot; `loadSidxMap` must receive the post-reconciliation loaded set. Sidx query workers move off `run.Go` to a plain-recover worker. |
| Stream | L0-L3 | the merge loop owns its failure state; error no longer spins, panic no longer crashes | yes | The shared element index keeps entries for evicted elements; queries resolve index hits against parts (unverified that this yields no row and no error). |
| Measure, including TopN | L0-L3 | as stream; TopN metadata validated at load | yes | A TopN result measure is an ordinary measure. |
| Native index (series index, stream element index) | already exact: size and document count are checked at open (`pkg/index/internal/nativeice/snapshot_segment.go:69 @ 3ac4d0444`) | compaction moves off `run.GoOrDie` (`pkg/index/native/owner.go:513 @ 3ac4d0444`) into a typed, bounded failure state | no (report-only) | Removing a native segment can drop the only copy of index documents. |
| Property | as native | as native; repair-tree reader fixes | no (report-only) | Gossip repair between replicas is not verified as a recovery path. |
| Lifecycle migration | — | refuses to migrate a part that is quarantined, held, has an evidence record, or is under an eviction intent; records a durable blocked state and never deletes a segment with a blocked shard | — | Lifecycle copies raw part files today, so same-size corruption would migrate. |

## 8. Compatibility

- **No change to any existing part or snapshot file format.** Incarnations are derived, not stored
  in parts.
- **Additive files and directories, written only by the DB**, each JSON record carrying
  `schemaVersion: 1`: `quarantine.json` in a part directory, `<shard>/evict/`,
  `failed-parts/evicted/`, `failed-parts/recovered-*/`, and `.trash/`. Extension-based part file
  discovery ignores the extra file, and sync does not ship it.
- **Additive API**: `PartHealthService` and its messages, one new RBAC permission that no built-in
  role is granted, additive `Inspect` fields.
- **Exit codes**: 3 for corrupt storage, 4 for transient I/O at open; everything else stays 1.
- **0.12 rules.** There is no rolling-upgrade negotiation, no compatibility shim, no kill-switch
  environment variable and no restart-only tuning flag. Every threshold is a constant with a test
  hook.

## 9. Risks

- **A checker bug is the only path to a false positive at open.** Mitigated by invariant tests over
  every writer path and by the repair tool re-scanning before it acts.
- **Auto-authorization depends on the same checker.** It never removes data online by itself, and
  reconciliation re-checks the evidence before completing an eviction at start.
- **Newest-snapshot authority trades availability for safety.** A node with a damaged newest
  snapshot stays down until an operator runs `snapshot-recover`.
- **Incarnation collision.** A different part with the same ID, the same inode numbers and a
  byte-identical metadata file would share an incarnation. `Evict` re-checks the evidence; for
  `ForceEvict` this residual is accepted.
- **Unverifiable parts.** A self-consistent part over a global safety cap fails the start like
  corruption. The caps are set well above any writer output.

## 10. Unverified items

1. Startup check cost on a production-sized tree (target: at most 30 s cold for about 15,000 core and
   3,000 sidx parts), including incarnation hashing and bounded decompression.
2. Whether the panic-diagnostics artifact sink accepts a non-panic record kind
   (`startup-integrity`).
3. Whether data-node `failed-parts` directories (including `evicted/` and `recovered-*/`) are removed
   with segment TTL on every retention path, and what the liaison does on group drop.
4. Merge-time deduplication of identical rows, and whether part import accepts parts overlapping
   existing ones (affects peer repair and recovery after `snapshot-recover`).
5. Property behaviour after a shard is moved aside, and whether gossip recovery restores it.
6. Whether a stream element-index hit for an evicted element returns no row and no error.
7. Whether the failed-parts handler's size-cap scan can be confined to its own entries without
   changing liaison behaviour.
8. The sidx `PrepareEvict`/`MarkEvicted` lock order relative to `snapshotPublicationMu`, and the
   stream and measure introducer lock chains (expected to mirror trace).
9. Whether a zerolog `Fatal` exit skips supervisor shutdown and artifact draining; the fail-stop path
   should exit through a returned error.
10. Helm chart probe settings (the chart is in a separate repository).
11. The I/O evidence gap (5 min) and the recovery-probe schedule against real transient storage
    behaviour, and the portability of the page-cache bypass for the control read.
12. What closed a pooled file writer twice (or wrote after `Close`) on the data node at the time of
    the incident. A double `Close` explains every observation; the trigger is not found. A scan of
    the node's other files modified in the window, or its logs at any level (`panicdiag`,
    `grpc.queue-sub`, "cannot close file", "Sync File error"), would settle it, and neither is
    available.
13. Whether a native index rebuild path exists (F1).
14. The writer-bound constants for sidx, stream and measure metadata blocks used by bounded
    decompression; trace is 128 KiB (`banyand/trace/trace.go:46 @ 3ac4d0444`).
15. Whether every runtime path that creates a file part (flush, merge, sync receive, import) goes
    through one open helper where the incarnation can be stamped.

## 11. Implementation roadmap

PR 1 is this document. Each later PR lands on `main` independently with its own tests; the
safety release is cut only when every gate below has merged.

| PR | Content | Guarantee it proves | Depends on |
|---|---|---|---|
| 1 | This design | — | — |
| 2 | `pkg/fs` `Close` made idempotent on `seqWriter` and `seqReader`, so a buffer is returned to the pool once; typed `IOError{Op, Path, Offset, Length, Errno}` panics; error-returning `RemoveAll`, `Close`, `GetFreeInodes`; `panicdiag.ReportRecovered`; typed startup errors mapped to exit codes 3 and 4; termination-message writer | a second `Close` leaves the pooled buffer with one owner; `errors.As` keeps offset and length; the supervisor survives `ReportRecovered`; exit codes mapped | — |
| 3 | EOF becomes a typed `ShortReadError` in the four sequential readers; the sync receiver checks the bytes it wrote for each file against the size the sender declares, and refuses to seal a part on a mismatch | A truncated input never yields a successful merge; a part whose file is short or oversize is not introduced | 2 |
| 4 | `partcheck`: per-model extent enumerators (L0-L3) with checked arithmetic, bounded decompression, count validation, allocation and work limits, cancellation; legit-empty rule; native adapter; findings with a `structural` flag and an `Unverifiable` class; report-all with an unknown remainder; the part incarnation helper | Zero findings on healthy fixtures from every writer; exact findings on the incident fixtures; overflow and compression-bomb fixtures stay within the memory bound | 2 |
| 5 | Startup fail-stop for every model; every open-time deletion removed; newest-snapshot authority with no fallback; orphans computed against the newest snapshot and moved to `.trash`; `%w` wrapping in `segment.initialize`; worker pool and finding cap; reopen cache; FODC artifact | Exact refusal, nothing deleted at open, transient errors distinct, rollback fixtures lose nothing | 2, 4 |
| 6 | Ownership `Scope` and removal ledger with backpressure | No fd, refcount or directory leak after injected panics | 2 |
| 7 | `partguard` classification and failure state: exclusion sets, strikes, atomic invariant streak, finalize streak, per-class environmental backoff, disk gate, I/O availability hold with recovery probes, recovery scheduler, hold cap, degraded states | Unit bounds on a fake clock; normal operations make zero failure-state and scheduler calls | 2 |
| 8 | Trace adoption: attribution before acquisition; `Run` in lanes, dispatch and finalize; publish-before-unpin; pin-time revalidation; quarantine and `backoffUntil` replaced; required-read errors in the trace query loader; sidx query workers off `run.Go` | No wedge, storm or crash; a deterministic failure never re-runs; queries fail instead of dropping data | 3, 6, 7 |
| 9, 10 | Stream and measure adoption: loop-owned failure state, mailbox, wake channel and probe timer, separate observed and success epochs, `Run` instead of a crash; TopN validation at load | No spin or crash loop; an idle table recovers without new writes | 3, 6, 7 |
| 11 | `banyand-repair` scan, apply, reconcile and snapshot-recover; packaging; operator docs | Read-only dry run; idempotent, crash-safe apply; refuses while the node runs; snapshot-recover loses nothing | 4 |
| 12 | Evidence record; `PartHealthService` List, Get, Verify and Release; `bydbctl part-health`; RBAC permission outside the built-in admin role | AuthZ including the built-in admin; idempotency; audit; stale incarnation or version refused | 7, 8 (and 5) |
| 13 | Signals: gauges, periodic re-log, `Inspect` fields, alert rules, FODC artifact kind | Gauges stay raised until clear; bounded re-log | 7, 8 |
| 14 | Native index and property containment: compaction under `Run` with a typed, bounded failure state; property repair-tree fixes | An injected compaction panic or error causes no crash and no retry storm | 7 |
| 15 | `.trash` sweep and drainer | Bounded restart time; `.trash` excluded from backups | — |
| 16 | Lifecycle blocked state | Known corruption, including same-size corruption, never migrates | 12 |
| 17 | Salvage (later) | Differential decode test | 11 |
| 18 | Peer repair (later) | Coverage equal to the peer's, no duplicates | 11 |
| 19 | Chaos and soak | The soak gates in the test plan | 5-16, 20 |
| 20 | Online eviction: admission, incarnation binding, completed-request index, reclaim mode, sidx `PrepareEvict`, `evictIntroduction`, intents and phases, automatic preservation with structural auto-authorization, reconciliation by authorization class, `Evict`, `ForceEvict`, `--authorize-only`, eviction gauges | **Hard gate:** the per-class crash matrix, race tests and deterministic isolation tests pass | 5, 6, 7, 8, 9, 10, 12, 13, 15 |

**Safety release.** PRs 2-16 and 20, with PR 19 (soak) as the final gate. Each is a release gate:

- PR 12, because without the evidence record non-structural corruption is forgotten on restart and
  holds cannot be cleared online;
- PR 13, because operator-only recovery after total merge failure is acceptable only with the page;
- PR 14, because native compaction otherwise keeps the crash and retry-storm behaviour;
- PR 16, because lifecycle would otherwise migrate known corruption to the next tier;
- PR 20, because zero downtime is a product requirement; PR 15 is required by it;
- PR 11, because fail-stop needs an offline recovery path. PR 5 has no technical dependency on
  PR 11, but shipping PR 5 without it is not allowed: an operator facing a fail-stopped node needs
  the tool. For the native index and property the tool is report-only, so their remedy is a peer
  rebuild of the node's data.

**Merge order:** 2, 3, 4, 6, 7, 8, 9 and 10, 5 together with 11, 12, 13, 14, 15, 16, 20, 19; later 17
and 18.

**Follow-ups:** F1, a native index rebuild from parts; F2, a query-side indication of evicted ranges
(a wire change that needs its own decision).
