# Online Eviction

Part of the [corrupt-part design](README.md). This document specifies how a damaged part is removed
from service on a running node with zero downtime, how every byte is preserved first, how a request
is bound to the part it was made for, and how an interrupted eviction is finished at restart.

---

## 1. Scope per model

| Model | Online eviction | Unit removed | Notes |
|---|---|---|---|
| Trace | yes | core `<shard>/<id>` plus every `<shard>/sidx/<rule>/<id>` that exists | Not every core part has sidx parts; the intent records the original membership. |
| Stream | yes | `<shard>/<id>` | The shared element index keeps entries for evicted elements; queries resolve index hits against parts (unverified that this yields no row and no error). |
| Measure, including TopN result measures | yes | `<shard>/<id>` | A TopN result measure is an ordinary measure part. |
| Native index, property | no: report-only, excluded from compaction, signals raised | — | A native segment is not a self-contained data unit; removing it can drop the only copy of index documents. Follow-up F1 investigates a rebuild from parts. |
| Liaison write-queue parts | no | — | The existing liaison failed-parts handler covers sync failures. |

## 2. Today's building blocks

- **Introductions persist first, then publish, then mark removed.** In trace `introduceMerged` and
  `introduceSync`: `persistSnapshot(next)`, then `commitSnapshotTransaction(txn)`, then `markRemoved`
  on the old snapshot and sidx `MarkRemoved`
  (`banyand/trace/introducer.go:528-534 @ 3ac4d0444`). `snapshot.remove` does not mark anything.
  Stream and measure have the same shape.
- **`persistSnapshot` takes no table lock** (`banyand/trace/flusher.go:293-300 @ 3ac4d0444`). The
  commit runs under `snapshotPublicationMu`, and `tst.Lock` is taken only for the pointer swap.
- **A coordinated core and sidx removal without replacement** exists only on the liaison
  (`introduceSync` with `sidx.PrepareSynced`).
- **The last reference deletes a marked part asynchronously**: trace `decRef` starts a goroutine that
  calls `MustRMAll` (`banyand/trace/part.go:358-361 @ 3ac4d0444`); sidx, stream and measure are
  similar.
- **Part IDs are reused.** On load, `curPartID` is the maximum loaded ID
  (`banyand/trace/tstable.go:135-137 @ 3ac4d0444`), and new IDs are
  `atomic.AddUint64(&tst.curPartID, 1)` (`banyand/trace/merger.go:937 @ 3ac4d0444`). If the highest
  ID is evicted and the node restarts, the next new part gets the same ID. `partMetadata.ID` is not
  serialized, so a part on disk carries no identity beyond its directory name.
- **Flush owns memory parts without `inFlightMu`.** The flusher writes memory parts and opens the file
  part without that lock (`banyand/trace/flusher.go:214-235 @ 3ac4d0444`), so a snapshot can contain
  parts that have no directory yet.

## 3. Admission

Admission is used by `Evict`, `ForceEvict`, `Evict --authorize-only` and the automatic preservation
step P. **No I/O is done under `inFlightMu`.**

| Step | Lock | What |
|---|---|---|
| **A1 pin** | `inFlightMu` (existing lock, map work only) | Look up the part in the current snapshot. **Reject memory parts** with `FailedPrecondition` "part not flushed yet; retry after flush": preservation needs files. Reject if the ID is already in `inFlight` (a merge or another eviction owns it). Otherwise insert the ID into `inFlight` (the same pin merges use), capture the incarnation stamped at open (section 4), and take a reference on the part wrapper. |
| **A2 verify** | none | A recovery operation under the recovery scheduler. Check the request's incarnation equals the captured one. Run the evidence check for the class: structural, the `partcheck` checker on this part; decode, decode the recorded block; part I/O, read the recorded extent. `ForceEvict` skips the evidence check but records the evidence state for the audit. |
| **A3 revalidate** | `inFlightMu` | The part is still in the current snapshot with the same wrapper and incarnation, and still pinned by this request. Otherwise unpin, drop the reference, and return `FailedPrecondition` or `ALREADY_EVICTED`. |
| **A4 intent** | none, pin held | Write the intent (section 6) with the incarnation and the authorization class. The pin is held until E4 completes or the intent is abandoned. |

A file part is immutable, so flush never races preservation.

**Preconditions** (evaluated in A1-A3):

1. The part is a file part in the current snapshot, or an intent for the same (ID, incarnation)
   exists. Otherwise: `ALREADY_EVICTED` when the completed-request index has the (ID, incarnation),
   `FailedPrecondition` when the ID exists with another incarnation, else `NotFound`.
2. **`Evict`:** the part is quarantined as `CORRUPT_CONFIRMED`, or under the I/O availability hold with
   a fresh R1 and R3, and the evidence reproduces now. If it does not: `FailedPrecondition` with
   "evidence not reproduced; use Release, or ForceEvict". Invariant-held, unattributed and suspected
   parts always need `ForceEvict`.
3. **`ForceEvict`** (`cluster:evict-force`, RBAC enabled): any file part in the snapshot, including a
   healthy one. `reason` and the incarnation are required. Preservation is never bypassed.
4. The table is not closing. A segment reference is held for the whole call, so idle close cannot run.
5. Preservation adds directory entries, not file inodes, so free-inode headroom is not a precondition.

**Results:** `ACCEPTED` (phase `PRESERVING`, asynchronous); `IN_PROGRESS` with the current phase when
an intent for the same (ID, incarnation) exists; `ALREADY_EVICTED` with the preserved path;
`AUTHORIZED` for `authorize_only` (the DB evicts at the next start if nobody evicts earlier). With
`wait=true` the call blocks until `DONE` or its deadline, and returns `IN_PROGRESS` at the deadline.

**In-flight queries.** Eviction never waits for or cancels queries. A query that acquired the
snapshot before the removal commit keeps its references and reads the original files, which cannot
disappear before the last reference. It can still hit the damaged block and get the required-read
error. A query that starts after the commit does not see the part, so its rows are absent; operators
see the affected range through alerts and `PartHealthService` (`time_min`, `time_max`, `rows`).

## 4. Part incarnation

**Definition.**

```
incarnation = hex(SHA-256( "bydb-part-inc/1" ‖ model ‖ shard path ‖ partID
                           ‖ st_dev ‖ st_ino(part dir) ‖ st_ino(metadata file)
                           ‖ SHA-256(bytes of metadata.json or manifest.json) ))[:32]
```

- **Derived, not stored.** The metadata file is already read when a file part is opened, and the
  startup check already `stat`s every file, so the cost is one hash of a small file. Runtime-created
  parts compute it when their file part is opened. No part file changes, so there is no format break.
- **Stamped in memory** on the part wrapper at open, for core and for each sidx part.
- **Persisted** only in this feature's control files: evidence records, eviction intents, eviction
  manifests, repair manifests and the completed-request index.
- **A reused ID differs.** A new part with the same ID is a new directory with new files, so new inode
  numbers and almost always a different metadata hash. The only collision is a filesystem reusing both
  inode numbers and a byte-identical metadata file for a different part; `Evict` re-checks the
  evidence, and for `ForceEvict` the residual is accepted.
- **Restore from backup** creates new inodes, so every old request, intent and record against a
  restored part fails closed.
- **Hard-link preservation keeps the inodes**, so the preserved copy has the same incarnation as the
  evicted part. That is how reconciliation proves the copy is the part the intent named.

| Object | Carries | Checked before acting |
|---|---|---|
| `Evict`, `ForceEvict`, `Verify`, `Release(part)` | the target incarnation | equals the live part's at A1 and A3 |
| `Release(fingerprint)` | each member's incarnation | every member matches |
| Evidence record | `incarnation` | matches at start, else ignored |
| Eviction intent | one incarnation per component | a mismatch voids the intent (section 7) |
| Eviction manifest | `incarnation`, request ID, principal, authorization | the preserved copy's recomputed incarnation equals it |
| Completed-request index | (request ID, part ID, incarnation) → result | rebuilt at start from every valid manifest |

Replay outcomes: replaying a completed `ForceEvict` after a restart, when the ID now names a new part,
returns `ALREADY_EVICTED` from the index and leaves the new part alone; a new request with a stale
incarnation gets `FailedPrecondition`; a request that completed before a restart (which loses the
in-memory request cache) is answered from the index.

## 5. Remove and preserve

1. **Reclaim mode** on every part wrapper (trace, sidx, stream, measure): `delete` or `keep`. The
   existing `markRemoved` keeps `delete`. A new `markEvicted(ids)` (sidx `MarkEvicted`) sets the part
   removable with `keep`. With `keep`, last-reference cleanup closes the files and puts the directory
   on the removal ledger as an unlink of source names only; the ledger asserts the preserved copy is
   complete first.
2. **Sidx `PrepareEvict(ids)`** returns the removal transition, next to `PrepareSynced` in the sidx
   interface. `MarkEvicted` is applied after publication, mirroring `MarkRemoved`.
3. **`evictIntroduction{ids, applied}`** is a new introduction kind in both introducer loops for
   trace, stream and measure. It is not `introduceMerged`, which appends a new part. Order, as in
   `introduceSync`: the trace removal transition plus one `PrepareEvict` per sidx instance;
   `persistSnapshot(next)`; `commitSnapshotTransaction`; `markEvicted` and sidx `MarkEvicted`.
4. **Single commit point.** The trace snapshot is persisted before publication and sidx membership is
   derived from it at load, so the persisted trace snapshot is the one durable commit point for core
   and sidx.

## 6. The transaction

The intent is `<shard>/evict/<id>.<nonce>.json`, written with `WriteAtomic` and a parent fsync:

```
{schemaVersion: 1, kind: evict|preserve-only, phase, nonce, id, model,
 components: [{name: "core"|"sidx/<rule>", rel, incarnation, files: [{rel, size}]}],
 preserved: "failed-parts/evicted/<id>.<nonce>",
 auth: {kind: auto_structural|operator_evidence|operator_force|operator_authorize_only|none,
        evidenceClass: structural|decode|part_io|none, principal, requestID, reason, at},
 evidence: {...},
 snapshotEpochBefore, snapshotEpochAfter?}
```

| Step | Action | Phase after |
|---|---|---|
| **P** (automatic, at runtime quarantine) | A1-A4, then E3, with no operator. Structural `CorruptConfirmed`: `kind=evict`, `auth.kind=auto_structural`. Non-structural: `kind=preserve-only`, `auth.kind=none`. The pin is then released; quarantine keeps the part excluded. | `PRESERVED` |
| **E1** | A1-A3. Take a segment reference. | — |
| **E2** | Write the intent with each component's incarnation and file list. A P intent for the same incarnation is upgraded in place (`kind=evict`, `auth` from this request). | `PRESERVING` |
| **E3** | Hard-link every file into `failed-parts/evicted/<id>.<nonce>/{core,sidx-<rule>}/`; fsync; re-list and compare names and sizes; recompute each preserved component's incarnation; write `eviction.json`. Skipped if P already preserved. | `PRESERVED` |
| **E4** | Submit `evictIntroduction` holding no lock. The introducer persists the snapshot, commits and marks evicted. Record the new epoch. Release the pin. | `REMOVED` |
| **E5** | On the last reference, the ledger unlinks the source directories. The hard links keep the inodes. | — |
| **E6** | Delete the evidence record and the intent. The state becomes `EVICTED`, the completed-request index gets the entry, signals are raised. | `DONE` |

- `failed-parts` is inside the shard directory, so links never cross filesystems; EXDEV aborts at E3.
- The only unlinks are E5 (already preserved) and the cleanup of a partial `PRESERVING` copy, whose
  source still exists.
- Writing the authorization before the hard links is safe: nothing is removed before `PRESERVED`, and
  a crash in `PRESERVING` redoes E3.
- **Auto-authorized evictions are not executed online automatically.** The part keeps serving its
  readable blocks until an operator runs `Evict` (which skips E3) or the node restarts
  (reconciliation completes E4-E6). Removing data from a running node stays a human action, and the
  restart trap is closed.

### 6.1 Retention, backups and the size cap

- Preserved evictions live in `failed-parts/evicted/`. The failed-parts handler's size-cap eviction
  must skip that subtree; today it evicts the oldest entry under its root.
- Hard links consume no data blocks, so eviction proceeds on a full volume. Preserved bytes are
  reported in `merge_preserved_bytes`.
- Segment retention removes the whole segment directory, including preserved evictions. That is
  retention, not eviction, and is documented; operators who need the bytes longer copy them out using
  the preserved path from `Get`.
- Backups exclude `failed-parts`, so preserved evictions are not backed up. The eviction result and the
  docs say so.

## 7. Restart reconciliation

Reconciliation runs in each model's table open, after the newest snapshot is read (it must be
readable) and before the structural check, before orphan handling and before the `.trash` sweep. Each
intent is first validated ([schemas](startup-and-repair.md#7-persisted-control-state-schemas)); an
invalid intent fails the start.

**Step 1: incarnation gate (all classes).** For each component, compute the live incarnation (if the
directory exists) and the preserved copy's (if complete). If the live directory exists and its
incarnation differs from the intent's, the intent belongs to an earlier part with this ID: **void
it**. Keep the live part and any preserved copy, move the intent to
`failed-parts/evicted/<id>.<nonce>/intent.voided.json`, log an error, raise `part_evict_voided`. Never
act on the new part.

**Step 2: phase.**

| Phase | Source directories | Preserved copy | Action |
|---|---|---|---|
| `PRESERVING`, any class | present | partial or absent | Remove the partial copy, redo E3, continue as `PRESERVED`. The authorization is already durable. |
| `PRESERVED` or later, ID absent from the newest snapshot | present or absent | complete | A crash after the E4 persist and before the phase write. Treat as `REMOVED`. |
| `REMOVED` | present or absent | complete | Unlink the sources if present, then E6. |
| any | absent while the ID is still in the snapshot | incomplete or absent | **Fail the start** (exit 3), "eviction <nonce> lost bytes". Keep the intent. |
| `PRESERVED`, ID in the newest snapshot | present | complete | Step 3. |

**Step 3: `PRESERVED` with the ID still live, by authorization class.**

| `auth.kind` / evidence class | Re-check at start | Reproduces | Does not reproduce |
|---|---|---|---|
| `auto_structural` / structural | `partcheck` on the part | E4 at load (persist a snapshot without the ID), then E5 and E6 | Part stays live (repaired externally); intent removed; copy kept; warning |
| `operator_evidence` / structural | as above | as above | as above |
| `operator_evidence` / decode | decode the recorded block (file, offset, length, block index) | complete E4-E6 | Part stays live; intent removed; copy kept; warning |
| `operator_evidence` / part I/O | none: an I/O fault is not reproducible by a read at start, and the operator decided on this incarnation | complete E4-E6 | — |
| `operator_force` / any | none: an explicit human decision bound to this incarnation | complete E4-E6 | — |
| `operator_authorize_only` | the check for its evidence class; part I/O and none complete without a check | complete | Part stays live; intent removed; copy kept; warning |
| `none` (`kind=preserve-only`) | none here | The part stays live; the structural check and the evidence record decide, and known unauthorized corruption fails the start | — |

**Sidx membership at load.** Today `loadSidxMap` receives the IDs read from the snapshot file. It
must receive the post-reconciliation loaded set. Sidx parts outside that set go to `.trash`. A core ID
in the snapshot with no directory is a fail-stop unless an intent covers it. Reconciliation and its
tests compare against the components the intent lists, so a part that never had a sidx part for some
rule is not "missing" one.

## 8. The restart trap

A corrupt part present at startup stops the start, while a part found corrupt at runtime is
quarantined and evictable online. The trap is a node that runs with a quarantined, not-yet-evicted
part and then restarts for an unrelated reason. It is closed by evidence type:

1. **Structural `CorruptConfirmed` is auto-authorized.** When runtime classification produces it from
   a short read, the table runs admission: A1 pin and capture the incarnation; A2 the full `partcheck`
   (L0-L3) on that part alone, outside locks, under the recovery scheduler; A3 revalidate. Only if the
   checker reports an RE violation and the metadata parsed cleanly does the failure handler, with the
   pin held and outside all locks, (1) write the intent with `auth.kind=auto_structural` and the
   incarnation, (2) hard-link the files, (3) write the evidence record. Any other outcome is not
   auto-authorized. At restart, reconciliation checks the incarnation, re-runs the checker and, if the
   finding matches, completes E4-E6; the start succeeds, an error line says "evicted at startup
   (auto-authorized structural corruption)", and the eviction appears in `List` with principal
   `system:auto-structural`. A crash between detection and the intent write leaves no intent; the
   next start fails as unknown, and the repair tool handles it. The window is one atomic write.
2. **Non-structural `CorruptConfirmed`, part I/O holds and invariant holds need a human.**
   Non-structural corruption gets an evidence record and a preserve-only copy; a restart fails with
   "known since T". The operator evicts online beforehand, pre-authorizes with `--authorize-only`, or
   runs `banyand-repair apply` after the failure. Part I/O and invariant holds never block a start; an
   operator `Evict` of a part under the I/O hold completes at restart without a re-read, bound to the
   incarnation.
3. **Alerting.** `RestartTrapExposed` (critical) fires while any part is quarantined without a
   `kind=evict` intent.

There is no startup flag to skip corrupt parts: it would be restart-only configuration, and it would
also apply to unknown corruption, which must stop the node.

## 9. Merge, flush and eviction isolation

**Lock order.**

| Step | Locks and channels |
|---|---|
| A1, A3 | `inFlightMu` only, for map work: pin, incarnation capture, revalidation. No I/O. Exclusion sets are read under the same lock. Consistent with merge dispatch, which also takes `inFlightMu` alone (`banyand/trace/merger.go:483-511 @ 3ac4d0444`). |
| A2, E2, E3 | No lock. A2 holds a recovery-scheduler slot. |
| E4 | A blocking send on the introducer channel with no lock held. The introducer is the single goroutine serving flush and merge introductions. Inside it: `persistSnapshot` with no table lock, then `snapshotPublicationMu`, the transaction lock and `tst.Lock` for the pointer swap only, the same chain as `introduceSync` and `introduceMerged`. |
| E5 | The removal ledger goroutine; no table lock. |

- The introducer never takes `inFlightMu`, which is used only by merge dispatch, the lane workers,
  finalize and the handoff controller.
- The flusher does not take `inFlightMu`, and lane workers release it before waiting on `applied`.
- The snapshot write happens outside `tst.Lock`, so readers are not blocked by eviction I/O.

**Hard rule:** eviction never holds `inFlightMu` or `FailState.mu` across any I/O or the E4 send.

**Flush latency.** One eviction adds one introduction (persist and commit) to the introducer queue,
the same cost as one merge.

Unverified: the sidx `PrepareEvict` lock order relative to `snapshotPublicationMu` (it mirrors
`PrepareSynced`), and the stream and measure introducer lock chains (expected to mirror trace).

The required isolation tests are in the [test plan](test-plan.md#7-online-eviction-pr-20-hard-gate).
