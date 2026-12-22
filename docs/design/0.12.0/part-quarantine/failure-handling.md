# Failure Handling: Classification and the Failure-Charged Retry Policy

Part of the [corrupt-part design](README.md). This document specifies how background work reacts
when an attempt fails: how the failure is attributed and classified, what is recorded, and why the
number of failed attempts is bounded by construction.

An **attempt** is one merge or finalize execution over an input set S. Its **fingerprint** F is the
sorted input part IDs plus the **attempt kind** (hot, finalize or wave). Cancellations (`errClosed`,
a cancelled context) are not failures.

---

## 1. Today's behaviour

Retry is implicit in every model: nothing records that an exact input set already failed, so every
new selection cycle can pick the same inputs again.

- **Trace hot merges.**
  - A merge cycle is triggered on every flush epoch and on outcome notifications, and each cycle
    reselects from the current snapshot.
  - `recordOutcome(false)` doubles a table-wide delay from 1 s up to 60 s, and **any successful merge
    resets it** (`banyand/trace/merge_control.go:104-119 @ 3ac4d0444`). A failing set next to healthy
    merges is therefore retried at about flush cadence.
  - The lane worker recovers a panic into a plain error, and quarantine only counts a typed
    unreadable-part error after 3 consecutive failures. Logic panics are retried indefinitely.
  - The lane worker unpins the inputs and notifies the dispatcher **before** it records the failure
    (`banyand/trace/merger.go:603-620 @ 3ac4d0444`, `releaseDispatchRequest` at `:641-651`).
- **Trace finalize** is fail-open: the scanner retries on the next tick, every 10 minutes.
- **Stream and measure.**
  - An error returns from the merge loop's closure before the flush watcher is re-armed
    (`banyand/stream/merger.go:77-84 @ 3ac4d0444`), and the old channel is already closed, so the
    loop retries at CPU speed.
  - A panic crashes the process, because the merge loop runs under `run.GoOrDie`
    (`banyand/stream/tstable.go:143 @ 3ac4d0444`, `banyand/measure/tstable.go:265 @ 3ac4d0444`).
- **Native index compaction** runs under `run.GoOrDie` (`pkg/index/native/owner.go:513 @ 3ac4d0444`);
  a `Compact` error breaks out silently and is retried on the next wake (`:546`).

This design bounds the existing behaviour; it does not introduce retries.

## 2. Attribution and typed evidence

All of this lives in a new package, `banyand/internal/partguard`, built on `pkg/panicdiag` and
`pkg/run`.

**Identity captured before acquisition.** Each merge input iterator gets an immutable
`Ref{Component, Path, ID}` set first in its init, before any reader is acquired. Every read entry
point begins with `defer partguard.Attribute(ref)`.

**Typed evidence at the source.** The must-helpers raise typed values instead of messages:

| Source | Panic value |
|---|---|
| a sequential read hits EOF or a short read | `*partguard.ShortReadError{Path, Offset, Want, Got}` |
| decompression or decode failure | `*partguard.DecodeError{Path, Offset, Err}` |
| offset or alignment assertions | `*partguard.InvariantError{...}` |
| filesystem I/O | `*fs.IOError{Op, Path, Offset, Length, Errno}` with `Unwrap` |

`Attribute` wraps any of these, or an untyped runtime panic, as
`*partguard.Failure{Ref, Class, Cause, Stack}`; the innermost failure wins. Returned errors are
wrapped the same way. Output-side panics (writers, encoders, metadata writes) are deliberately left
unattributed: ENOSPC, EIO or a logic bug must never quarantine a healthy input.

Today `pkg/fs` logs the path and byte counts and panics with a message; the offset is not kept
(`pkg/fs/file_system.go:360-368 @ 3ac4d0444`). Without the offset and length the per-part I/O class
(section 6) cannot be entered.

**Recovery boundary.**

```go
// Run executes one attempt. Panics inside attempt-private code become *Failure errors.
// Panics from publication, introducer, snapshot persistence or registry code are re-raised.
func Run(ctx context.Context, component string, scope *Scope, fn func(*Scope) error) error
```

Recovered panics are reported through a new `panicdiag.ReportRecovered`, which emits the counter,
log and a rate-limited artifact and does **not** abort the supervisor. Fail-stop is kept where
continuing is unsafe: once publication has begun, a panic still crashes the process.

**Ownership scope.** Every resource an attempt acquires (pooled iterators, readers, writers, the
decoder, the output directory) is registered with the attempt's `Scope` at acquisition. On success
resources return to their pools; on failure files are closed with error-returning `Close`, pooled
objects are dropped rather than returned, and output paths are removed with an error-returning
`RemoveAll`. Each entry runs in its own `recover`. In trace, the core output and every sidx output
are registered **before** the sidx sub-merge, which closes the hole that leaked directories in the
incident.

**Removal ledger.** A failed removal goes onto the table's ledger. At 1,024 entries the table stops
admitting merge and finalize attempts until the ledger drains, so no new orphans can appear. Ledger
entries are never in a persisted snapshot, so after a crash the startup sweep removes them.

## 3. Classification

| Class | Example | Policy |
|---|---|---|
| `CorruptConfirmed` | `ShortReadError` where `stat` shows the file shorter than `Offset+Want`; a `DecodeError` reproduced by a solo verify of the same block | Quarantine immediately (section 4) |
| `CorruptSuspected` | a `DecodeError` not yet reproduced | One solo verify decides |
| `Invariant` | an offset assertion with file sizes intact; a runtime error inside a read scope | Exact-set hold, no retry (section 7) |
| `Unattributed` | a panic outside any read scope | As `Invariant` |
| `Environmental` | ENOSPC, EDQUOT, EMFILE, ENFILE, ENOMEM; EIO not tied to one part | Per-class table hold (section 5) |
| Part I/O | EIO with an extent that reproduces on one part (section 6) | Per-part availability hold |

## 4. What the node does on runtime corruption

1. **Quarantine.** The part is excluded from merge, finalize and verify. The trace fragment guard
   sees `BoundsKnown=false` for it, so finalize is bypassed and hot merges run unfiltered: no
   destructive sampling runs next to a damaged part.
2. **Keep serving.** Readable blocks are served. A read that needs the damaged bytes returns a
   query error. In trace, the query loader (`banyand/trace/query.go:734-788 @ 3ac4d0444`) today
   recovers a panic per cursor and logs it, and silently drops a cursor whose `loadData` returns
   `false`; both become typed errors that fail the query. Sidx query workers move off `run.Go`,
   whose recovery aborts the supervisor, to a plain-recover worker that returns errors.
3. **Structural evidence** (a file shorter than an extent its intact metadata references, re-checked
   by `partcheck` on the part alone): the eviction admission protocol runs, the eviction intent is
   written with `auth.kind=auto_structural`, the files are hard-linked into
   `failed-parts/evicted/`, and the evidence record is written. See [Online eviction](eviction.md).
4. **Non-structural evidence** (a reproduced decode error): the evidence record and a
   preserve-only copy are written, with no authorization. A human decides.
5. **Signals** are raised and stay raised ([Control API and signals](api-and-signals.md)).

## 5. Principle: normal operations touch no failure-budget code

Definitions:

- **Normal operations** are hot merges, finalize rounds, flushes, queries, and first attempts of any
  kind.
- **Recovery operations** exist only because a failure was recorded or an operator asked: solo
  verifies, I/O recovery probes, environmental probes, attempts re-admitted by Release, API
  `Verify`, and the evidence checks of eviction admission.
- **Failure budget** is the table's failure state (section 8): forbidden sets, strikes, holds,
  breakers and environmental holds. Only the failure handler charges it, and only hold management
  (probe outcomes, Release, restart) clears it.
- **Recovery scheduler** is a per node-and-model pool of 2 slots that recovery operations run in. It
  is a scheduling resource, not a budget: nothing is charged or refunded, its occupancy does not
  depend on outcomes, and it keeps recovery I/O from crowding out normal work.

Contract:

1. A normal operation never calls the recovery scheduler and, on success, never calls any
   failure-state method.
2. A recovery operation acquires a slot when the hold path starts it and releases it when done,
   whatever the outcome. The outcome goes back to the hold path: a reproduced failure is recorded
   through the failure handler; a success clears the hold, which is hold management and charges
   nothing.
3. The admission step of eviction itself does not take a slot; its evidence check does.

| Normal path | Code that runs after a success today | Change |
|---|---|---|
| Trace hot merge | `recordOutcome(true)`: resets `consecutiveFailures`, clears `backoffUntil`, notifies, under the existing `mc.mu` | The `backoffUntil` store is removed. Nothing is added. |
| Trace finalize | returns after `finalizeGenCached.Store(gNext)` (`banyand/trace/finalizer.go:227 @ 3ac4d0444`) | None |
| Stream, measure | the loop-local success epoch | None |
| Flush, query | — | None |

At dispatch the exclusion sets are read under the existing `inFlightMu`, at the pin step that already
holds it (`banyand/trace/merger.go:483-511 @ 3ac4d0444`). When no failure has been recorded the
cost is one boolean read under a lock already held. No lock is added.

## 6. Environmental failures

- **Classes:** `space` (ENOSPC, EDQUOT, inode exhaustion seen by the disk gate), `fd` (EMFILE,
  ENFILE), `mem` (ENOMEM), `io` (EIO not attributed to one part's extent).
- **Hold.** The first failure of class K sets `env[K]`. Probe steps are 30, 60, 120, 240 and 480 s,
  then 600 s. While any class is held, the table admits only the due probe, under the recovery
  scheduler.
- **Unrelated successes do not clear it.** Today a success elsewhere clears the backoff. Now only
  the class's own probe can.
- **Wakeups.** Trace arms a `time.AfterFunc` that triggers the existing merge trigger. Stream and
  measure use the loop's timer (section 9). Timers stop on table close.
- **Clearing.** For `space`, when the disk gate sees free bytes and inodes above its thresholds, the
  probe runs immediately. A successful probe deletes the hold; a failure of the same class advances
  the step; a failure of another class adds that class.
- **Disk gate.** An attempt is skipped (not failed) while free inodes are below
  max(1 % of total, 64 × the expected output files) or free bytes are below the expected output.
- `degraded(env)` starts after 1 hour of hold; probes continue at the 600 s cap.

### 6.1 Per-part I/O availability hold

This is an **availability hold**: "this part's file is not readable at a specific extent right now".
It is not a corruption claim. It keeps one unreadable file from freezing the table's environmental
hold while staying reversible.

1. An EIO with a part-scoped `IOError` puts the table into the `io` hold, and the hold path queues an
   **R1 verify**: a read of exactly the recorded file, offset and length, under the recovery
   scheduler.
2. Evidence bar, all of which must hold:
   - **R1.** The verify reproduces EIO on the same file, inode and extent.
   - **R2.** A second verify at least 5 minutes later reproduces it.
   - **R3.** A control read of the same length from a different part on the same filesystem,
     bypassing the page cache, succeeds. This is corroboration that the fault is localized, not
     proof that storage is healthy.
   - **R4.** At most 2 parts of the table are in R1-R3 at once.
3. All hold: the part gets `PartIOHeld` and the table's `io` hold is released. R4 fails: it stays a
   table hold. R1, R2 or R3 fails: no part hold.
4. **Bounded recovery probes.** While held, the hold path re-reads the recorded extent at 10 min,
   30 min and 1 h, then every 6 h, at most 8 times a day. A successful probe releases the hold
   automatically (audited as `system:io-recovered`).
5. The hold never produces an evidence record or an automatic eviction, and never blocks a start.
   An operator `Evict` is allowed and is bound to the part incarnation.

A transient error fails R2, a device-wide error fails R3 or R4, and a prolonged localized error that
later heals is released by the probes within 6 hours of healing.

## 7. Invariant and unattributed failures: no automatic retry

- **Exact-set hold.** On the first failure, (kind, F) goes into `forbidden`, with no timer. It is
  published before the inputs are unpinned (section 8). It clears only through an API Release that
  names that fingerprint, which re-admits exactly one attempt, or through a restart.
- **Strikes.** Every member of F gets a strike; a part with 3 strikes is held. In-flight sets are
  disjoint.
- **Solo verify** of each member, once, under the recovery scheduler: a reproduced corruption class
  becomes `CorruptConfirmed`; a reproduced `Invariant` holds the part; a pass leaves F forbidden and
  lets the member merge in other windows.
- Holds are not persisted: a restart clears them, and each previously forbidden set fails at most once
  more. Invariant holds never write evidence and never cause a fail-stop.

## 8. Failure state and publication order

`partguard.Run` has one hook, `onFailure(class, target, typedErr)`, called only from its failure
branch.

| Model | Exclusion sets (`forbidden`, `held`, `quarantined`) | Other state (strikes, environmental holds, I/O evidence, schedules) |
|---|---|---|
| Trace | guarded by the existing `inFlightMu` and read at pin time | `FailState.mu`, taken only by the failure handler and the hold path; lock order `inFlightMu` before `FailState.mu` |
| Stream, measure | owned by the sequential merge-loop goroutine | the same goroutine; API calls post to a mailbox (section 9) |

**Publish before unpin.** The trace failure arm does both in one `inFlightMu` critical section
(`releaseDispatchRequestAfterFailure`): insert (kind, F) into `forbidden` and apply strikes and holds;
delete the `inFlight` entries; then, after the lock, drop the references and notify. A dispatcher
that pins afterwards sees the exclusion. The success arm keeps the existing `releaseDispatchRequest`
unchanged.

**Pin-time revalidation.** At the pin step, under the existing `inFlightMu`, the dispatcher and
finalize check `forbidden` (only when any failure was recorded), `held` and `quarantined`. A hit
abandons the window, as the existing in-flight conflict path does.

```go
type FailState struct {
    active      bool                              // read under inFlightMu
    version     uint64                            // exposed for Release.expected_state_version
    forbidden   map[fpKey]FpHold                  // (kind, sorted IDs); under inFlightMu
    held        map[uint64]HoldReason             // under inFlightMu
    strikes     map[uint64]uint8                  // FailState.mu
    ioEvidence  map[partInc]IOEvidence            // FailState.mu
    env         map[envClass]EnvHold              // FailState.mu
    finalize    struct{ count int; lastGen uint64 } // finalize scanner goroutine only
}
```

## 9. Breakers

**Trace hot merges.** The existing `mergeLoopControl.consecutiveFailures` becomes the invariant
streak. A new `recordInvariantFailure() (streak int)` increments it and returns the new value in one
`mc.mu` critical section, and the trip decision (streak ≥ 4) uses that returned value. The existing
success reset in `recordOutcome(true)` is kept. Environmental, corruption and I/O failures call a
`recordOtherFailure()` that notifies and neither increments nor resets the streak. Concurrent workers
are serialized by `mc.mu`, so every invariant failure sees a distinct value and no reset can be
invented.

**Trace finalize.** Finalize runs sequentially per table from the scanner and never touches
`consecutiveFailures`. Its streak is owned by the scanner goroutine: on a classified invariant
failure, if `finalizeGenCached` differs from the recorded generation, a round succeeded in between
(the generation is stored only on success), so the count restarts at 1; otherwise it increments. At 4,
finalize stops for that table (`degraded(invariant, kind=finalize)`); hot merges continue.

**Stream and measure.** The loop is sequential, so the streak is a loop-local counter: an invariant
failure increments it; any non-failing cycle, including an empty one, resets it.

- The **success epoch** (today's `epoch`, `banyand/stream/merger.go:81 @ 3ac4d0444`) advances only on
  a successful or empty cycle.
- A new **observed epoch** is set on every wake and used to re-arm the flush watcher on both arms.
  This also removes the error hot loop.
- The loop's `select` gains a buffered `wake` channel, signalled by the API mailbox (Release,
  Verify, eviction admission), and a probe timer channel that is non-nil only while a probe is
  scheduled. On close, the loop stops the timer, drains the mailbox and answers pending calls with
  `Unavailable`. The idle `select` waits on two more channels; no lock or atomic is added to merge or
  flush code.

## 10. Degraded states and the cap

| State | Enter | Probe | Exit |
|---|---|---|---|
| `envHold{class}` | first failure of the class | per-class schedule | probe success |
| `degraded(env)` | an environmental hold older than 1 h | 600 s cap, or immediately on gate recovery | probe success |
| `degraded(invariant, kind)` | hot streak ≥ 4; finalize streak ≥ 4; 256 forbidden sets; or 256 held parts | none | table Release (one attempt, with the expected state version) or restart |

No hold is ever dropped; memory is bounded by the cap. When every merge of a table fails, recovery is
operator-only and the page-level alert fires. A node-level alert fires when 2 or more tables are
degraded.

## 11. Bounds

**Overshoot.** When the first failure lands, these attempts may already be pinned:

| Source | Count |
|---|---|
| fast lane workers running | F |
| fast channel buffer | F (`banyand/trace/merger.go:347 @ 3ac4d0444`) |
| slow lane worker running | 1 |
| slow channel buffer | 1 (`:348`) |
| the dispatcher's own pinned request, blocked on the channel send | 1 (pin at `:509`, send at `:545`) |
| finalize | 1 |

So **W = 2F + 4** with F = max(1, CPUs/2): 36 on a 32-CPU node. Stream and measure: W = 1. In-flight
sets are disjoint and exclusions are published before unpin, so the same (kind, F) is never
re-admitted, even inside the overshoot.

**Structural bounds:**

- Each (kind, F) fails at most once per process lifetime, plus once per Release.
- At most 3 failed sets per part, plus once per Release. A part under the I/O hold gets at most 8
  recovery probes a day.
- Hot invariant failures with no success in between: at most 4 + (W - 1), which is 39 on a 32-CPU
  node (4 for stream and measure).
- Finalize: at most 4 consecutive invariant failures.
- Environmental: at most W at onset (36), then at most one probe failure per class per expiry.
- Node: at most 2 concurrent recovery operations per model.

**Conditional progress.** If a candidate window exists that is not forbidden and contains no
quarantined or held part, and the table is neither held nor degraded, a cycle dispatches it.

## 12. Constants

Fixed values with test hooks only; none is a flag.

| Constant | Value | Reason |
|---|---|---|
| Strikes | 3 | Today's quarantine threshold |
| Breaker | 4 | Must exceed strikes |
| Environmental backoff | 30 s to 600 s | Near today's 60 s cap; the cap equals the finalize cadence |
| I/O R2 gap | 5 min | Longer than typical transient blips (unverified) |
| I/O R4 limit | 2 parts | More points at the device |
| I/O recovery probes | 10 min, 30 min, 1 h, then 6 h; at most 8 a day | Bounded I/O; a healed file is released within 6 h |
| Recovery scheduler | 2 slots | One probe plus one verify |
| Hold cap | 256 sets and 256 parts | Bounded memory |
| Removal ledger | 1,024 entries | Backpressure before orphans accumulate |

## 13. Runtime flow

```
dispatch cycle
  ├─ select window (existing)
  └─ pin under inFlightMu (existing lock); when failures exist: reject forbidden (kind, F), held, quarantined
attempt (partguard.Run)
  ├─ SUCCESS → publish (persist, commit, markRemoved; existing)
  │            → releaseDispatchRequest (existing) → recordOutcome(true) (existing) → done
  └─ FAILURE → scope cleanup → classify
        under inFlightMu: publish exclusion (forbid, strike, hold) then unpin   (one critical section)
        Invariant / Unattributed → recordInvariantFailure() → streak ≥ 4 ? degraded(invariant)
        Environmental → env[class] and probe timer; EIO with an extent → R1 verify scheduled
        CorruptConfirmed → eviction admission and preservation (eviction.md) → quarantine
hold path (only while failures exist; one recovery-scheduler slot per operation)
  ├─ environmental probe, I/O R1/R2, I/O recovery probe, solo verify → clear the hold or record a failure
  └─ stream and measure: woken by the wake channel or the probe timer; drain the mailbox
```
