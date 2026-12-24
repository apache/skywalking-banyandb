# Test Plan

Part of the [corrupt-part design](README.md). PR numbers refer to the
[implementation roadmap](README.md#11-implementation-roadmap). Unit tests use a fake clock and
barriers; integration tests use a fault-injecting `fs.FileSystem` and real writers.

Two rules apply throughout:

- **Deterministic tests prove ordering and ownership.** They use barriers and step-wise schedulers,
  never timeouts or relative latency.
- **Benchmarks are separate.** Long benchmarks run only on request and are not correctness gates.

---

## 1. Checker and startup (PR 4, PR 5)

**Fixtures from real writers**, for trace core, sidx, stream, measure (with a TopN result part), and a
native and property segment:

- healthy parts after flush, merge and chunked-sync receive give **zero findings** (the invariant
  test that guards against false positives);
- truncating each data file to 0 and to RE-1 gives the exact finding (file, expected, actual, level);
- legitimately empty files (a sidx `.tf` with no filter, a single-row `keys.bin`) give no finding.

**Incident replay.** The six incident parts plus two healthy parts in a temporary root: exactly six
findings, with `0x249` reported at L2 on `shared.tm` (the aggregate check passes it); the start fails
with exit code 3, the termination message and the artifact.

**No deletion.** An unparseable `metadata.json`, an unreadable newest snapshot, an unreadable manifest,
a missing referenced directory, or empty segment metadata each cause fail-stop with every byte still
present.

**Snapshot authority**, for trace, stream and measure:

- **Flush-only rollback.** Epoch N adds a newly flushed part P; N-1 is valid; `N.snp` is corrupted.
  Expect exit 3, every part byte-identical, and no `.trash` entry for P. Then
  `snapshot-recover --select-epoch N-1`: P is under `failed-parts/recovered-<nonce>/parts/`, the node
  starts, and N-1's parts are served.
- **Merge rollback with old inputs present.** Epoch N replaces A and B by M; A and B still exist on
  disk; `N.snp` is corrupted. Expect fail-stop with all three present. After recovery to N-1, A and B
  are live, M is preserved, and a query returns each row exactly once.
- **No snapshot file** with part directories present: the directories go to `.trash`.
- **Orphan of the newest snapshot** (an output whose snapshot was never persisted) goes to `.trash`;
  the newest snapshot's parts are untouched.

**Bounded checking:**

- `offset+size` overflow in `meta.bin` and in a `.tm` entry gives an `extent overflow` finding, not a
  panic;
- a compression bomb (a primary block that decompresses beyond the writer bound) gives a finding, and
  peak RSS stays within workers × the per-worker budget, measured in a memory-limited test process;
- a varint count of 2^40 gives a finding before any allocation;
- a self-consistent part over a global cap is `unverifiable` and the start fails with exit 3;
- cancellation mid-scan reports `aborted`, lists the unchecked remainder and claims no total.

**Transient errors.** EIO or EMFILE injected through the fault layer: exit code 4, no finding, nothing
deleted.

**Report cap.** With 1,000 corrupt parts the report shows 256 with `found>=256` and an unknown
remainder, and `banyand-repair scan` lists all 1,000.

**Reopen.** Close an idle segment, truncate a file, reopen: the error is returned, the gauge is
raised, the process stays alive, and the verified-part cache skips L1-L3 for unchanged parts.

**Benchmark (on request).** A synthetic tree of 15,000 core and 3,000 sidx parts, measuring startup
check time and memory.

## 2. Attribution and resources (PR 2, PR 3, PR 6)

- Short reads are deterministic with controlled buffers, on both the raw and the decoded merge paths.
- Attribution is correct after pooled iterator reuse.
- An injected logic failure never quarantines an input.
- No file descriptor, reference count or directory leaks after injected panics at every acquisition
  point; the removal ledger applies backpressure at 1,024 entries.
- `errors.As` on a `pkg/fs` panic yields the operation, path, offset and length.
- `ReportRecovered` leaves the supervisor context alive.
- **Writer pool ownership.** Calling `Close` twice on a `seqWriter` or `seqReader` returns its buffer
  to the pool once: after the second call, two `Get`s never return the same buffer. With the real
  receive writers, a double `Close` leaves every file with exactly the bytes written to it
  (regression for `0x249` and for the 0-byte loss case).
- **Receiver byte counts.** A sync session whose received bytes for any file differ from the size the
  sender declares does not seal or introduce the part and fails the session with a typed error.

## 3. Retry policy (PR 7 unit; PR 8, 9, 10 integration)

**S. Normal operations touch no failure-budget code and no recovery scheduler.**

- **Runtime.** The failure state and the recovery scheduler are interfaces in tests, backed by
  counting fakes that fail the test on any call. Run 10,000 successful hot merges, 100 finalize rounds,
  1,000 flushes and 1,000 queries with no recorded failure. Expect zero failure-state calls, zero
  scheduler acquires, zero environmental-clock reads and zero disk-gate checks. Allocations per
  successful attempt do not exceed the pre-change baseline.
- **Recovery operations are counted, not asserted to zero.** 1,000 passing solo verifies each make
  exactly one scheduler acquire and release, and zero failure-handler calls and zero changes to
  forbidden sets, strikes or streaks.
- **Static and control-flow aware.** Call-graph analysis works on functions, not branches, so the
  success arm is its own function (trace lanes, finalize, the stream and measure success arm), and a
  call-graph test (CHA, cross-checked with VTA) asserts that no failure-state, failure-side `partguard`
  or scheduler symbol is reachable from it. An SSA test over the attempt functions asserts that every
  call to the failure handler, the publish-before-unpin release and `recordInvariantFailure` is
  dominated by the error-path block, and that none is in a block that reaches the success return.

**Numbered tests:**

1. **Invariant: at most once.** A deterministic invariant failure for fingerprint F on healthy inputs,
   10,000 dispatch cycles over 24 h of fake time with flushes and healthy merges elsewhere: F is
   attempted exactly once, each member's solo verify runs once, the members merge in other windows,
   and no evidence record or quarantine appears. Repeated for trace hot, trace finalize, stream,
   measure, and an unattributed writer panic.
2. **Solo reclassification.** A verify that reproduces a short read quarantines the member and writes
   the record; one that reproduces an invariant holds the part.
3. **Strikes.** One part makes every fingerprint containing it fail: it is held after 3 fingerprints,
   with 3 failures in total.
4. **Every merge fails.** At most 4 + (W - 1) failures in trace (exactly 4 in stream and measure),
   then `degraded(invariant)` and the page alert; zero attempts and probes over the next 24 h; flushes
   continue and queries return complete data.
5. **Release.** A table Release re-admits exactly one attempt; a failure forbids it again with no loop;
   a success resumes normal merging.
6. **Restart.** Holds are gone; at most one failure per previously forbidden fingerprint; no fail-stop
   and no evidence record from invariant holds.
7. **Environmental backoff.** ENOSPC: probes at 30, 60, 120, 240, 480 and 600 s; at most W + 9 failures
   in the first hour. In-flight healthy merges succeed and the hold stays set. Free space returns: the
   gate runs the probe at once and the hold clears. A probe failing with EMFILE adds the `fd` hold.
   After an hour, `degraded(env)` with probes at the cap.
8. **Overshoot.** Hold every fast lane, both queues, the slow lane, the dispatcher blocked on its send
   with a pinned request, and finalize, at "attempt started"; fail them all with distinct invariant
   fingerprints. At most W = 2F + 4 failures (36 with F = 16); each fingerprint is forbidden after one
   failure; the breaker trips at the 4th failure returned by `recordInvariantFailure`; nothing further
   is admitted.
9. **Publish before unpin.** Barrier 1 holds a failing worker between its failure and its critical
   section; barrier 2 holds the dispatcher inside the pin step. In both orders the dispatcher either
   still sees the ID pinned or sees the forbidden entry, and never admits the same (kind, F). Repeated
   with the failing request coming from the blocked-sender position.
10. **Cap.** The 257th forbidden fingerprint degrades the table, and all 256 holds remain.
11. **Stream and measure spin.** An injected merge error gives at most one attempt per flush epoch
    before the policy applies.
12. **Breakers.**
    - A healthy trace success between invariant failures resets the streak.
    - Concurrency: 8 workers fail invariant fingerprints at once under `-race` with a randomized
      scheduler; the returned streak values are 1 to 8 with no duplicates and the trip happens once.
    - Mixed classes on a deterministic harness, in every order: only invariant failures increment, only
      successes reset, environmental failures change neither.
    - Finalize: 4 consecutive invariant failures stop finalize only; a successful round in between
      resets its streak.
    - Stream and measure: a successful or empty cycle resets the streak; a failed cycle never advances
      the success epoch.
13. **Recovery scheduler.** 5 tables in environmental hold and 10 pending verifies: at most 2 recovery
    operations at every sample; normal first attempts never call the scheduler.
14. **Wakeups with no flushes.** With writes stopped: a Release wakes the loop through the wake channel
    and the single attempt runs within 1 s of fake time; an environmental probe fires from the timer at
    30 s; closing the table with a pending mailbox request answers `Unavailable`, stops the timer and
    leaks no goroutine.
15. **Shared blocked-set list.** A finalize failure on (finalize, F) does not block a hot merge of the
    same IDs, and vice versa; both appear in one list.
16. **Per-part I/O availability hold.**
    - A single transient EIO that does not reproduce at R2 holds nothing.
    - EIO on 3 parts at once stays a table hold.
    - A device-wide EIO (the control read fails) holds no part.
    - A repeatable single-file EIO with a healthy control read holds the part after R2, releases the
      table hold, and other merges resume.
    - A held part never gets an evidence record or auto-authorization, and never blocks a restart.
    - A prolonged localized fault: EIO on one extent for 3 h of fake time, then healthy reads. The part
      is held after R2, probes run at 10 min, 30 min, 1 h and then 6 h, the first probe after the fault
      ends releases the hold, and the part merges again with no human action.
    - The classifier's `IOError` carries the part ID, incarnation, file, operation, offset and length
      of a fault injected at a known offset.

**Kept checks:** TopN metadata swaps, native aggregate failures stay unattributed, required-read
errors fail queries (the trace loader no longer drops cursors), and the fragment guard rejects catalogs
with quarantined parts.

## 4. API (PR 12)

- **Authorization.** A reader can List and Get; Verify, Release and Evict are denied to a reader and
  allowed with `cluster:admin`.
- **ForceEvict.** Denied for a custom role with `cluster:admin`; **denied for a principal bound to the
  built-in `admin` role**; allowed only for a role that lists `cluster:evict-force`. A role listing it
  validates, and a binding granting it on a non-wildcard group is rejected.
- **RBAC disabled.** Every method behaves as other methods do, except `ForceEvict`, which returns
  `FailedPrecondition`.
- An existing auth config without the new permission still loads; the method-oracle contract test is
  updated.
- **Binding.** A stale incarnation on `Evict`, `Verify` or `Release(part)` returns
  `FailedPrecondition`; a stale `expected_state_version` returns `FailedPrecondition` with no change;
  `Release(fingerprint)` clears only the named entry.
- **Idempotency.** The same `request_id` twice gives the same result and no second change.
- Release is refused when the evidence reproduces and accepted after a false-positive hold.
- A partial node failure fills `node_errors`.
- Exactly one audit line per mutating call on the liaison and on the data node.

## 5. Repair tool (PR 11)

- A dry run is read-only: the tree hash is unchanged.
- `apply` moves the core part and every sidx part with the ID, writes a new snapshot, and the node then
  starts. A second `apply` does nothing.
- The tool refuses while any group lock is held.
- **Crash points:** after the intent, after each rename, after the snapshot write, before the intent
  is deleted. For each: the server refuses to start while the intent exists, `reconcile` completes,
  the final tree equals an uninterrupted run, and no byte is lost.
- A manifest entry that no longer reproduces, or whose incarnation differs, is refused; a malformed or
  unknown-version manifest is refused.
- `snapshot-recover`: the two snapshot-authority fixtures of section 1, a crash after each move, and a
  re-run that completes; nothing is deleted.

## 6. Signals (PR 13)

- Each gauge stays above zero across many merge cycles until release or repair, and does not decay
  with time.
- The re-log happens once per 10 minutes on a fake clock and stops after the condition clears.
- `Inspect` shows the per-table state.

## 7. Online eviction (PR 20, hard gate)

Run for **trace (core plus at least 2 sidx rules, and a part with a sidx part for only one rule),
stream and measure**, through the fault-injecting filesystem plus a process abort at each boundary,
and **for every authorization class**: `auto_structural`; `operator_evidence` with structural, decode
(a same-size byte flip) and part-I/O evidence; `operator_force` on a **healthy** part;
`operator_authorize_only` (structural and decode); and `preserve-only`.

**Crash points:**

1. after admission (A1-A3), before the intent is durable;
2. after E2 (`PRESERVING`);
3. during E3 (k of n links done, for several k);
4. after the E3 links, before the phase update;
5. after `PRESERVED`;
6. after the snapshot persist, before commit and mark (the persist-first order);
7. after commit, before the phase `REMOVED`;
8. after `REMOVED`, before the E5 unlink;
9. during E5 (core unlinked, sidx not);
10. after E5, before E6;
11. after E6.

Also: a crash during step P at every point, including between the auto-authorized intent write and the
first link; and a crash during an eviction completed at start, at each of the same points.

**After restart, for every point and class:**

- **No byte loss.** The part's files are byte-identical, in the live snapshot or under the preserved
  directory, compared with hashes captured before the test.
- **Consistency.** For the components the part originally had, the ID is live in all of them or in
  none.
- **No unlink before `PRESERVED`**, checked through an fs-layer log of unlink calls ordered after the
  phase write.
- **Convergence.** Reconciliation reaches the tree of an uninterrupted run, and a second restart
  changes nothing.
- **Expected fail-stops only.** Crash point 1 precedes any durable authorization: a structurally
  corrupt part then fails the start as unknown; decode, part-I/O and force cases start with the part
  live and unchanged (decode fails "known since T" only if an evidence record was already written).
  Crash points 2-11 never fail the start for authorized classes; `preserve-only` fails "known since T"
  with the preserved copy intact.
- **End state of `PRESERVED` per class.** Structural and decode classes evict if the evidence still
  reproduces and stay live with the copy kept if it does not; part-I/O and force always evict;
  `preserve-only` stays live.

**Races:**

- **R1.** A query holds the snapshot across E4; its last reference drops after the persist. The query
  reads complete data or the expected required-read error, and the preserved copy is intact.
- **R2.** A merge selection in flight at A1 holds the ID, so admission returns `FailedPrecondition`; a
  later selection cannot include the pinned ID.
- **R3.** Idle segment close during an eviction is blocked by the segment reference.
- **R4.** Retention deletes the segment during an eviction: the intent goes with it, and the API
  returns `FailedPrecondition` or `NotFound`, not a panic.
- **R5.** Concurrent `Evict` calls with different request IDs produce one intent; the second returns
  `IN_PROGRESS`.
- **R6.** ID reuse: evict the highest ID, restart, let a flush create a new part with the same ID. The
  new part coexists with the preserved copy; replaying the original `ForceEvict` returns
  `ALREADY_EVICTED` from the completed-request index and leaves the new part live; a new request with
  the old incarnation returns `FailedPrecondition`; an old-incarnation intent left by a crash is voided
  at start and the new part stays live. Repeated for a request completed before the restart.
- **R7.** `ForceEvict` on a part still in memory returns "not flushed"; after the flush it succeeds.
- **R8.** A merge that commits the ID away between A2 and A3 makes A3 fail; nothing is written.
- **R9.** A failed-parts size-cap breach never touches `evicted/` or `recovered-*/`.
- **R10.** A stream element-index hit for an evicted element returns no row and no error.

**API:** `Evict` is refused when the evidence does not reproduce and for held or unattributed parts;
`ForceEvict` needs `cluster:evict-force` and is audited; `authorize_only` survives a restart;
idempotency by (ID, incarnation) holds across a restart; `cluster:read` cannot `Evict`.

**Deterministic isolation tests (gate).**

- A test-only lock tracker fails if `inFlightMu` or `FailState.mu` is held across any I/O or the E4
  send, or taken out of order.
- With the introducer paused by a barrier, an eviction's E4 queued behind a pending flush introduction,
  and the reverse, never deadlocks, checked with a step-wise scheduler rather than a timeout.
- A1-A3 against a concurrent dispatcher pin, in both orders.

**`TestEvictFlushMergeIsolation` (stress; gates on correctness only).** Under `-race`, for trace with 2
sidx rules, stream and measure: continuous writes with a flush at least every second, merge lanes at
full concurrency, 50 back-to-back evictions, 10 concurrent Release and Verify calls, and queries holding
snapshots. Expect no race and no deadlock (a 60 s watchdog dumps goroutines), every evicted
(ID, incarnation) absent from core and sidx and present under the preserved path, and a silent lock
tracker.

**Latency benchmark (on request; not a correctness gate).** `BenchmarkEvictFlushLatency`, without
`-race`, reports p99 flush-introduction latency and merge throughput with and without evictions. The
release target is p99 at most twice the baseline; a miss is a performance bug to fix before release.

## 8. Soak and chaos (PR 19)

**Accounting by (ID, incarnation) and phase.** Preservation intentionally makes a part exist both live
and preserved, so the invariant is:

- every (ID, incarnation) ever created is in at least one of: the live snapshot,
  `failed-parts/evicted/`, `failed-parts/recovered-*/`, `.trash`, or removed by a recorded merge whose
  output is live;
- it is both live and preserved only while an intent for that incarnation is `PRESERVED` or `REMOVED`
  (before E5);
- after `DONE` it is preserved and not live;
- a reused ID is a different incarnation and is accounted separately.

**Drills:**

- **Online (zero downtime).** Truncate a tag file at runtime: the part is quarantined and pre-staged,
  `Evict` runs, the node keeps serving throughout (readiness never drops), the gauges move from
  quarantined to evicted, and merges keep making progress.
- **Restart, structural.** Truncate a tag file at runtime: the intent with `auth.kind=auto_structural`
  and the incarnation is written before the links, and `part_evict_authorized{by="auto"}` is 1.
  Restart: the start succeeds, the eviction completes at start, and `evicted_parts` is 1.
- **Restart, non-structural.** Flip bytes in a block without changing its size: quarantine, evidence
  record, preserve-only copy. Restart: exit 3 with "known since T". `repair apply` (using the
  preserved copy) makes the node healthy. With `Evict --authorize-only` before the restart, the start
  succeeds.
- **Release** of a non-structural part is refused; `Evict` is accepted.
- No `kind=evict` intent is ever written for non-structural, part-I/O or invariant holds.
