# Control API, RBAC and Signals

Part of the [corrupt-part design](README.md). This document specifies `PartHealthService`, its
authorization, the `bydbctl part-health` commands, and the level-triggered metrics, logs and alert
rules.

---

## 1. Placement

- `GroupRegistryService.Inspect` is served by the liaison and fans out to data nodes over the bus.
  `PartHealthService` follows the same pattern: it lives on the liaison in
  `api/proto/banyandb/database/v1/rpc.proto`, with grpc-gateway REST bindings.
- Data nodes subscribe to new bus topics
  `Topic{Trace,Stream,Measure,Property}PartHealth{List,Get,Verify,Release,Evict,ForceEvict}`,
  registered in `api/data/data.go` with their request and response codecs.
- Standalone mode uses a local collector, as `Inspect` does.
- The service is not on the data node's internal `queue/sub` server, which has no auth interceptor.

## 2. Proto sketch

```proto
service PartHealthService {
  rpc List(PartHealthListRequest) returns (PartHealthListResponse) {
    option (google.api.http) = {get: "/v1/part-health/{group}"};
  }
  rpc Get(PartHealthGetRequest) returns (PartHealthGetResponse) {
    option (google.api.http) = {get: "/v1/part-health/{group}/{node}/{segment}/{shard}/{part_id}"};
  }
  rpc Verify(PartHealthVerifyRequest) returns (PartHealthVerifyResponse) {
    option (google.api.http) = {post: "/v1/part-health/verify" body: "*"};
  }
  rpc Release(PartHealthReleaseRequest) returns (PartHealthReleaseResponse) {
    option (google.api.http) = {post: "/v1/part-health/release" body: "*"};
  }
  rpc Evict(PartHealthEvictRequest) returns (PartHealthEvictResponse) {          // cluster:admin
    option (google.api.http) = {post: "/v1/part-health/evict" body: "*"};
  }
  rpc ForceEvict(PartHealthEvictRequest) returns (PartHealthEvictResponse) {     // cluster:evict-force
    option (google.api.http) = {post: "/v1/part-health/force-evict" body: "*"};
  }
}

enum PartHealthState {
  PART_HEALTH_STATE_UNSPECIFIED = 0; QUARANTINED = 1; HELD = 2; TABLE_DEGRADED = 3;
  TABLE_ENV_HOLD = 4; SEGMENT_OPEN_FAILED = 5; VERIFYING = 6;
  EVICTING = 7; EVICTED = 8; SALVAGED = 9; PART_IO_HELD = 10; EVICT_AUTHORIZED = 11; INVALID_MANIFEST = 12;
}
enum EvictPhase { EVICT_PHASE_UNSPECIFIED = 0; PRESERVING = 1; PRESERVED = 2; REMOVING = 3; REMOVED = 4; DONE = 5; }
enum PartHealthClass { CLASS_UNSPECIFIED = 0; CORRUPT_CONFIRMED = 1; CORRUPT_SUSPECTED = 2; INVARIANT = 3;
  UNATTRIBUTED = 4; ENVIRONMENTAL = 5; PART_IO_UNAVAILABLE = 6; }
enum AttemptKind { ATTEMPT_KIND_UNSPECIFIED = 0; HOT = 1; FINALIZE = 2; WAVE = 3; }

message PartRef { string node = 1; common.v1.Catalog catalog = 2; string group = 3; string segment = 4;
  uint32 shard = 5; uint64 part_id = 6; string component = 7; /* "core" | "sidx/<rule>" | "native/<owner>" */ }
// A part as one specific incarnation. Mutating calls on a part require it.
message PartTarget { PartRef ref = 1; string incarnation = 2; }

message Evidence { string file = 1; uint64 offset = 2; uint64 want = 3; uint64 got = 4; string detail = 5;
  string op = 6; uint64 length = 7; string evidence_class = 8; /* structural | decode | part_io */ }

message PartHealthEvictRequest {
  PartTarget target = 1;        // incarnation required; a mismatch is FailedPrecondition
  string request_id = 2;        // required
  string reason = 3;            // required
  bool authorize_only = 4;      // write or upgrade a kind=evict intent with preservation; evicted at next start if not earlier
  bool wait = 5;                // block until DONE or the call deadline
}
message PartHealthEvictResponse {
  enum Result { RESULT_UNSPECIFIED = 0; ACCEPTED = 1; IN_PROGRESS = 2; ALREADY_EVICTED = 3; AUTHORIZED = 4; }
  Result result = 1; EvictPhase phase = 2; string preserved_path = 3; Evidence evidence = 4;
  google.protobuf.Timestamp time_min = 5; google.protobuf.Timestamp time_max = 6;  // range no longer served
  uint64 rows = 7; string incarnation = 8;
}

message PartHealthEntry {
  PartRef ref = 1; PartHealthState state = 2; PartHealthClass class = 3; Evidence evidence = 4;
  google.protobuf.Timestamp first_seen = 5; google.protobuf.Timestamp last_seen = 6; uint32 attempts = 7;
  repeated uint64 fingerprint_part_ids = 8; bool evidence_record_persisted = 9; uint64 compressed_size_bytes = 10;
  bool structural = 11; string authorized_by = 12;   // "" | principal | "system:auto-structural"
  google.protobuf.Timestamp time_min = 13; google.protobuf.Timestamp time_max = 14; uint64 rows = 15;
  AttemptKind attempt_kind = 16;
  string incarnation = 17;
  uint64 state_version = 18;                         // the table's failure-state version
}
message PartHealthListRequest { string group = 1; repeated PartHealthState states = 2; string node = 3; }
message PartHealthListResponse { repeated PartHealthEntry entries = 1; repeated string node_errors = 2; }
message PartHealthGetRequest { PartRef ref = 1; }
message PartHealthGetResponse { PartHealthEntry entry = 1; repeated string recent_attempts = 2; /* ring of 16 */ }
message PartHealthVerifyRequest { PartTarget target = 1; string request_id = 2; }
message PartHealthVerifyResponse { PartHealthState state = 1; }                 // VERIFYING; poll Get

// A fingerprint is (kind, sorted IDs); each member is named with its incarnation.
message FingerprintTarget { AttemptKind kind = 1; repeated PartTarget members = 2; /* sorted by part_id; one table */ }
message TableTarget { string node = 1; common.v1.Catalog catalog = 2; string group = 3; string segment = 4; uint32 shard = 5; }
message PartHealthReleaseRequest {
  oneof target { PartTarget part = 1; FingerprintTarget fingerprint = 2; TableTarget table = 3; }
  uint64 expected_state_version = 4;   // required; from List or Get
  string request_id = 5; string reason = 6;
}
message PartHealthReleaseResponse {
  enum Result { RESULT_UNSPECIFIED = 0; RELEASED = 1; ALREADY_CLEAR = 2; REFUSED_EVIDENCE_REPRODUCED = 3; }
  Result result = 1; Evidence evidence = 2; uint64 state_version = 3;
}
```

## 3. Semantics

**List.** Per-node failures go into `node_errors`; the call does not fail as a whole. This deliberately
differs from `Inspect`, which fails entirely: during an incident operators need the healthy nodes'
answers.

**Release.**

- **Common checks first.** Every target incarnation must equal the part's current incarnation, and
  `expected_state_version` must equal the table's current failure-state version. Otherwise
  `FailedPrecondition` with the current values and no change. A Release decided on a stale `List` is
  therefore a no-op.
- **Part scope.** The data node runs a bounded solo verify under the recovery scheduler before
  releasing. If the evidence reproduces, the result is `REFUSED_EVIDENCE_REPRODUCED` and nothing
  changes; the remedy for a confirmed corrupt part is Evict. Otherwise the DB deletes the evidence
  record, clears the entry, increments the version and returns `RELEASED`.
- **Fingerprint scope** names exactly one forbidden (kind, sorted IDs) entry; a target that is not
  forbidden returns `ALREADY_CLEAR`. **Table scope** clears holds and degraded state for the table.
  Neither verifies data, because those states are not data claims.
- Releasing a forbidden set, a held part (including the I/O hold) or a degraded table re-admits it for
  **exactly one** attempt, run as a recovery operation. If that attempt fails, the target is forbidden
  again at once. Release never starts a retry loop.

**Evict and ForceEvict:** see [Online eviction](eviction.md#3-admission).

**Idempotency.**

- `request_id` is required. A per-node cache of 1,024 entries maps it to the stored result.
- Release on a clear target returns `ALREADY_CLEAR`, and is safe to replay after a restart because it
  is bound to the incarnation and the state version.
- Evict and ForceEvict are idempotent by (part ID, incarnation) as well as by request, because their
  state is durable. The **completed-request index** is rebuilt at start from every valid
  `failed-parts/evicted/*/eviction.json`: the same request and incarnation returns the stored result
  (`ALREADY_EVICTED`); the same part ID with a different incarnation returns `FailedPrecondition`
  ("the part with this ID is a different part").

**Errors.**

| Code | When |
|---|---|
| `NotFound` | no such part or entry |
| `FailedPrecondition` | node does not own the shard; segment closed and reopen failed; incarnation mismatch; `expected_state_version` mismatch; memory part not flushed yet ("retry after flush"); `ForceEvict` with RBAC disabled |
| `Unavailable` | node unreachable; table closing with a pending request |
| `DeadlineExceeded` | a verify exceeded its bound; the state is `VERIFYING`, poll `Get` |
| `Unauthenticated`, `PermissionDenied` | from the existing interceptor |

**Audit.** There is no audit subsystem. Every mutating call writes one info line on the liaison and one
on the data node, with a fixed shape:
`audit=true op=PartHealth.Release principal=<principal> request_id=... target=<PartRef> incarnation=... scope=... result=... reason="..."`.
Automatic authorization logs `op=PartHealth.AutoAuthorize principal=system:auto-structural`. `List` and
`Get` are not audited.

## 4. Authorization

Method policies are per gRPC method, so each RPC gets a row in `GlobalMethodPolicies`:

- `List`, `Get`: `cluster:read`, as `Inspect`.
- `Verify`, `Release`, `Evict`: `cluster:admin`, as `Snapshot` and `DeleteExpiredSegments`.
- `ForceEvict`: a new permission, `cluster:evict-force`, **never granted by default**.

How the new permission is added without granting it to existing administrators:

- The built-in `admin` role is built from every permission today
  (`"admin": permissionSet(Permissions()...)`, `banyand/liaison/pkg/auth/rbac.go:283-287 @ 3ac4d0444`),
  so appending the constant to `Permissions()` would grant it to every existing admin binding.
  Instead, `admin` gets an explicit `defaultAdminPermissions()` list equal to today's set,
  `Permissions()` is left unchanged, and `PermissionClusterEvictForce` is exported separately.
- `isKnownPermission`, a closed switch (`rbac.go:336-338`), gains the new case, so roles that list it
  validate.
- `hasClusterPermission` (`rbac.go:323-327`) gains it, so a binding that grants it must use the
  wildcard group like the other cluster permissions.
- A role must list `cluster:evict-force` explicitly; neither `cluster:admin` nor the built-in `admin`
  role implies it.
- **RBAC disabled.** Today every method is open when RBAC is off
  (`banyand/liaison/grpc/methodpolicy.go:478-480 @ 3ac4d0444`). `ForceEvict` is the one exception: its
  handler refuses with `FailedPrecondition` "ForceEvict requires RBAC to be enabled", so an
  unauthenticated deployment cannot destroy healthy data. The other methods follow the existing
  behaviour.
- The service is registered in the method registry and the method-oracle contract test is updated.

## 5. `bydbctl part-health`

The commands use the existing REST-through-gateway pattern, YAML output and auth flags.

```
bydbctl part-health list        -g <group> [--node N] [--state quarantined,held,degraded]
bydbctl part-health get         -g <group> --node N --segment seg-... --shard 0 --part 0x249 [--component core|sidx/<rule>]
bydbctl part-health verify      ... --incarnation <inc> [--request-id ID]
bydbctl part-health release     ... --reason "..." --scope part|fingerprint|table --state-version V [--request-id ID] [--dry-run]
bydbctl part-health evict       ... --incarnation <inc> --reason "..." [--authorize-only] [--wait] [--request-id ID] [--dry-run]
bydbctl part-health force-evict ... --incarnation <inc> --reason "..." [--wait] [--request-id ID] [--dry-run]
```

- A request ID is generated and printed when not given. When `--incarnation` or `--state-version` is
  omitted, the command reads them with `get` first and prints them, so the operator sees what the call
  is bound to.
- `--dry-run` calls `get` and shows what would change; for eviction that is the core and sidx
  directories, the time range no longer served and the row count.
- There is no purge or delete verb. Preserved copies leave the node only through segment retention.

## 6. Signals

### 6.1 Gauges

Each gauge stays above zero while its condition holds. Names follow `banyandb_<model>_tst_...` with
the labels `group, seg, shard`.

| Gauge | Value | Clears when |
|---|---|---|
| `merge_quarantined_parts` (exists for trace; added for stream and measure) | quarantined parts | released, evicted or repaired |
| `merge_quarantined_bytes` | their compressed size | same |
| `merge_forbidden_fingerprints{kind}` | forbidden (kind, F) sets | Release or restart |
| `merge_held_parts{reason}` | held parts: `solo_invariant`, `strikes`, `part_io` | Release or restart; `part_io` also by a successful recovery probe |
| `merge_table_degraded{reason="env"\|"invariant"}` | 0 or 1 | env: probe success; invariant: table Release or restart |
| `merge_hold_cap_reached` | 0 or 1 | table Release |
| `merge_env_hold{class}` | 0 or 1 per class | that class's probe succeeds |
| `merge_breaker_streak{kind="hot"\|"finalize"}` | the current invariant streak | a success |
| `recovery_scheduler_inflight{model}` | recovery operations running (at most 2) | — |
| `part_io_verify_pending` | parts in R1-R4 evidence collection | resolved |
| `part_io_recovery_probe_next_seconds` | time to the next recovery probe of a held part | hold cleared |
| `merge_cleanup_pending` | removal ledger size | drained |
| `part_evidence_record_write_failed` | count | the write succeeds |
| `part_evidence_record_invalid` | evidence records ignored (unknown version, malformed, incarnation mismatch) | record rewritten or removed |
| `storage_segment_open_failed{group,seg}` | 0 or 1 | successful reopen |
| `storage_free_inodes_ratio{path}` | ratio | — |
| `storage_orphan_backlog{group}` | `.trash` entries awaiting drain | drained |
| `merge_quarantined_unauthorized_parts` | quarantined parts with no `kind=evict` intent, which a restart would trip on | evicted, authorized or released |
| `part_evict_authorized{by="operator"\|"auto"}` | parts authorized but not yet evicted | evicted |
| `part_evict_in_progress` | intents not yet `DONE` | `DONE` |
| `part_evict_stuck` | intents in the same phase for more than 10 min | progress |
| `part_evict_voided` | intents voided by the incarnation gate | the preserved directory is removed by retention |
| `evicted_parts`, `evicted_rows` | permanent data loss on this replica | the segment expires |
| `merge_preserved_bytes` | bytes under `failed-parts/evicted/` | the segment expires |

Counters, for rate panels only: `query_required_read_failed_total{group}`, the existing
`merge_panic_recovered`, and `merge_failure_{attributed,unattributed}_total`.

### 6.2 Bounded periodic re-log

While any gauge above is non-zero for a table, one error summary line is logged every 10 minutes:
`"storage condition persists" group=... seg=... shard=... quarantined=... forbidden=... held_parts=... degraded=<reason> oldest=<firstSeen> hint="bydbctl part-health list -g ..."`.
Transitions (enter and clear) are logged once each.

### 6.3 Inspection output

Additive fields on the shard and data info returned by `GroupRegistryService.Inspect` and FODC
`InspectAll`: `quarantined_parts`, `forbidden_fingerprints`, `held_parts`, `degraded` with its reason,
`env_hold` classes, `segment_open_failed`, `evicted_parts`, `evict_authorized_parts`. They are **not**
added to the cluster health check that the liaison uses for write routing: a "degraded" there would
remove the node from writes.

### 6.4 Alert rules

The rules ship as documentation plus a `PrometheusRule` example under `docs/operation/`.

| Rule | Expression | For | Severity |
|---|---|---|---|
| PartQuarantined | `max by (group) (banyandb_trace_tst_merge_quarantined_parts or banyandb_stream_tst_merge_quarantined_parts or banyandb_measure_tst_merge_quarantined_parts) > 0` | 5m | warning |
| RestartTrapExposed | `max by (group) (... merge_quarantined_unauthorized_parts) > 0` | 15m | critical: "this node will not restart cleanly; run `bydbctl part-health evict` or `evict --authorize-only`" |
| EvictionStuck | `max (... part_evict_stuck) > 0` | 0m | critical |
| EvictionVoided | `max (... part_evict_voided) > 0` | 0m | warning: an intent named an earlier part with a reused ID; nothing was removed |
| DataEvicted | `max by (group) (... evicted_parts) > 0` | 0m | info |
| MergeTableDegradedInvariant | `max by (group) (... merge_table_degraded{reason="invariant"}) > 0` | 0m | **critical, page**: merges stopped; recovery is a Release after the fix or a restart on a fixed build |
| MergeTableDegradedEnv | `max by (group) (... merge_env_hold) > 0` | 60m | critical |
| PartIOHeld | `max by (group) (... merge_held_parts{reason="part_io"}) > 0` | 0m | warning: availability hold; check the device; recovery probes release it |
| EvictPendingAtRestart | `max by (group) (... part_evict_authorized) > 0` | 1h | warning: a restart will evict; evict online to control timing |
| MergeForbidden | `max by (group) (... merge_forbidden_fingerprints + ... merge_held_parts) > 0` | 0m | warning |
| MergeInvariantMultiTable | `count by (instance) (... merge_table_degraded{reason="invariant"} == 1) >= 2` | 0m | critical: probable code-level bug |
| CleanupBacklog | `max (... merge_cleanup_pending) > 0` for 30m (warning); `> 512` for 5m (critical) | | |
| InodesLow | `min (banyandb_storage_free_inodes_ratio) < 0.10` (warning); `< 0.05` (critical) | 10m | |
| SegmentOpenFailed | `max (banyandb_storage_segment_open_failed) > 0` | 1m | critical |
| QueryReadFailures | `increase(... query_required_read_failed_total[15m]) > 0` | 0m | warning |
| StartupIntegrity | FODC record kind `startup-integrity`, or `kube_pod_container_status_last_terminated_exitcode == 3` | — | critical |

Panic and loop-error rates flatten once panics become typed errors and attempts are bounded, while the
condition persists. The level gauges replace them as the primary alert inputs.
