# Revision Gates

The barrier RPCs let clients **block** on propagation. The revision gates let clients **send a write or query that fails fast** when the schema view does not align. Both surfaces use the same `mod_revision` value the server returned on the originating Create/Update.

This page describes the revision gates and creation-time boundary applied at request time:

1. The **write-path gate** (`Metadata.mod_revision` on `WriteRequest`)
2. The **query-path gate** (`group_mod_revisions` on `QueryRequest`)
3. The **time-range clamp** driven by `created_at`

It also covers the **tombstone invariant** that gates `Create` after a delete.

## Write-path gate

Stream and Measure write RPCs read `Metadata.mod_revision` on each `WriteRequest` and compare it against the cached schema revision for that group/name.

| Client `mod_revision` | Cache state | Server response status |
|---|---|---|
| `0` | any | `STATUS_SUCCEED` — gate skipped |
| `== cache.ModRevision` | match | `STATUS_SUCCEED` — write proceeds |
| `< cache.ModRevision` | client behind | `STATUS_EXPIRED_SCHEMA` — fail fast, refresh schema, retry |
| `> cache.ModRevision` | client ahead | held until `WaitForSchema` budget elapses, then `STATUS_SCHEMA_NOT_APPLIED` |

The "ahead" branch lets the server absorb a brief propagation lag without surfacing a transient error to the client. The hold budget is server-configurable; the default is small (sub-second) so a write either commits quickly or returns promptly with `STATUS_SCHEMA_NOT_APPLIED`.

### When to use it

- A client wrote a schema update, then writes a data point that depends on the update having applied. Pass the new `mod_revision` to the write so the server can confirm it landed against the right schema.
- A client retries an idempotent write across a schema change. If the schema advances during retry, the gate flags the stale request rather than silently writing against the wrong shape.

### Sample

```go
import (
    commonv1  "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
    measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
)

writeClient.Send(&measurev1.WriteRequest{
    Metadata: &commonv1.Metadata{
        Group:       "sw_metric",
        Name:        "service_cpm_minute",
        ModRevision: knownRev,  // the value returned by Update / Get
    },
    DataPoint: dp,
    MessageId: nextMessageID(),
})
```

## Query-path gate

Stream, Measure, and Trace `QueryRequest` messages accept a `map<string, int64> group_mod_revisions` (field 50). Each entry maps a group from the `groups` list to the `mod_revision` the client last observed for that group. The matching `QueryResponse.group_statuses` map (field 50) reports the gate outcome per group.

| Map state | Server behavior |
|---|---|
| Empty map | Gate skipped for the entire query — backward-compatible default. |
| Group present, value `0` | Gate skipped for that group. |
| Group present, value matches cache | `group_statuses[group] = STATUS_SUCCEED` |
| Group present, value below cache | `group_statuses[group] = STATUS_EXPIRED_SCHEMA`; query short-circuits, `elements` is empty |
| Group present, value above cache | held until the wait budget; on expiry `STATUS_SCHEMA_NOT_APPLIED` |
| Group absent from map (but present in `groups`) | Gate skipped for that group; partial-coverage opt-in |

The per-group structure exists because multi-group queries should not be forced to take `max(rev_a, rev_b)` and block on the slowest group; each group is gated independently. See [Scenarios](scenarios.md#5-multi-group-cross-cutting-query) for a worked example.

### Sample

```go
import streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"

resp, err := streamClient.Query(ctx, &streamv1.QueryRequest{
    Groups: []string{"sw_metric", "sw_metric_minute"},
    Name:   "service_resp_time",
    GroupModRevisions: map[string]int64{
        "sw_metric":        rev1,
        "sw_metric_minute": rev2,
    },
    TimeRange:  trange,
    Projection: proj,
})
if err != nil { return err }

for group, status := range resp.GetGroupStatuses() {
    if status != modelv1.Status_STATUS_SUCCEED {
        log.Printf("group %s gate: %s", group, status)
    }
}
```

## Time-range clamp

Stream and Trace queries whose `time_range.start` falls before a schema's `created_at` are silently clamped:

```
effective_start = max(request.time_range.start, schema.created_at)
```

Native Measure queries also align the beginning to the measure's interval:

```
group_start = floor_to_interval(max(request.time_range.start, schema.created_at))
effective_start = max(group_start across queried groups)
```

Intervals are fixed durations aligned to the Unix epoch, independent of the server's timezone. For example, `1d` and `24h` align to midnight UTC. A measure created at `10:05:30` with interval `1d` has a creation boundary of `00:00:00` that day. A query beginning at `11:00:00` also starts at that day's midnight. The query end is unchanged, and the server checks for an empty range after aligning the beginning. An absent or nonpositive legacy interval retains the exact timestamp boundary.

BydbQL applies the same interval-aligned creation boundary while preserving explicit SQL time predicates. For example, a DAY measure's first midnight bucket is available to `WHERE time >= midnight`, but `WHERE time > midnight` still excludes that point.

For a multi-group query, the server uses the **maximum** creation boundary across the queried groups. For Measure, each group's boundary is aligned using its own interval first. Stream and Trace retain the exact `created_at` boundary.

| Range relative to the creation boundary | Result |
|---|---|
| `time_range.end < boundary` | Empty result set, no error |
| `time_range.start < boundary <= time_range.end` | Window begins at the creation boundary |
| `time_range.start >= boundary` | Stream and Trace retain the requested beginning; Measure aligns it to the interval |
| `created_at == nil` (schema predates v0.11.0) | No creation clamp; Measure still aligns the requested beginning to its interval |

The clamp applies to Stream, Measure, and Trace queries independently of `group_mod_revisions`. An empty map, a zero revision, or an omitted group skips the corresponding revision check, but does not disable the creation-time boundary.

If a schema is absent from the liaison's local cache, the server reads its creation boundary and measure interval from the metadata registry. If that lookup is unavailable, the query returns `Unavailable` without executing; a missing cache entry never disables the clamp. A loaded legacy schema without `created_at` retains the behavior above.

Stream and Trace requests that omit `time_range` use the default window from the Unix epoch (`1970-01-01T00:00:00Z`) through `2262-04-11T23:47:16.854Z`, clamped to the queried schemas' `created_at`. Each query uses its own creation-time boundary; earlier queries never change the default window used by later queries.

### When the clamp matters

- A schema was deleted and recreated with the same name (delete-then-recreate). A query that asks for the previous month must not return data before the new creation boundary. For Measure, the bucket containing the new `created_at` remains queryable. The clamp guarantees this without requiring the client to know about the delete.
- A new measure was added today. A dashboard that asks for "last 7 days" gets data from today onward; no fabricated zeroes for the six days before the schema existed.

The boundary compares record timestamps, not ingestion times. For example, a measure with interval `1m` and `created_at` of `10:00:30` retains the minute-bucket data point timestamped `10:00:00`, while excluding points before that minute. Restoring historical data must preserve the source schema's `created_at` to retain its original lifetime boundary; replacing it with the import time would exclude earlier buckets.

## Tombstone invariant for re-create

When a schema is deleted, the server retains a tombstone with `delete_time` (Unix nanoseconds). A subsequent `Create` for the same key is rejected with gRPC status `codes.InvalidArgument` and message `"updated_at_before_tombstone"` if:

```
incoming_schema.updated_at <= tombstone.delete_time
```

This prevents a replayed or stale `Create` from silently overwriting a more-recent delete.

### How to satisfy it

Client code should derive `UpdatedAt` from the wall clock at submission time. As long as the recreate is genuinely subsequent to the delete, the invariant holds. If a client batches operations, it must ensure timestamps advance — for example by re-stamping the spec right before the `Create` rather than reusing a captured value from earlier.

### How to recover

If the server returns `InvalidArgument: updated_at_before_tombstone`:

1. Re-stamp the spec's `UpdatedAt` to `time.Now()` (or any value strictly greater than the tombstone's `delete_time`).
2. Re-issue the Create.

The error indicates a clock or batching issue; it is not retried automatically because retrying with the same payload would loop indefinitely.

## Pitfalls

- **Threading `mod_revision` through retries.** A retry that captured the original `mod_revision` may find the schema has advanced. Re-fetch the spec (or the most recent `mod_revision` from a registry sync) on each retry rather than reusing a stale value.
- **Mixing gated and ungated traffic.** Queries with an empty `group_mod_revisions` map still apply the creation-time clamp, but skip revision validation. Populate per-group revisions when a workflow must verify that the server has the expected schema revision.
- **Treating `STATUS_EXPIRED_SCHEMA` and `STATUS_SCHEMA_NOT_APPLIED` as the same.** They are opposites: expired ⇒ refresh schema, not-applied ⇒ wait or call `AwaitRevisionApplied`. Lumping them into a single error path masks real misconfiguration.
- **Using historical data with a newly created schema.** Tools such as bydbctl also apply the creation-time clamp. Data before the schema's creation boundary is excluded even when `group_mod_revisions` is empty. Measure aligns this boundary to its interval.
