# Public streaming query protobuf API

**Shared fragmentation revision (2026-12-25):**
[Shared fragmentation and frame limits](shared-fragmentation.md) defines one
RecordFragment contract for trace spans, stream elements and measure data points,
including oversized tags, fields, IDs and schema/control metadata. It adds common
server flags and makes max_chunk_bytes a hard data-message ceiling for all three
models. Public/native/BydbQL/HTTP/CLI consumers must adopt the shared framing layer;
the original response oneof sketches below need its fragment event. This is a
proposed protocol change, not implemented behavior. Model selection, ordering,
deduplication and completion semantics remain as specified for each model.

**Trace design revision (2026-12-25):** the proposed 0.13.0 trace contract is now
[interleaved span-level streaming](trace-span-streaming.md), with a streaming
selection/retrieval pipeline, record fragments, result positions and explicit
per-trace completion. It replaces the unreleased whole-trace stream; there is no
opt-in mode. Successful gRPC termination completes a trace query without a
mandatory application trailer. The trace-specific whole-entry, equal-key-run,
ordering, sizing and trailer rules below describe the prior implementation, not
the revised target. Shared rules still apply where the new design does not
override them; measure and stream-model result semantics are unchanged, while the
shared fragmentation revision changes their framing and sizing. See the
[revised test plan](trace-span-benchmark.md). This is a design change, not a claim
that the replacement is implemented.

The revised trace Header uses the new TRACE_SPANS semantics; trace data byte caps
are hard ceilings, with separate bounded control-event caps. Final statistics
remain optional. Execution tracing (`trace=true`) is initially rejected before
output; ordinary trace lookup/search and unary execution tracing are distinct.

Status: **implemented on main for 0.13.0** (baseline public streaming; shared
fragmentation and span-level trace streaming remain proposed follow-up work),
checked on 2026-12-28.
The shared protocol and native trace streaming are merged in
[#1547](https://github.com/apache/skywalking-banyandb/pull/1547), BydbQL trace
streaming in [#1548](https://github.com/apache/skywalking-banyandb/pull/1548), and
`bydbctl query --stream` in
[#1549](https://github.com/apache/skywalking-banyandb/pull/1549).

Native measure streaming is in
[#1555](https://github.com/apache/skywalking-banyandb/pull/1555). BydbQL measure
streaming is in [#1556](https://github.com/apache/skywalking-banyandb/pull/1556).
Native stream-model streaming (including `stream_deduplication_window`) is in
[#1578](https://github.com/apache/skywalking-banyandb/pull/1578), and BydbQL
stream-model streaming is implemented. BydbQL streaming rejects property and
dedicated TopN statements with UNIMPLEMENTED before output.
Existing unary APIs remain available.

Shared fragmentation is proposed follow-up scope for these merged implementations.
Agree the revised contract before model adoption; use separate dependent PRs,
without retroactively changing the original submissions' acceptance criteria.
See [delivery and contributor coordination](shared-fragmentation.md#delivery-and-contributor-coordination).

This document retains the original proposal baseline, `origin/main` at `68413fc33`,
and specifies the shared contract plus requirements for unfinished model paths.
Statements explicitly tied to that baseline describe historical behavior. See the
[implementation status](README.md), [client guide](../../../interacting/client.md#streamed-trace-queries)
and [trace benchmark results](trace-benchmark.md) for delivered behavior and
measurements. The milestone remains [0.13.0](README.md#11-milestone-scope).

## Reference and relationship to the existing design

Requested reference: [Frontier Observability Streaming report](https://sites.google.com/tetrate.io/frontierobservabilitystreaming/full-page-embed).
Direct retrieval on 2026-12-06 redirected to Google sign-in. This proposal uses the
report analysis already recorded in [README sections 1–2](README.md#2-what-the-report-describes-and-what-applies-here);
it does not claim to verify the current report or its vendor comparisons.

The local analysis motivates progressive results, backpressure, cancellation,
explicit completion, and columnar internal transport. Keep the accepted RPC name
`StreamQuery`, request wrappers, whole-trace chunks, and the documented trace
run-scoped deduplication decision. Refine the earlier protobuf sketch by reporting
effective options and result semantics in the header, sharing one trailer type,
and defining byte accounting, limits, and transport failure precisely. The older
sketch is background; these definitions are the proposed public query contract.
BydbQL streaming for measure, stream, and trace is included in 0.13.0. It uses the
existing model-specific public result shapes without waiting for a table-result
API. Writes, property streaming, TopN's separate RPC, live tailing, resumable
cursors, and Arrow Flight are outside this proposal. A query is a finite scan under the existing query
consistency model; streaming adds no snapshot isolation guarantee.

## Public RPCs and message layout

Add `StreamQuery` to each existing service. Existing RPCs and field numbers stay
unchanged. Each model's `query.proto` receives the following request and response,
using its own chunk type from the table below. Both existing query validation and
stream-option validation apply to the wrapper.

```proto
message StreamQueryRequest {
  QueryRequest query = 1 [(validate.rules).message.required = true];
  model.v1.StreamOptions options = 2;
}

message StreamQueryResponse {
  oneof event {
    option (validate.required) = true;
    model.v1.StreamHeader header = 1;
    QUERY_CHUNK_TYPE chunk = 2;
    model.v1.StreamProgress progress = 3;
    model.v1.StreamTrailer trailer = 4;
  }
}
```

`QUERY_CHUNK_TYPE` is a documentation placeholder, substituted as follows:

| Package and service | Chunk type | Chunk definition | Default rows per chunk |
|---|---|---|---|
| `banyandb.measure.v1.MeasureService` | `DataPointChunk` | `repeated DataPoint data_points = 1;` | 4096 |
| `banyandb.stream.v1.StreamService` | `ElementChunk` | `repeated Element elements = 1;` | 4096 |
| `banyandb.trace.v1.TraceService` | `TraceChunk` | `repeated Trace traces = 1;` | 256 |

For example, the complete measure chunk is:

```proto
message DataPointChunk {
  repeated DataPoint data_points = 1;
}
```

Each service gets the same signature, with its package-local messages:

```proto
rpc StreamQuery(StreamQueryRequest) returns (stream StreamQueryResponse) {
  option (google.api.http) = {
    post: "/v1/measure/data/stream"
    body: "*"
  };
}
```

Replace `measure` in the HTTP path with `stream` or `trace` for those services.
The existing gateway's `/api` prefix still applies. Reuse public row messages so
SDKs retain their types and projections. Internal frame formats stay private;
clients do not receive shard IDs, reducer partials, or internal ordering columns.

## BydbQL streaming

Implementation status: the protobufs, the dispatcher, the gateway route, and the
trace, measure, and stream paths are implemented. Property and dedicated TopN
statements return UNIMPLEMENTED; use `BydbQLService.Query` for them. A client
chooses streaming by calling this RPC (`bydbctl query --stream` does, for trace,
measure and stream); unary `BydbQLService.Query` is unchanged and is removed later, as
[README section 5.4](README.md#54-bydbql) plans.

Add `BydbQLService.StreamQuery` in the same milestone as the model APIs. A user
can submit the same query text and bound parameters as unary BydbQL Query and
receive model-specific result chunks. Do not run unary Query and split its completed
response: the BydbQL handler must consume the same incremental executor as the
corresponding model handler.

Append the following definitions to `banyandb/bydbql/v1/query.proto`, adding an
import of `banyandb/model/v1/query.proto`. Existing imports already provide the
three model chunk packages after their proposed additions.

```proto
message StreamQueryRequest {
  QueryRequest query = 1 [(validate.rules).message.required = true];
  model.v1.StreamOptions options = 2;
}

// StreamQueryResultType identifies the row type even for an empty result.
enum StreamQueryResultType {
  STREAM_QUERY_RESULT_TYPE_UNSPECIFIED = 0;
  STREAM_QUERY_RESULT_TYPE_MEASURE = 1;
  STREAM_QUERY_RESULT_TYPE_STREAM = 2;
  STREAM_QUERY_RESULT_TYPE_TRACE = 3;
}

message StreamQueryHeader {
  model.v1.StreamHeader header = 1;
  StreamQueryResultType result_type = 2;
}

message StreamQueryResponse {
  oneof event {
    option (validate.required) = true;
    StreamQueryHeader header = 1;
    measure.v1.DataPointChunk measure_chunk = 2;
    stream.v1.ElementChunk stream_chunk = 3;
    trace.v1.TraceChunk trace_chunk = 4;
    model.v1.StreamProgress progress = 5;
    model.v1.StreamTrailer trailer = 6;
  }
}
```

Add this method to `banyandb/bydbql/v1/rpc.proto`:

```proto
rpc StreamQuery(StreamQueryRequest) returns (stream StreamQueryResponse) {
  option (google.api.http) = {
    post: "/v1/bydbql/query/stream"
    body: "*"
  };
}
```

The header must contain its shared header and a nonzero supported result type.
Every chunk matches that type; mixing model types is a protocol error. Empty
queries still identify their model. Shared event ordering, group statuses, result
semantics, progress, completion, tracing, cancellation and backpressure apply
unchanged. Row counts mean points, elements or trace entries according to the
header. Byte counts and chunk targets use the actual outer BydbQL response size,
not the model RPC envelope size; choose the adapter before chunk sizing.

The production entry point is `banyand/liaison/grpc/bydbql.go`. Share preparation,
parameter binding and planning with unary Query, including schema revalidation
and `AuthorizeTransformedRequest` over all referenced groups before any header or
scan. Add the streaming method to the method-policy table. Never authorize only
the original text or only the first group. Parser/binder errors remain
INVALID_ARGUMENT. Cached plans must not bypass authorization.

Preserve the compiled `ql.RawPlan` returned by `planQueryWithCache` for measure
queries: passing only its transformed QueryRequest to MeasureService would lose
language-level operations not represented by that request. Add an incremental
counterpart to the existing `queryQLMeasure` execution path, preserving its plan
semantics, budgets, and cache-handle ownership until the stream finishes. Stream
and trace dispatch likewise preserve transformed request options, including
trace `WITH EXCLUDE_SPAN`. Keep preparation/executor cleanup on failure, client
cancellation and early limit completion.

BydbQL's explicit `LIMIT 0` means no rows; a native QueryRequest limit of zero
selects a default. Preserve `TransformResult.Empty` (or the corresponding compiled
plan condition) instead of sending a zero limit to a model executor. After normal
validation and authorization, emit a typed header with `short_circuit=true` and a
SHORT_CIRCUITED trailer, zero rows/chunks, and gRPC OK, without opening scans.
This extends the shared short-circuit meaning to a statement known to select no
rows. Preserve unary BydbQL's handling of omitted LIMIT, bound limits/offsets,
relative time expressions and other language operators; do not substitute native
API defaults where the language has different semantics.

Property and dedicated TopN statements return UNIMPLEMENTED before a header or
scan from this new method, after normal parsing, binding and authorization.
Their existing unary BydbQL routes stay available. A measure statement's `Top`
operator remains supported with its normal potentially blocking execution.
Unsupported statement types must not silently fall back to unary materialization.

Delivery follows the existing three model trackers: trace owns the shared BydbQL
protobuf/dispatcher plus trace activation; stream and measure add their dispatch
paths, fixtures and benchmarks with their model implementations. Before a model
path is implemented it returns UNIMPLEMENTED before output. The parent is complete
only when all three BydbQL paths work; no fourth tracker is required. A future
table-result API is separate evolution, not a prerequisite or a reason to change
these public chunk field types in place.

## Shared definitions

Append these messages and enums to `banyandb/model/v1/query.proto`, importing
`banyandb/common/v1/trace.proto` and `banyandb/model/v1/write.proto` for the existing
execution trace and group status types.

```proto
// StreamDeduplicationWindow opts into bounded timestamp-distance deduplication.
message StreamDeduplicationWindow {
  // Inclusive timestamp distance from the first retained occurrence, in ns.
  // Zero deduplicates only items at the same timestamp. Presence enables it.
  uint64 max_timestamp_distance_ns = 1;
}

// StreamOptions requests chunk sizing, liveness and optional stream deduplication.
message StreamOptions {
  // Zero selects the model default. Nonzero values are upper bounds.
  uint32 max_chunk_rows = 1;
  // Hard serialized data-response ceiling for all models, before gRPC framing
  // and compression, including the event/fragment wrapper. Oversized records
  // are fragmented, including tags and fields. Zero selects the finite default.
  // Control frames obey the shared server cap and their admitted memory limits.
  uint64 max_chunk_bytes = 2;
  // Zero disables progress. Otherwise requests the minimum time between
  // progress events when no chunk is being sent; the server may increase it.
  uint32 progress_interval_ms = 3;
  // Stream-model timestamp order only; absence preserves exact query-wide dedup.
  // The server accepts this distance exactly or rejects it; it never clamps it.
  StreamDeduplicationWindow stream_deduplication_window = 4;
}

// StreamResultSemantics describes how final rows relate to unary Query results.
enum StreamResultSemantics {
  STREAM_RESULT_SEMANTICS_UNSPECIFIED = 0;
  // Same query semantics as unary Query, including its unspecified tie order.
  STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT = 1;
  // Trace IDs are merged only within an equal-sort-key run. A trace ID may recur
  // in a later run when lifecycle stages hold different pieces of the trace.
  STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS = 2;
  // Stream IDs are remembered within a timestamp window; an ID may recur later.
  STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW = 3;
}

// StreamCompletion describes successful completion of the requested result.
enum StreamCompletion {
  STREAM_COMPLETION_UNSPECIFIED = 0;
  // The plan exhausted the result before satisfying the effective public limit.
  STREAM_COMPLETION_EXHAUSTED = 1;
  // The effective public limit was satisfied; unread upstream work may remain.
  STREAM_COMPLETION_LIMIT_REACHED = 2;
  // Group gating, time clamping or an empty BydbQL statement avoided scanning.
  STREAM_COMPLETION_SHORT_CIRCUITED = 3;
}

// StreamHeader is sent exactly once before any chunks or progress.
message StreamHeader {
  map<string, Status> group_statuses = 1;
  bool short_circuit = 2;
  // Nonzero effective row/byte settings, and the negotiated progress interval.
  StreamOptions effective_options = 3;
  StreamResultSemantics result_semantics = 4;
  // Resolved public result limit after API/language defaults, excluding offset.
  // Zero means an explicitly empty result, never unlimited.
  uint64 effective_limit = 5;
  // The shared-fragmentation amendment also requires effective_control_bytes.
  // Allocate its field number against the implementation revision.
}

// StreamProgress reports cumulative delivery, not a percentage of scan work.
message StreamProgress {
  uint32 nodes_total = 1;
  // Nodes whose internal streams ended successfully; excludes early cancellation.
  uint32 nodes_done = 2;
  uint64 rows_sent = 3;
  uint64 bytes_sent = 4;
}

// StreamStats describes successfully sent chunk events at the liaison.
message StreamStats {
  uint64 rows = 1;
  uint64 chunks = 2;
  uint64 bytes = 3;
  // Number of distinct data nodes with a successfully opened Scan stream.
  uint32 nodes_queried = 4;
  // Elapsed time from handler entry to trailer creation, including admission.
  uint64 duration_ms = 5;
}

// StreamTrailer is the final application event on successful completion only.
message StreamTrailer {
  StreamStats stats = 1;
  // Present only when QueryRequest.trace is true. Reaching the limit can omit
  // the traces of canceled data-node scans; this is diagnostic, not result data.
  common.v1.Trace trace_query_result = 2;
  StreamCompletion completion = 3;
}
```

These are new public types, not edits to the internal `cluster.v1.Scan` messages.
Enum zero values are reserved as invalid server output. SDKs must treat an unknown
result-semantics value as unsupported before consuming rows. An unknown completion
value must not be interpreted as successful completion of a supported contract.

## Event lifecycle and errors

The normal sequence is `header → (chunk | progress)* → trailer → gRPC OK`.
For stream and measure, this is the logical event sequence: the shared framing
layer may deliver an oversized data or control record through several
`RecordFragment` messages. Complete a fragmented header before data and a
fragmented trailer before accepting success. A partial element or data point is
not a delivered row, and EOF inside any record cannot complete the query.
A chunk contains at least one row. Progress may occur before the first chunk and
between chunks. Empty results still have a header and trailer. There is exactly
one header and, on success, exactly one trailer, with no later application events.
A receiver rejects an empty or unrecognized event instead of silently counting it
as progress. gRPC already preserves event order; application sequence numbers are
not resume tokens and are unnecessary in this contract.

Authorization, validation, schema resolution, admission, and group gating happen
before the header and before opening data-node scans. Denied requests return a
gRPC error without disclosing a header. A gate rejection preserves unary behavior:
header carries the existing per-group statuses and `short_circuit=true`, followed
by a `SHORT_CIRCUITED` trailer and gRPC OK. This is a completed gate outcome, not a
successful scan; clients must inspect the statuses. An empty clamped range follows
the same short-circuit path with its successful group statuses. A normal empty
scan reports `EXHAUSTED`.

Failures before or after the header terminate with a non-OK gRPC status and no
success trailer. Follow unary mappings: invalid requests use `INVALID_ARGUMENT`,
resource admission/budget failures use `RESOURCE_EXHAUSTED`, pending deletion uses
`FAILED_PRECONDITION`, cancellation/deadlines retain their respective status, and
node failures use the appropriate `UNAVAILABLE` or `INTERNAL` status. No in-band
error event competes with the transport status. A consumer accepts a completed
result only after both a valid trailer and final gRPC OK; a received trailer alone
cannot hide a subsequent transport failure.

For execution diagnostics, the shared
[LIMIT, cancellation and failure contract](shared-fragmentation.md#execution-diagnostics-limit-cancellation-and-failure)
applies: only an exhausted result requires every data node's trace, a reached limit
may omit canceled scans, and a canceled or failed query promises none.

Rows already delivered before an error form an incomplete result. Clients may
show them as partial, but must not label the query complete. There is no automatic
retry or midstream resume after visible output: rerunning can duplicate rows and
observe newer data. Client cancellation deliberately stops work and does not
promise a trailer. Reaching the requested limit is successful completion, even
when it cancels unfinished node scans; it does not assert that more rows exist.
`LIMIT_REACHED` takes precedence whenever the emitted row count reaches the
effective public limit, including an exact-sized result whose exhaustion is also
known. Use `EXHAUSTED` when input or an earlier operator (such as Top) completes
before that count. No extra input pull is required merely to distinguish these
reasons. A pre-execution gate/clamp always reports `SHORT_CIRCUITED`.

## Row semantics and operator behavior

Reuse the wrapped query's projection, filters, stages, time range, ordering,
default limit, and offset validation. In particular `limit=0` keeps the model's
existing interpretation; it does not acquire a new unlimited meaning. Apply the
global offset and limit after the model's merge/dedup rules. Offset rows are not
counted in progress or statistics. Report the resolved public result limit in
`StreamHeader.effective_limit`, independently of chunk row/byte caps. Native
`limit=0` resolves to 100 for measure and 20 for stream/trace; an explicit positive
limit is reported as resolved by planning. BydbQL reports its own resolved LIMIT,
including zero for explicit `LIMIT 0`, without substituting native defaults.
The field excludes offset and is an upper bound, not a predicted result count;
Top, filters, exhaustion or group gating may produce fewer rows. A gated/clamped
query still reports its resolved limit, not zero merely because it emits no rows.
The value governs LIMIT_REACHED as defined above. The BydbQL typed header carries
the same shared field. A trace row is one `Trace` entry, not one span;
the existing trace request's span wording needs clarification when implementing
this API. Chunk boundaries have no semantic meaning and are not stable across runs.

| Model | Finality and deduplication |
|---|---|
| Measure | Emit final public data points, with existing version/replica selection. Raw sorted rows merge lazily. Eligible time-bucket aggregates become final when every participating input passes the bucket or ends; see the plan-specific requirements below. Global aggregate/top/sort plans may need all input before emitting results. Never expose local partial aggregates as final points. |
| Stream | Emit final elements after the global ordered merge. Default to existing query-wide element-ID deduplication. Explicit timestamp-window mode follows the contract below. Preserve index-key order in the default mode; retain hidden merge and identity keys. |
| Trace | Keep each emitted trace entry intact. Merge trace IDs, span IDs and projected tags within an equal-sort-key run, following the accepted public-stream decision. A large run or whole trace requires its own memory budget. |

Set `QUERY_EQUIVALENT` for measure, default-mode stream and trace plans proven equivalent
(e.g. trace-ID ordering or a single resolved lifecycle stage). Set
`TRACE_EQUAL_KEY_RUNS` for trace key-order plans spanning multiple resolved stages;
use this conservatively if equivalence cannot be proven. This is an explicit
semantic signal, not a request to weaken the existing unary API.

For the latter case, one trace split across stages at keys 10 and 20 can appear as
two entries with the same trace ID, each carrying its available spans. Offset and
limit count those emitted entries. A client requiring a single whole trace should
use a trace-ID query or the unary API. The stream never sends patches to an earlier
entry. Consequently a blanket promise that concatenating chunks always equals the
unary response would be incorrect. Even equivalent queries retain the existing
unspecified ordering among ties and the existing concurrent-write consistency.

### Measure plans and progressive-output requirements

The current `DistributedPlan.streamsBuckets` path reduces time buckets progressively
when every group is non-index-mode and the query has no Top. Do not infer
progressive execution merely from the presence of a time bucket in a query.

| Measure plan | First-chunk requirement |
|---|---|
| Raw sorted rows, including index-mode rows | Must emit incrementally once the ordered merge can finalize rows; index-mode identity state is accounted separately. |
| Single-group time buckets, non-index-mode, no Top | Must emit a completed bucket before the remaining scan finishes when the controlled fixture permits it. |
| Multi-group time buckets, non-index-mode, no Top | Must emit a completed bucket once every group's scans have passed it, before the remaining scans finish. |
| Index-mode time buckets or buckets with Top | May block until all required input has been reduced. |
| Global aggregate, global sort or Top requiring all input | May block; verify final results and liveness without imposing a first-result improvement gate. |

The unary query path establishes the target layout with `planGroupPartialSchema`
before reading rows, advances a bucket frontier across every participating group
scan, and deduplicates within each group. It emits a bucket after all relevant
inputs pass it or finish. Bucketed queries run in ascending time order. The public
stream inherits this behavior; validate compatible schema mapping, duplicate
identities across groups, empty or slow group scans, and cancellation, and require
the first-chunk test and applicable memory/latency gates. This behavior does not
imply incremental index-mode buckets. With a Top, the liaison reduces bucket by
bucket too, but answers at the end; see [Top over time buckets](bucket-top.md). See
[measure implementation #14298](https://github.com/apache/skywalking/issues/14298).

### Measure record fragmentation

One measure fragmentation unit is one **final DataPoint**, including its identity,
timestamp, typed tags, fields and projected nulls. Split a batch between points
first; if one point still exceeds the effective ceiling, incrementally encode it
using the [shared RecordFragment contract](shared-fragmentation.md). A large tag,
binary/string field, array or combined collection of small values may cross
fragments. Oversized native schema/projection records use the control record kind.
No tag, field or metadata value must fit the first fragment.

The record is encoded as a valid `DataPoint` with timestamp, sid and version
before tag families and fields, keeping the existing field numbers. A normal
protobuf decoder accepts the reassembled bytes. Native data-node hops use a
canonical record with the sort key and timestamp/version/sid/shard first, and
partial aggregates use a separate native kind that never reaches a public client.
See the [measure integration contract](shared-fragmentation.md#measure-integration-contract).

Choose replica/version winners and finalize the point before exposing any of its
fragments. Native partial aggregates retain their internal meaning; transporting
their bytes incrementally does not make them final public points. A bucket still
waits for every required frontier, and a blocking aggregate or Top plan still
waits for its required input. Complete the current output point before starting
the next, preserving existing sort order, group mapping and numerical semantics.
Deduplication and offset/limit act on logical points, never transport record IDs.
Count a point once, after its direct event or final fragment has been sent;
`max_chunk_rows` cannot split its query identity or bypass a byte ceiling.

The implementation in [#14298](https://github.com/apache/skywalking/issues/14298)
must adopt the shared framing/flags from
[#14399](https://github.com/apache/skywalking/issues/14399) across native data-node
Scan, standalone/distributed execution, public gRPC, BydbQL, HTTP and bydbctl.
Typed native-to-public conversion must read and write incrementally, including
large fields and schema metadata. Do not marshal a whole point and slice it or
reassemble it at the liaison/gateway before forwarding. Separately admit storage
decode units, version/dedup state and reducer state; the framing layer does not
bound those operators. See the [unrun measure acceptance extension](measure-benchmark.md#planned-shared-fragmentation-acceptance-not-yet-run)
for the additional cases beyond the recorded benchmark results.

### Stream element fragmentation

One stream fragmentation unit is one **final Element**, including its full
identity, timestamp, typed projected tags and null state. Use direct batches for
fitting elements, then the same shared RecordFragment format for one oversized
element or schema/control record. A single large tag, an array entry and many
small tags that collectively exceed the cap are all supported; no first-fragment
metadata exception or oversized-element escape is permitted.

Preserve timestamp or index-key ordering as appropriate for the query. Establish
the ordered winner and the exact element-ID dedup decision before forwarding its
record; stream the canonical identity prefix first and charge retained identity
state even when that prefix spans frames. A discarded duplicate is one discarded
element, not a set of independently deduplicated fragments. Apply global
offset/limit after the selected dedup policy, finish the current retained element
before starting the next, and count it once after delivery completes. Progress
and fragment boundaries never reset the query-wide or timestamp-window state.
Progress may interleave with unfinished element fragments after the header;
rows_sent advances only on the final fragment, while bytes_sent includes each
successfully sent data fragment. See the [stream integration contract](shared-fragmentation.md#stream-integration-contract)
for the native prefix/Scan dispatch, separate execution diagnostics, control caps,
HTTP batch splitting and required boundary tests.

The implementation in [#14297](https://github.com/apache/skywalking/issues/14297)
must adopt the same framing module and flags across native Scan, standalone and
distributed merge, public gRPC, BydbQL, HTTP and bydbctl. The liaison/gateway must
forward or transcode large values incrementally without full-element marshaling
or reassembly. Exact identity retention, ordered source heads and storage block
decoding remain separately budgeted. Fragmenting a completed element does not
make a fully materialized secondary-index filter or multi-group scan progressive;
verify those stages independently with a paused producer before declaring the
whole query pipeline streaming.

### Shared stream and measure ceilings

Both models use `--streaming-max-frame-bytes` and
`--streaming-http-max-event-bytes`, each with a proposed default of 2 MiB. These
are hard maximums, not minimum unit sizes. The effective data ceiling is the
minimum of the configured message cap, applicable request `max_chunk_bytes`,
known hop limits and a safe output allowance derived from reserved memory.
Include the full native/public/BydbQL envelope before compression; exclude only
the five-byte gRPC prefix and lower transport framing. Controls obey the server
and transport caps with their own reserved credit. HTTP counts actual JSON/base64
expansion and the event delimiter against its separate cap.

Different native, public and HTTP caps require incremental re-fragmentation,
with simultaneous input/parser/output buffers charged before allocation. The
memory protector may shrink the next fragment or backpressure the producer; it
cannot override a transport maximum. The server cannot discover an arbitrary
client's receive cap: configure clients/gateway reception for the advertised
data/control ceilings. Existing gRPC transport fragmentation does not deliver
partial application messages. New fragment events require coordinated consumers
before release; preserving the RPC name alone does not make old clients capable
of reading them. See [shared sizing and compatibility](shared-fragmentation.md).

### Stream timestamp-window deduplication

For the stream data model, support an explicit `stream_deduplication_window` in
native StreamQuery and BydbQL StreamQuery options. Absence preserves existing
query-wide, first-occurrence element-ID deduplication. Presence, including a zero
distance, selects window semantics and must produce
`STREAM_TIMESTAMP_WINDOW` in the header. Echo the exact option in
`effective_options`; never silently shorten the window to save memory. Reject an
unsupported distance or an incompatible query with INVALID_ARGUMENT before the
header/scans, including measure/trace queries and stream queries ordered by an
index key instead of timestamp. This option does not change unary APIs or BydbQL
syntax. It does not add support for a previously unsupported index execution mode.
Eligibility depends on the final timestamp order, not simply on whether a filter
uses an index.

Let W be the inclusive timestamp distance. The algorithm is equivalent to global
deduplication only if, for every element ID, the largest timestamp minus the
smallest timestamp among all matching copies is at most W. This is a total-span
condition, not a maximum gap between consecutive copies. BanyanDB does not
currently enforce this invariant; existing distinct fixtures include the same ID
at different timestamps. The option therefore explicitly permits repeat IDs
outside the window. Never infer a safe W from a sample or from replica arrival
delays. A future enforced ID/timestamp invariant could enable an equivalent
optimization, but is not required for this opt-in contract.

For ascending timestamp order:

1. Merge all inputs globally by timestamp, preserving the existing unspecified
   ordering of ties. Each input supplies its next head, a trustworthy frontier,
   or completion before the merge advances past it.
2. Before processing the next candidate at timestamp t, evict remembered entries
   whose expiry is strictly less than t. Equality remains inside the window.
3. If the full existing element identity is remembered, discard the candidate.
   Otherwise remember the identity with expiry t + W and immediately make the
   element available to offset/limit and chunking. Do not refresh expiry when a
   duplicate is discarded.
4. Maintain an exact identity map and an expiry queue ordered by first retained
   occurrence. Store identity and expiry, not W worth of element payloads. Release
   both together; do not leave stale queue entries accumulating across the scan.

For descending order, expiry is t - W and an entry is evicted only when the global
merge moves strictly below it. Use overflow-safe timestamp-distance comparisons
at both timestamp extremes. W = 0 retains IDs through the complete equal-timestamp
group. An ID emitted after expiry starts a new window. Offset and limit count the
retained occurrences, including any repeat ID after expiry; skipped offset rows
still establish dedup state. Chunk boundaries and progress events never clear it.

For example, W = 60 seconds, ascending:

| Timestamp | ID | Result |
|---|---|---|
| 10:00:00 | A | Retain A, expiry 10:01:00. |
| 10:00:20 | B | Retain B, expiry 10:01:20. |
| 10:00:40 | A | Discard; do not extend A's expiry. |
| 10:01:00 | A | Discard; the boundary is inclusive. |
| 10:01:01 | C | Forget A and retain C. |
| 10:05:00 | A | Retain A again under the explicitly selected window semantics. |

The frontier is event timestamp order across all nodes, groups and selected
stages, not elapsed wall-clock time. A stalled node prevents advancing the
frontier unless its lower/upper bound proves safety. This is a finite query, not
live tailing, and adds no new snapshot guarantee. Retain existing identity
representation and collision behavior; do not replace string identities with a
new lossy hash.

Apply this policy at the final global merge. For window mode, bypass upstream
query-wide Distinct and any dedup-dependent local limit/pruning unless proven to
preserve all candidates needed by the global policy. Independent node windows
can choose different first occurrences and suppress a later globally valid
occurrence. Local pushdowns must therefore not silently retain the old global
seen-set or lose candidates. The implementation must audit local vectorized
Distinct, sorted-merge distinct limits, multi-group execution and distributed
merge together. No internal wire change is required if inputs provide ordered,
undeduplicated candidates through an internal execution option.

Memory is proportional to identities in the active timestamp window, approximately
unique identity rate times W, plus the merge buffers. This bounds retained history,
not bytes: one timestamp may contain arbitrarily many identities. Charge map and
queue capacity at both liaison and data nodes, enforce the query budget, and fail
with RESOURCE_EXHAUSTED when necessary. Default exact mode charges its query-wide
set and may likewise fail; a temporary exact disk index is a separately evaluated
implementation option, not a prerequisite of this window feature. Do not switch
semantics on budget exhaustion. Once an ID has been forgotten, an out-of-window
copy cannot be reliably detected, so automatic fallback cannot repair the result.

See [deduplication research](deduplication-research.md) for alternatives and primary
sources. VictoriaLogs live-tail overlap suppression is related but is not a proof
of exact log-ID window deduplication; its proposed query-time deduplicate pipe uses
a query-wide set. This design defines its own explicit timestamp-window contract.

## Sizing, progress, and resource ownership

The revised public/native frame ceiling defaults to 2 MiB through the shared
--streaming-max-frame-bytes flag; existing Scan defaults are historical behavior,
not an exception to this ceiling. Model row defaults remain as listed above.
The liaison repacks or re-fragments incrementally, so public and internal
boundaries need not match. The separate shared HTTP event ceiling counts JSON
expansion. See [effective ceilings](shared-fragmentation.md#shared-configuration-and-effective-ceilings).

The server clamps positive requested row and byte values down to its configured
maximums; zero chooses defaults. It reports the resulting values in the header.
Byte size is the exact protobuf serialized size of the entire chunk response,
including its event wrapper, before compression and the five-byte gRPC message
prefix. Flush before adding a row that would exceed either bound. Fragment a
single oversized logical record using the shared incremental codec, including
its tags and fields; no oversized-row escape is permitted. Trace fragments one
span rather than a whole trace. Schema/control records use the same framing
layer under their own admitted credit and the shared server ceiling. Clients
must understand fragments and configure receive limits for the effective data
and control ceilings. Actual storage/operator state that exceeds its admitted
memory still fails with `RESOURCE_EXHAUSTED`; frame size alone does not reject
large metadata.

`bytes_sent` and trailer `bytes` sum those successfully sent serialized chunk
responses and data-record fragment responses only; exclude headers, progress,
execution diagnostics, trailers (including their fragments), and transport framing. Count
rows once after their final fragment or direct delivery succeeds, and count each
physical data frame after Send succeeds (this is server delivery accounting,
not a client acknowledgement). Progress counts are monotonic. Distinct nodes are
counted once even when several groups open scans to the same node; a node is done
only after all its scans finish successfully. Standalone execution reports zero
remote nodes. On limit completion, nodes_done need not equal nodes_total.

A positive progress interval is clamped to at least 1000 ms, with no progress sent
more frequently than the effective interval. After that interval without a chunk,
send a liveness event while the transport is writable. It is not a guarantee of
first-row latency or a percentage complete. Blocked network writes may delay it.
Internal heartbeats remain independent and are consumed at the liaison.

One sender serializes chunk/progress/trailer writes. A blocked Send stops pulling
merge rows; bounded channels and Scan prefetch propagate backpressure to data
nodes. Charge buffers, decode owners, equal-key runs, reducer state and oversized
rows, query-wide seen sets and timestamp-window identity/expiry state to the query
budget. Streaming does not bound aggregate cardinality or the
size of one trace. Cancellation, first-node failure, successful early exit and
send failure all close iterators, cancel scans, and release reservations.

Do not reuse whole-response admission for an arbitrarily large streaming result;
reserve the bounded pipeline plus separately charged operator state. For a stalled
consumer, an implementation must enforce a server-side send-stall bound and cancel
all upstream work. Merely passing a timeout context to an unrelated goroutine does
not interrupt gRPC Send; verify the actual handler/transport shutdown path and no
leaked sender goroutine. Keep request deadline and internal node idle timeout
separate from this bound.

As built for trace, every buffer a stream holds is a batch sized in bytes by one
policy (`pkg/query/stream_batch.go`), anew for each batch: the smallest of the
batch's own upper bound, a quarter of what is left of the query's lease, and a
quarter of the query's share of the memory the node has left. The batches are the
block metadata of a window of traces, the traces decoded together, the decoded
traces that wait for their chunk, the scan chunk the liaison asks from each node,
and the chunks it receives ahead. They shrink under pressure down to one whole
trace and grow again afterwards; a trace that does not fit fails the query with
`RESOURCE_EXHAUSTED`. There is no flag for it. A standalone unary query is not
affected. The unary query of a cluster uses the same data node scan, where the
objects of decoded traces are charged only as far as the lease goes, so it does
not fail for them.
The bounds are in [the core design](README.md#71-obeying-the-memory-protector-while-returning-massive-results).

A streamed trace scan has no limit on its total time. A data node ends one that
has made no progress, read nothing, for 20 s; the time it waits for its receiver
does not count. The liaison still ends the scans of a unary query of a cluster
after 20 s in total.

## Implementation boundaries and compatibility

At the original baseline, all three public Query RPCs were unary and internal
Scan existed. Measure had lazy frame sources and row/bucket merges; trace and
stream drained node streams before merging. The merged trace StreamQuery now uses
a lazy ordered merge and incremental data-node scanning, shared by native and
BydbQL entry points. Its unary Query retains the whole-result merge.

The public stream-model handler remains implementation work.
Multi-group stream data-node materialization must also be addressed to meet the
intended memory behavior. Wrapping an existing unary response in chunks would
implement the protobuf shape without delivering progressive execution.

Reuse `cluster.v1.Service/Scan`, codecs and cancellation. No internal protobuf
change was required by the original public-only proposal. The shared fragmentation
revision requires native codec/framing changes and coordinated consumers; retain
the Scan RPC shape and allocate actual schema fields against the implementation
revision. Keep old unary execution paths and
semantics available. Add method-policy classification, wrapper-aware validation
and group authorization before any output; adding a service method without its
policy is insufficient. Generated clients can call old servers and receive
`UNIMPLEMENTED`; they may explicitly fall back to unary before consuming output,
subject to the trace-semantic difference. Whole-cluster internal compatibility
continues to follow the existing upgrade policy.

The HTTP gateway should expose newline-delimited result envelopes and its terminal
error envelope. HTTP 200 headers alone cannot indicate query completion after
streaming starts. Gateway clients require the application trailer and no terminal
error. Test proxy buffering, disconnect propagation, and route-scoped write
deadlining with real long-running requests; the current fixed HTTP write timeout
must not silently truncate successful scans. Do not change unary route deadlines
as a side effect.

## Unary versus streaming comparison tests

This is a required implementation deliverable for each of measure, stream and
trace. Compare public `Query` with public `StreamQuery` on the same build and
immutable seeded dataset. The baseline unary API already uses internal Scan;
these tests measure the public API and execution changes, not a fictional
non-streaming internal transport. The following remains the acceptance
specification for all three models. Trace now has implemented coverage in
`test/integration/standalone/trace_stream` and
`test/integration/distributed/trace_stream`, including BydbQL fixture coverage;
its measured results and gate history are in [trace-benchmark.md](trace-benchmark.md).
The measure suites are `test/integration/standalone/measure_stream` and
`test/integration/distributed/measure_stream`, with results in
[measure-benchmark.md](measure-benchmark.md). These results do not establish coverage
or performance for the pending stream-model API.

### Correctness oracle and comparison procedure

Extend the shared fixtures in `test/cases/{measure,stream,trace}/data` with
`VerifyStreamFn`, registered in both `test/integration/standalone/query` and
`test/integration/distributed/query`. Reuse the existing request and expected
result files. Resolve relative timestamps once, seed deterministic identifiers
and versions, wait for all nodes to become query-ready, and stop writes and
lifecycle movement during the comparison. Run both APIs with the identical
resolved request; do not regenerate a time range for the second call.

For every equivalent case:

1. Verify unary output against the fixture's expected result, then verify the
   concatenated stream against that same independent expectation. Agreement of
   two APIs alone is insufficient: both may share an executor bug.
2. Compare unary and streaming business rows directly, including identifiers,
   timestamps, versions, nulls and projected values. Existing fixture comparators
   sometimes ignore generated timestamps, series IDs or versions; do not copy
   those exclusions into the paired comparison when both calls read the same
   frozen data. Ignore only execution traces and transport-specific metadata.
3. Verify requested ordering before normalization. Compare tied rows as a multiset
   only when tie order is unspecified. A window ending inside an unspecified tie
   can select different valid rows: either give the fixture a unique sort key or
   validate each selected row against the allowed tie group, with the exact count
   and no duplicates. Do not sort all output to conceal an ordering defect.
4. Compare group statuses, validate the event state machine and terminal gRPC
   status, and reconcile trailer counts and bytes with received chunk events.
   Successful collection requires a trailer followed by gRPC OK.
5. Repeat with row caps 1, 7 and the default, and separately byte targets 1 KiB,
   64 KiB and the default. Add combined row/byte caps around exact boundaries.
   Result correctness must not depend on chunk boundaries.

Integer, string, byte, timestamp and identity comparisons are exact. For floating
aggregates, use the existing operator's documented numerical contract; where
reduction order permits rounding differences, define explicit absolute/relative
tolerances and NaN/infinity handling per fixture. Never apply a blanket tolerance
to all fields. Store complete differences for failed small fixtures; benchmark
hashes are supplementary and must use the same canonicalization rules.

| Model | Required paired cases |
|---|---|
| Measure | Raw rows, indexed rows, ascending/descending order, filters, projections, offset/limit, replicas with conflicting versions, multiple groups/stages, time buckets crossing chunks, empty buckets, grouped and global aggregates, Top, null and floating values. |
| Stream | Timestamp and index-key ordering, element-ID duplicates across nodes/chunks, filters, projections, offset/limit, single/multiple groups, multiple stages, empty nodes and oversized elements. |
| Trace | Trace-ID order and single-stage key order, span-ID deduplication, projected-tag union/null backfill, replica copies across chunks, whole-trace boundaries, heavy-tailed span counts and large equal-key runs. |
| All | Empty result, zero/default limit, nonzero offset, exact limit-sized result, tracing on/off, gate rejection, created-at clamp, missing schema, invalid request, denied access and exhausted query budget. |

For stream and measure, add shared-framing cases on native Scan, public gRPC,
BydbQL and HTTP, in both standalone and distributed execution:

- Use independently generated records with an 8 MiB tag, binary value, typed
  array, and many small values; include measure fields and oversized identities
  and schema/control metadata. Verify exact types, nulls, empty values and bytes,
  including boundaries inside UTF-8, array items and length prefixes. Small
  fixtures may reconstruct expected values; production forwarding stays bounded.
- Sweep 1 KiB, 256 KiB and 2 MiB ceilings, unequal native/public caps and lower
  gRPC receive limits. Measure every complete encoded message and actual HTTP
  event, including wrappers, escaping/base64 and delimiters. Test compression on
  and off; no frame may use an oversized-row exemption.
- Exercise duplicate elements across nodes and fragments, both stream dedup
  policies, conflicting measure versions, pagination and bucket boundaries. Row
  counts advance once per complete retained record; no partial aggregate is
  exposed as final and no next row overtakes the current row's fragments.
- Hold later value bytes behind a barrier and require the first fragment at the
  client before release when the storage unit permits it. Separately hold later
  index/scan batches to prove progressive execution for eligible plans; a header
  or heartbeat satisfies neither gate. Do not apply a first-result improvement
  gate to inherently blocking aggregates.
- Interrupt metadata or value fragments, inject malformed offsets/final lengths,
  pause reads and cancel under low credit. Require non-OK/incomplete completion,
  bounded parser and queue capacities, and cleanup of all owners/reservations.
  Measure growing values at fixed concurrency and caps; report storage decode,
  identity and reducer state separately from framing memory.

These are proposed acceptance cases, not coverage established by the existing
measure benchmark. Shared boundary fixtures belong to the framing module; each
model implementation owns its integration and semantic assertions.

Multi-stage key-ordered trace queries require a separate oracle. Pin both the
unary whole-trace result and the streaming equal-key-run entries. Assert
`TRACE_EQUAL_KEY_RUNS`, per-entry span/tag correctness, ordering and emitted-entry
window counting. For an unwindowed fixture, regroup the streaming entries by trace
ID and compare the merged span/tag content to the unary result. For a windowed
fixture, use the explicit expected entries; regrouping after two different window
rules cannot establish equality. Include the same data queried in trace-ID order,
which must pass the equivalent-results comparison. Keep these cases out of
performance ratios that assume identical output size.

Window-mode stream queries require a separate oracle. Assert the new semantics
value and exact effective distance for native and BydbQL calls. Compare with unary
only for fixtures satisfying the total-span invariant. Otherwise pin expected
window output independently, including repeated IDs after expiry and resulting
offset/limit counts. Cover W = 0, W boundary, just outside W, non-refreshing expiry,
ascending/descending order, timestamp extremes, duplicates across nodes/chunks/
groups/stages, large offsets, huge timestamp ties, stalled inputs and cancellation.
Run with alternate chunk sizes and input batch partitions. Include a case where
local node dedup would remove an occurrence required by the global window oracle.
Reject incompatible ordering/models before output; preserve default exact behavior
for copies arbitrarily far apart. Test charged state release on expiry, completion,
limit, error and cancellation. An out-of-window repeat is an expected semantic
difference, not a correctness success against the unary oracle.

Add deterministic behavior tests beyond value comparison:

- Hold a later input batch behind a test barrier; require the first result chunk
  before releasing it for incremental plans. A header or heartbeat does not count.
  Apply the measure plan table above; currently blocking bucket plans and global
  aggregate/Top plans may correctly wait for all required input.
- Fail a node after visible output; require partial rows followed by non-OK status,
  no successful trailer, cancellation of sibling scans and released resources.
- Cancel after the first chunk, while awaiting a node head, and while Send is
  blocked. Also cancel unary queries at a matched elapsed-time point to compare
  cleanup, without pretending unary exposes a first-row event.
- Pause reads and verify bounded queued chunks and charged memory, eventual
  send-stall cancellation, and no goroutine/owner/reservation leaks. Test gate
  failures and RBAC before any header. Repeat transport coverage through the gateway.

For every applicable `.ql` fixture, additionally compare unary BydbQL Query with
BydbQL StreamQuery against the independent expected model result. Compare native
and BydbQL outputs only when the statements express the same semantics. For
measure plans that cannot be represented by native QueryRequest, the BydbQL
fixture remains the oracle; do not drop plan operators to manufacture equivalence.
Cover literal and parameterized forms, explicit LIMIT 0 versus omitted LIMIT,
OFFSET, malformed parameters, schema/cache revalidation, denied groups, tracing,
trace EXCLUDE_SPAN, empty typed headers and mismatched model events. Run with
prepared/compiled caches cold and warm. Property and dedicated TopN statements
must fail before output with the specified unsupported status.

### Benchmark matrix

Extend the Docker-gated `test/integration/distributed/querybench` harness and its
JSON/Markdown reports. Today `DQB_MODE` accepts only `vec`, and `DQB_ENGINE` accepts
measure and trace. Add the proposed streaming mode and stream engine before using
them in commands; label report modes `unary` and `streaming` to avoid confusing
transport selection with the stream data model. Preserve the existing `vec`
invocation as the unary baseline. Add an API dimension for native and BydbQL
requests and compare unary versus streaming within each API. Writes remain
outside this comparison.

| Dimension | Required coverage |
|---|---|
| Dataset size | 1k, 10k, 100k, 1M, 2M points/elements; trace cardinality is total spans, with trace count and spans/trace also reported. |
| Result size | Point lookup, window of 100, larger window crossing several chunks, and full-result scan with an explicit supported limit. Never use limit zero as an assumed unlimited scan. |
| Measure | Raw scan, selective indexed scan, time-bucket aggregation, global/grouped aggregation and Top. |
| Stream | Timestamp scan, selective index scan, wide projected elements and multi-group merge. Compare exact and explicit timestamp-window modes separately; sweep W, unique identity rate, duplicate distance and timestamp ties. |
| Trace | By-ID, tag-filter scan, narrow/wide projection, uniform/heavy-tailed spans per trace, plus an equal-key stress case. |
| Parallel load | One query for latency attribution; 4 and 16 clients for throughput, queueing and admission pressure. |
| Consumption | Fast full drain; a fixed 100 ms delay per chunk with fixed chunk caps; cancellation after first chunk for incremental plans. |
| Chunk sensitivity | Model defaults, then small and large row/byte settings on representative 100k and 1M cases; record effective settings. |

For representative row scans and bucket/global aggregation, include BydbQL
unary/streaming pairs, literal and bound forms, and record parse/plan cache state.
Include compiled measure-plan operations beyond the native request vocabulary.
Measure end-to-end latency including preparation; report planning cost separately.

Use targeted combinations, not the Cartesian product. Run point/window/full-scan
size sweeps for every model; add aggregation, multi-group, trace shape, slow-reader
and chunk-size sweeps as separately identified cases. Keep the topology, replication,
shard count, CPU/memory limits, server options, compression and client receive
limits identical within every pair. Record seed, schema/data hashes, request,
revision, image digest, hardware, runtime, cache policy and all effective settings.

For measured full-drain streaming, consume rows into a bounded rolling checksum
and discard them; do not concatenate the entire result in the benchmark client.
Use full collection only for small correctness fixtures. Report client memory
separately from liaison and each data node, and keep client resources from
contending with the server's quota. Make checksum work equivalent between modes. End-to-end wall time includes
that client work because it affects backpressure; record its CPU cost separately
and do not subtract CPU time from wall-clock latency. A semantic hash for unordered output must preserve multiplicity; plain XOR can
hide duplicate rows. Validate correctness before admitting samples to the report.

### Measurement protocol and gates

Use independently seeded, identically configured process runs for each pair,
alternating unary/streaming order across at least five repetitions. Perform equal
warmup for warm-cache comparisons. Run cold-cache comparisons separately with a
reproducible cache-reset/restart procedure; a process restart alone does not clear
the OS page cache. Do not mix cold and warm samples or run competing benchmark
variants concurrently on the same constrained host.

Collect at least 1000 successful latency observations per case before treating
p99 as a gate. For expensive full scans with fewer observations, publish sample
count, median and uncertainty, and mark p99 insufficient rather than extrapolating.
Record errors and timeouts alongside successes; excluding failed queries must not
improve the apparent throughput. Use paired repetition ratios with confidence
intervals and retain raw samples. An inconclusive regression gate needs more
measurement, not a silent pass.

| Metric | Definition and proposed acceptance |
|---|---|
| Correctness | Zero mismatches against the applicable oracle; zero protocol violations or leaked query resources. Always a blocking gate. |
| First-result latency | Client invocation to first nonempty decoded chunk; unary comparator is invocation to its complete decoded response. Report p50/p95/p99. Require a statistically supported improvement on large incremental full-result scans. Report empty and globally blocking plans as not applicable to this improvement gate. |
| Completion latency | Invocation through final gRPC status, including draining and checking all output; checksum CPU reported separately. For equivalent successful full-drain workloads, target no more than 10% regression versus unary. Report a ratio and its confidence interval. |
| Throughput | Successful queries/s, emitted business rows/s and payload bytes/s at each concurrency. Count trace entries and spans separately. Target at least 90% of unary throughput on the same workload/cardinality where both succeed. |
| Memory | Post-seed idle baseline, absolute and incremental peak RSS/live heap, query-budget high-water, and client peak. For simple incremental plans with fixed nodes, chunks and row/run width, the gate is a full scan of 10M rows that unary cannot answer: the unary scan is refused or fails, the streamed scan completes with correct results, the first, cold streamed scan holds at most 64 MiB on every server (measured from heap profiles: the live heap it allocated or the growth of the live heap over the idle one, whichever is larger), and the peak RSS of every server grows during it by at most 25% of `--allowed-bytes` over its post-seed baseline. Every repetition must hold it, with at least three for each API. Report the RSS growth and the growth from 100k to 1M/2M rows as a ratio, without a gate. Both RSS limits that came before were replaced after their results were known; [the trace benchmark](trace-benchmark.md#the-memory-gate) says why. Also inspect charged buffer high-water; RSS alone can hide retention. Apply the window-mode gate with fixed W and identity density while increasing query duration. Exempt query-wide stream seen sets, measure index-mode seen sets, global aggregate state, large equal-key runs and oversized rows from this bounded-buffer gate; report their state growth and budget failures separately. |
| Resource cost | Liaison and data-node CPU seconds/query, allocations, GC time, network bytes and rows/blocks scanned; report both absolute values and paired ratios. Profiles are collected in separate runs to avoid distorting primary latency samples. |
| Cancellation | Client cancel to all scans/leases/owners returning to idle baseline; target under one second in the controlled test environment. For first-chunk cancellation on large incremental scans, target data-node CPU below 10% of a fully drained streaming run. This ratio is a streaming early-exit benefit, not a same-output comparison to unary. |

For stream window benchmarks, report peak remembered identities, charged map/queue
bytes and expiry reclamation separately from payload buffers at each role. Compare
unary/exact/window modes with identical output only on fixtures satisfying W.
Separately increase density or tie-group size at fixed W to verify budget failure
and cleanup; do not claim constant memory under increasing density. Report
out-of-window semantic cases without same-output latency/throughput ratios.

The percentages are proposed release targets, consistent with the earlier design,
not measured claims. Evaluate regression targets using the upper confidence bound
(and throughput using the lower bound). Investigate breaches with profiles before
changing thresholds; do not compare streaming at 1M rows to unary at 100k and call
the ratio a throughput improvement.

Where unary hits its message or admission limit, retain that failure as a capacity
result. Verify streaming against the deterministic seeded oracle, and report its
completion, memory and cost without a unary latency/throughput ratio. Use the same
receive limits and budgets for both modes and disclose every limit. Large-result
success is distinct from speedup.

The report must include one row per model/scenario/cardinality/concurrency/cache
policy: expected and observed row counts, correctness verdict, successes/failures,
first-result and completion latency, throughput, per-role memory/CPU, chunks/bytes,
cancellation measurements where applicable, paired ratios and gate verdicts.
Keep raw JSON, requests, seed/configuration manifests and profiles alongside the
Markdown report. CI runs deterministic fixture and lifecycle checks plus a small
benchmark smoke; dedicated stable workers run the full performance matrix. A smoke
run validates the harness and cannot establish p99 or release performance gates.

## Acceptance and validation

1. Compile and lint the proposed additions; compare descriptors against the
   baseline with Buf breaking checks. Generate Go, validation, gateway, OpenAPI and
   downstream SDK outputs only in the implementation change.
2. Verify the event state machine for empty, gated, normal, limit-reached, and
   failed streams. Inject node failure after a chunk; require non-OK termination,
   no success trailer, and sibling scan cleanup.
3. Compare concatenated results to unary fixtures for all equivalent cases,
   including order, offset, replicas, versions, projections and aggregation.
   Cover the explicit cross-stage trace difference, repeated IDs at different
   keys, span/tag merging and its offset/limit counting separately.
4. Verify row caps and exact encoded-byte accounting, shared fragmentation of
   oversized rows/tags/fields/schema, cross-hop limits and HTTP expansion for all
   three models, hard-budget failures, progress monotonicity and zero results.
   Apply each model's documented execution-tracing and terminal-event rules.
   Verify effective_limit for all native defaults, positive limits, offsets,
   exhaustion below the limit, gates/clamps and native/BydbQL explicit-zero
   differences. Changing chunk caps must not change the reported result limit.
5. Prove progressive behavior with a controlled slow input, not timing alone:
   observe an output chunk before remaining input is released. For global
   aggregates/top, verify delayed final output with progress and correct results.
6. Test client cancellation and slow readers end to end, bounded queued chunks,
   released owners/budgets, and no goroutine leaks. Include single/multi-group,
   distributed/standalone, gRPC/gateway, and request-aware RBAC tests.
7. Measure first-chunk latency and peak memory as result size grows; report
   unavoidable equal-key-run, aggregate-state and single-row growth separately.

8. Verify timestamp-window opt-in, effective header, separate semantic oracle,
   upstream candidate preservation and window-state budget/cleanup, including
   violations of the assumed timestamp span and density stress tests.

This proposal's descriptor checks validate the schema additions only. They do not
establish runtime behavior, which requires the implementation tests above.

Schema verification on 2026-12-06: copied `api/proto` to a temporary directory,
substituted the three chunk types, appended the shared messages and per-model
messages, and inserted each RPC in its existing service. `buf format`, `buf build`,
`buf lint`, and `buf breaking` against the baseline descriptor all passed. No
production protobuf or generated-code files were modified.

Schema verification on 2026-12-10: the expanded proposal, including BydbQL
messages and RPC, passed Buf format/build/lint/breaking checks in a temporary
copy of the current protobuf tree. Production protobufs remain unchanged.

Schema verification on 2026-12-10 (timestamp-window revision): the expanded
StreamOptions message and result-semantics enum passed Buf format/build/lint and
breaking checks against the baseline descriptor in a temporary protobuf copy.
Production protobufs remain unchanged; window correctness and memory benchmarks
are implementation requirements, not results of these schema checks.

Schema verification on 2026-12-11 (review revision): the shared header's
`effective_limit` addition, together with the timestamp-window proposal, passed
Buf format/build/lint/breaking checks against the baseline descriptor in the
temporary protobuf copy. Documentation whitespace and fenced-block checks passed.
No runtime tests or performance measurements are claimed for this design change.
