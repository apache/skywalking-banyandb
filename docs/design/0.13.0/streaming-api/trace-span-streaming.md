# Span-level trace streaming with interleaved delivery

Status: replacement design, not implemented or measured. Updated 2026-12-25 for
[SkyWalking #14395](https://github.com/apache/skywalking/issues/14395).
This document supersedes the trace-specific whole-entry, equal-key-run and
mandatory-trailer rules in [Public query protobuf](public-query-protobuf.md) for
the proposed release. That document still describes the existing implementation;
the [shared fragmentation revision](shared-fragmentation.md) additionally changes
framing and byte ceilings for all three models, preserving their query semantics.

## Decisions and scope

Trace StreamQuery has one span-level delivery contract. Replace the unreleased
whole-trace streaming contract; do not retain a second mode, negotiation header,
optional Trace.partial field or old-client fallback. Unary Query still returns
whole traces. Keep the StreamQuery RPC and query semantics, but revise its public
response protobuf and internal native frames. This is a protocol change, even
though the RPC name stays the same. Update repository consumers together; mixed
versions of this unreleased protocol are not a compatibility goal.

All execution stages form a bounded pipeline:

```text
secondary index / matching pass
    -> qualified trace IDs, deduplicated and selected in logical query order
    -> bounded queue of selected IDs
    -> concurrent retrieval of ALL spans of each selected trace
    -> data-node native batches / shared record fragments (tags and payloads)
    -> liaison per-trace deduplication and ready-event scheduling
    -> client span processing and per-trace completion
```

Both single-ID lookup and multi-trace search belong to the design, including
standalone and distributed groups and lifecycle stages. The first phase must not
collect all matching IDs before starting retrieval. No stage may rebuild a whole
trace as a hidden adapter. Limit concurrent work and retained bytes separately;
backpressure and cancellation propagate all the way to index and storage reads.
This is a finite query under existing visibility, completion-window and retention
rules, not a subscription or a new snapshot-isolation guarantee.

Scope covers BanyanDB, BydbQL, HTTP, bydbctl and repository-owned documentation and
tests. OAP and external client-library implementation are outside these issues.
The [benchmark and scenario plan](trace-span-benchmark.md) defines the required
tests; neither document adds executable tests or implementation code.

### Existing implementation baseline

This proposal must not be read as claiming that the existing index-to-retrieval
handoff always materializes the entire selection. The ordered scan already uses
orderedTraceSource.selectTraces/next to advance an index cursor into bounded trace
windows and retrieve those windows before index exhaustion. The
[published benchmark](trace-benchmark.md#reading-the-index-in-step-with-the-stream)
measured the improvement over an earlier whole-index-range implementation.
Retrieval still assembles complete trace results within those windows. Its main
benchmark uses 20 spans per trace and 128 payload bytes per span, so passing it
does not establish incremental delivery inside a large trace or cross-trace stall
isolation. Reuse the existing incremental selection work; extend its guarantees
to the supported plans and the finer-grained pipeline specified here.

The single-ID native span reader is work described by
[PR #1577](https://github.com/apache/skywalking-banyandb/pull/1577), not an existing
module in this checkout. This tree registers TopicTraceQuery, not the proposed
trace-span topic. Integration must pin and inspect the actual prerequisite commit;
where that reader is unavailable, implement the new topic and reader explicitly.
Do not describe the PR's single-ID interface as a complete multi-trace pipeline.

Reuse also requires two deliberate changes to the ordered reader:

- Its seenTraces currently stores 128-bit fingerprints and charges a flat 64 bytes
  per trace. The new contract stores owned full IDs with exact equality, charging
  actual capacity/ID bytes; fingerprints alone do not meet the exactness claim.
- Its initial 256-trace window selects IDs and then loads payload block cursors for
  that window. Separate candidate-ID iteration from scanTraceWindow/cursor loading.
  Candidate batches have their own byte/item caps; only admitted retrieval tasks
  load payload cursors. A 16-ID test batch and K=2 do not permit preloading cursors
  for the other 14 traces, much less an inherited 256-trace window. Index cursor
  metadata remains charged to phase one, without double charging transferred owners.

## Two phases: select traces, then retrieve all their spans

Phase one applies the query's selection predicate and produces distinct qualified
trace IDs. Phase two retrieves all spans belonging to each selected trace within
the existing retrieval rules. Do not apply the phase-one span predicate again to
phase-two output.

Example: trace A has 1,000 spans; only span 900 has kind=error. Once phase one
establishes A qualifies, phase two emits all 1,000 spans, including spans 1-899.
A trace with no qualifying span emits nothing. A span-ID predicate follows the
same trace-selection semantics; it does not reduce the result to that one span.
Projection and exclude_span affect returned fields, not membership of the trace.

Index-resolved predicates can select A without decoding its prompt payloads.
Residual predicates need a bounded matching pass over the required tags/fields,
then a retrieval pass over the retained data view. Admit and charge both passes,
including unavoidable payload reads. Never emit tentative spans before the trace
qualifies. Preserve predicate correlation: do not combine matches from different
spans if the query requires one span to satisfy the complete predicate. A slow
qualification pass for A need not block other independently qualified traces
unless establishing the requested logical order requires waiting for A.

Freeze routing and retain the relevant parts/segments using existing query rules.
Phase-two routing includes every source that may contain A's spans, not only nodes
where the matching span was found. Avoid gaps caused by reopening an unrelated
view between matching and retrieval. Do not claim stronger cross-node consistency
than unary Query. Missing/expired traces and completion-segment expansion follow
the existing semantics and are covered by frozen-data parity fixtures.

### Distributed selection and retained read views

The liaison owns global selection. A new native candidate Scan topic returns
bounded records containing trace_id, ordering key, source identity and an opaque
node-local read-view handle, plus READY, cursor progress and exhaustion. Pin the
node's index/table publication view and completion segments before READY, using
the existing pinTraceView/completionTables ownership pattern. Retain those handles
through phase-two work; losing a handle is an error, never an implicit fresh read.
Handle allocation, snapshots and candidate queues count against query leases.
Close releases the handles explicitly; cancellation/deadline expiry also reclaims
them if the liaison disappears. Closing an exhausted candidate cursor alone must
not free a read view still used by retrieval. These are internal query handles,
not public resume tokens or a new cluster-wide snapshot guarantee.

Merge one bounded head per candidate source, waiting for a head, an ordering
frontier that excludes an earlier candidate, or EOF from every relevant source.
For index-key order, the representative key is the first occurrence of that trace
in this merged candidate order: the smallest qualifying candidate key for ASC,
largest for DESC. It is not a value recomputed from all returned spans. For
example, A at keys 10 and 20 and B at 15 yields A,B ascending and A,B descending,
with A represented by 10 or 20 respectively. Later A occurrences add no result.
For trace-ID order, compare ID bytes in the requested direction, default ASC.

Unary's comparableTraceResult compares only the requested key, leaving equal-key
ties unspecified. Do not add a whole tie-run sort to manufacture lexical tie
order. The new head merge resolves equal keys by fixed source ordinal, then local
encounter order, independently of network arrival. Keep the public unspecified-tie
contract: pagination at a tie boundary can select a different valid tied subset
than unary. Exact cross-version page parity tests need unique keys or a shared
fixed tie fixture. Distinct-key ranks must match unary's first-occurrence rule.

Candidate ordering/provenance must reflect the original query's selection rules.
Residual qualification is evaluated against the retained candidate trace view;
do not change its representative key to the timestamp of the eventual matching
span. Source-local qualification can be pushed down only with a proof that it
preserves the global predicate and ordering. Retrieve accepted traces from every
routed contributing source, including those with no matching index record.

In particular, a source/group contribution rejected by the original selection
predicate cannot supply an earlier representative key merely because another
source qualifies that trace. Qualification cache keys include the retained view,
source/group and trace ID where predicates are source-local. A negative result
there is not a global rejection; only exhausted relevant contributions establish
that. Keep the global selected-ID set separate. Tests must distinguish selecting
the qualifying key from retrieving nonmatching spans on another source.

Do not blindly reuse the existing per-node offset+limit cap as a raw candidate-row
limit: duplicate hits, residual rejections and absent traces consume rows without
producing results. Continue candidate cursors until the global qualified, nonempty
trace quota is met or all are exhausted. A local cap is allowed only when applied
to distinct fully qualified nonempty candidates and proven to preserve that
global prefix for the plan. On quota completion, stop selection while keeping all
selected retrieval tasks and their read-view references alive.

### Selection, order and pagination

Merge bounded ordered index cursors and deduplicate trace IDs before offset and
limit. Multiple matching spans, repeated index pages, replicas and lifecycle
stages must not select the same trace twice. Store exact qualification state for
accepted, offset-skipped, absent and fully rejected IDs, including in-flight
qualification so concurrent repeats join one task. This state is separate from
per-trace span dedup and can grow with examined trace count, not just offset+limit.
Three retention strategies are permitted, selected by an explicit plan proof:

1. Adjacent suppression when every occurrence of an ID is contiguous in the merged
   trace-ID order, including an exhausted equal-ID run on every source.
2. Proven frontier eviction for timestamp-key order: every candidate source has
   passed the last possible occurrence of the ID in scan direction. Derive bounds
   from all contributing retained parts/stages, not only the first returned block.
   Equality is not past the bound. ASC and DESC need separate tests. Unknown bounds,
   timestamp-as-entity rather than key, or a missing source forbid this shortcut.
3. Otherwise retain exact ID state until selection finishes; arbitrary index-key
   order generally needs this query-lifetime state.

The current reader's timestamp progress eviction is a useful starting point for
case 2, not a proof for the distributed replacement. Never evict on retrieval
completion alone. Rejected-ID entries use the same charge/eviction rules; there
is no uncharged negative cache or eviction-and-requalification fallback. Thus a
rejected trace is qualified once per retained view, not once per matching row.

Admission reserves an initial footprint, not an unknowable final cardinality.
Charge each exact entry, heap/index growth and owned ID before allocating it.
When growing state cannot fit, fail with RESOURCE_EXHAUSTED even after output
started, cancel both phases, and release all owners. This is not guaranteed to be
a preflight failure. No spill or probabilistic fallback is assumed; supported
query shape does not promise success for unlimited cardinality under a fixed lease.

A nonmatching index hit is not proof that its entire trace fails the predicate.
Cache a negative qualification only after the required matching pass for that
trace finishes; otherwise a later matching span, such as span 900, could be lost.

The selector must prove the next logical result before publishing it. Index/key
ordering uses the existing trace representative-key and tie rules, with bounded
source heads/frontiers establishing final rank; the first matching span's arrival
is not proof of a trace's rank. Validate this against unary ordering across groups
and stages. Whole-input sorting or unresolved global ranking cannot be called an
all-stage streaming plan. Such plans must fail preflight with UNIMPLEMENTED until
an incremental selection operator exists; never fall back to a materialized or
whole-trace streaming path. The support table below makes the initial exceptions
explicit; the context's current incremental flag alone is not a plan proof.

Before offset and position assignment, confirm qualification and that at least
one eligible span exists in the pinned retrieval view. Use a bounded ID/metadata
probe, or retain an admitted first span/fragment if decoding is unavoidable.
These probes share K's credits and cannot preload whole traces. Resolve this
step in logical candidate order; an earlier unresolved existence probe can delay
later rank assignment. Once A and B have positions, A's later payload reads must
not block independently ready B.

Assign each nonempty selected result a dense, stable, zero-based result_position
after global offset. Limit counts selected logical traces, never batches,
fragments, completions in arrival order, or per-source copies. Reaching the limit
stops selection, but retrieval must finish every selected trace. A fast B cannot
replace a selected slow A. Limit=0 keeps the native default; preserve BydbQL's
separate explicit LIMIT 0 behavior. A candidate absent before assignment consumes
neither offset nor position, matching the existing empty-trace skip. Do not emit
an empty completion for it. Retained views should prevent ordinary TTL/compaction
from removing already selected data. If a selected trace nevertheless disappears
or its view is lost, fail the query with a non-OK source/read error; do not silently
leave a successful position gap, renumber later traces, or refill its page slot.

Wire order is independent of result_position. A client needing a sorted display
uses that position; a client demanding fully ordered whole objects accepts its
own buffering cost. No span delivery order within a trace is promised. There is
one result and completion per selected trace ID, not separate equal-key-run
entries. Do not advertise TRACE_EQUAL_KEY_RUNS for this replacement contract.

### Required plans and explicit exclusions

| Plan | Replacement release requirement |
| --- | --- |
| Exact trace ID or ID list, absent order_by / empty index name | Supported; ID ASC by default, explicit DESC preserved. Sort the already supplied ID list with charged memory; this is not an index-result materialization. |
| Default trace-ID ordered search without an explicit ID list | Required. Supply a bounded trace-ID candidate iterator and qualification path; do not silently exclude this common default because the old caller sets an incremental context flag differently. |
| Named index order, ASC/DESC, index-resolved predicates | Required when the index supplies ordered candidates; support all groups/stages through the global head merge and exact ID state. |
| Residual tag and span-ID criteria | Required through bounded qualification, preserving per-span correlation and all-span retrieval. |
| Standalone/distributed, multiple groups, projection/exclude_span | Required with the same logical contract and completion rules. |
| QueryRequest.trace=true, including BydbQL execution tracing | Initially UNIMPLEMENTED, rejected before Header or Scan. Unary tracing remains available. Do not use today's held-last-result diagnostic path. |
| A plan requiring an unavailable arbitrary/global ordering operator | UNIMPLEMENTED in preflight with a specific plan reason; never a whole-result fallback. |

Required plans may land incrementally in development, but their absence is a
release gap, not an undocumented exception. Supporting execution tracing later
needs a separately budgeted diagnostic representation; it cannot silently attach
an unbounded common.v1.Trace object to this pipeline.

## Public events and completion

One server-streaming call executes one query and may return many traces. The
conceptual response oneof is below; names and field numbers must be reconciled
with query.proto and the BydbQL envelope during implementation. These are event
contracts, not generated schema definitions:

| Event | Required content and meaning |
| --- | --- |
| Header | Resolved query semantics, effective row/byte caps and active-trace limit. Sent once before data. |
| SpanBatch | trace_id, result_position and complete spans with IDs, payloads and projected tags. One trace per batch, nonempty, bounded encoded size. |
| RecordFragment | Shared bounded record_id, record_kind, byte_offset, data, is_last and final total_bytes. The incrementally encoded span contains trace_id, result_position, span_id, projected typed tags and payload; none must fit the first fragment. Also used for oversized schema/control records. |
| TraceComplete | trace_id, result_position and emitted logical span_count. No later data or completion may reference this trace. |
| Progress / optional FinalStats | Delivery counters; FinalStats additionally carries completion reason, distinct nodes_queried and elapsed duration. Neither marks a trace complete nor substitutes for successful transport termination. |

Add STREAM_RESULT_SEMANTICS_TRACE_SPANS to the shared enum at the next unused
number (4 in this checkout; recheck when implementing). Trace Header always uses
it. Its contract is one complete logical trace per selected ID after grouping
by identity, assembling fragments and ordering by result_position, with the
selection/tie rules above. It explicitly permits interleaved wire order and
forbids provisional/replacement output. It does not claim that each message is
a unary Trace or advertise QUERY_EQUIVALENT for the old equal-key-run behavior.
Parity prerequisites for duplicate winners and selected results still apply;
the new enum must not conceal content differences. Measure and stream-model
enum values and meanings stay unchanged.

For all three models, max_chunk_bytes is a hard encoded-data-frame ceiling with
no oversized-row exception; shared server flags also cap native/public/control
frames and HTTP events. Trace max_chunk_rows counts complete spans in SpanBatch,
not traces or fragments. Header, progress, TraceComplete and FinalStats have
separately admitted control credit and obey the shared server ceiling; oversized
logical controls are fragmented too. A tiny request data quantum need not fit a
multi-group Header. Report effective data and control ceilings in the logical
Header, which must finish decoding before logical data begins.

FinalStats, when emitted, is the last application event on a successful producer
path and uses the existing EXHAUSTED / LIMIT_REACHED / SHORT_CIRCUITED meanings.
nodes_queried counts distinct data nodes across selection, probes and retrieval,
not Scan-call count. It carries completed trace/span and encoded-frame counters.
It does not contain trace_query_result: trace=true is explicitly rejected above.
Without FinalStats the client may not know the diagnostic stop reason, but OK
plus valid trace completions still means query success. A later transport error
overrides any received statistics. No mandatory QueryComplete is introduced.

A successful gRPC sequence is Header, any interleaving of data, TraceComplete and
progress events, optional final statistics, then transport EOF with status OK.
There is no required QueryComplete application message or mandatory success
trailer for trace gRPC. Empty results are Header followed by OK (and optional
statistics). Existing group gate information still appears in the header; a
successful gate short circuit emits no trace data. Failures retain existing status
mappings and terminate with non-OK, even after some traces completed.

```text
Header
SpanBatch(A, position=0): spans 1-100
                         # A's next storage read waits
SpanBatch(B, position=1): spans 1-50
TraceComplete(B, position=1, span_count=50)
SpanBatch(A, position=0): spans 101-150
TraceComplete(A, position=0, span_count=150)
gRPC EOF, status OK
```

TraceComplete(A) means all spans in A's query result have arrived after exact
deduplication; it says nothing about future ingestion. It is legal only after all
participating sources finish A successfully and every accepted span/fragment has
been sent. It cannot be inferred from another trace appearing or from progress.
Exactly one completion is required for each emitted trace. No empty completion
may invent an absent trace. Check span_count against completely delivered logical
spans, not fragment count. For exclude_span, IDs and projected tags still count as
spans, although raw payloads are omitted.

Clients maintain state by trace_id and result_position, process data on arrival,
and release payload/assembly state at TraceComplete. Keep a compact completed
identity/position record through the call to reject late data or repeated
completion; account for that query-lifetime client state separately. Successful query completion
requires OK and no open trace or incomplete span; OK with missing completion is a
protocol violation. An error before A's completion leaves A incomplete. An error
after B completes still fails the query; B's completion is not whole-query success.
Automatic retry after visible output is not provided: restart a query separately
and do not append retry events to the failed call.

HTTP and CLI output need an explicit terminal success/error envelope because a
closed body or file alone cannot distinguish success from truncation. Implement a
trace-specific HTTP forwarding adapter in banyand/liaison/http for the native
trace route and the trace branch of BydbQL. The existing server.go registers
generated gateway handlers; stock clean EOF does not synthesize this envelope.
Use a custom forwarding/route integration instead of relying on that behavior.
Preserve authentication, cancellation and middleware. Measure/stream routes adopt
the same shared fragment framing while retaining their own completion semantics.
Replace the trace path's receiveWholeChunks interceptor allowance of
math.MaxInt32 with a configured receive cap that covers its admitted data/control
events. For BydbQL, use the prepared statement's model dispatch rather than
adding a second statement parser. The shared size flags apply to all model paths.

The adapter forwards each event as it arrives and shares a metadata-only event
validator with bydbctl: identities/positions, active fragment offset/length/count
state, required tag presence, completed records and Header state. It does not
reassemble whole payloads/tags or retain every received span ID; exact content/dedup is the
producer's responsibility and the full test oracle checks it independently.
All validator maps/capacities and simultaneous protobuf/JSON/base64 buffers are
charged to an adapter budget. Reserve before growth; exhaustion cancels upstream
and emits an error if the connection is writable, never terminal success.

Only after upstream gRPC EOF with OK and no incomplete trace/span does the adapter
write one terminal success envelope and flush it. Non-OK becomes a terminal error
when writable; before body start it also uses the appropriate HTTP status. Any
disconnect/missing terminal envelope is failure, even after HTTP 200 or an earlier
TraceComplete. Verify this through the real gateway, not only a validator stub.
bydbctl uses the same rules for streamed file/stdout records and a nonzero exit
status on failure. This is a transport convention, not another query/mode.

### Large spans, tags and shared record fragments

Use SpanBatch for complete spans that fit the effective scheduling/message cap.
A larger span uses the [shared RecordFragment contract](shared-fragmentation.md),
including oversized tags, arrays, IDs and payload bytes. Offset/length describe
the complete encoded logical span, not just its payload. A bounded numeric
record_id identifies pieces; full model IDs and tags are inside the incrementally
encoded record, not repeated in an unbounded envelope. final total_bytes is
checked on is_last; it need not be discovered before the first piece is sent.
Reject overflow, gaps, overlaps, changed kinds, conflicting final lengths,
repeated starts, empty nonterminal pieces and data after the final piece.

Each logical span uses either complete-span or fragment encoding, never both.
Projection layout is fixed at planning time with explicit nulls, but its wire
representation and tag values may cross fragments. Large metadata is not a
frame-size rejection. Zero-payload and exclude_span results can still need
fragments when their tags are large. Consumers incrementally decode typed fields
and may write values to a file; rebuilding an entire Span is an explicitly
budgeted consumer choice. No server adapter may marshal or reassemble the whole
span merely to split it again. Oversized logical schema/control records use the
same framing layer. Public spans use the TraceSpan record kind and native spans
NativeTraceSpan; flush the record appender before any storage read that may block.
Oversized public controls other than headers and trailers still need an appended
[record kind](shared-fragmentation.md#record-kinds).

Use at most one open fragmented span per active trace, with a bounded number of
active traces. Within that trace, finish the open span before starting another
logical span; another trace may run between any two fragments. The public sender
applies a byte/frame quantum Q: each data message
fits Q including its envelope, and after each data message it selects the next ready
trace in round-robin order. Q respects max_chunk_bytes and transport message caps.
If even the bounded fixed framing envelope cannot fit, fail rather than silently
exceed Q. Large variable-length IDs/tags are carried inside fragments. Choose
and report a concrete Q before benchmark runs; do not tune it after seeing results.

Example with a 16 MiB prompt or tag on A and a 256 KiB encoded-message cap
(A/prompt labels are explanatory; the envelope carries a numeric record_id):

```text
RecordFragment(A/prompt, offset=0, ...)
SpanBatch(B): small spans
TraceComplete(B)
RecordFragment(A/prompt, offset=next_offset, ...)
...                         # offsets count encoded logical-record bytes
RecordFragment(A/prompt, ..., is_last=true, total_bytes=...)
TraceComplete(A)
```

This permits interleaving between messages. It cannot interrupt a gRPC Send
already blocked on network flow control, and a stopped client eventually stops
all traces. Do not promise a fixed wall-clock latency when the network or all
worker slots are stalled. Native inter-node frames must also respect a bounded
quantum; fragmenting only at the public handler leaves an internal giant-message
stall intact.

Use the common --streaming-max-frame-bytes flag (proposed default 2 MiB) for
trace, stream and measure, plus --streaming-http-max-event-bytes (2 MiB) for
actual HTTP JSON envelopes. Define independent effective native/public data caps
from the configured ceiling, applicable request/Scan cap, sender/receiver limits
and memory-derived output allowance. Count enclosing StreamQueryResponse,
BydbQL or ScanResponse and codec overhead before fragmenting. Caps need not be
equal: liaison may incrementally transcode/re-fragment without rebuilding the
span, charging input/output overlap. Controls have separate credit but obey the
same server/transport ceilings, fragmenting large metadata when necessary.
The current queue client receives up to 32 MiB (pub/client.go); the liaison
server's 16 MiB defaultRecvSize bounds incoming public requests, not client-side
response reception. Neither is an automatic public-client receive negotiation.
Set and record actual per-hop caps, including gateway gRPC reception and HTTP
encoding expansion. Clients must configure a response receive cap >= Q_public.

Record fragmentation does not automatically make storage decoding incremental.
A compressed block or current span decoder may require a larger allocation than
Q. Admit the actual minimum decoding unit before reading/decompressing it, charge
any retained span backing buffer across fragment sends, and reject units that
cannot fit. Supporting a payload larger than that unit's admitted memory requires
an incremental decoder or separately designed bounded spill path. Do not claim
fragmentation removes that limitation or omit oversized spans with a warning.

These are application messages above gRPC, not HTTP/2 DATA frames. Keep the
server-streaming RPC shape; bidirectional streaming does not allow a client to
receive part of one giant protobuf message. The [shared transport contract](shared-fragmentation.md#relationship-to-grpc-and-http2)
defines exact message-body accounting and pre-encoding reservation, backed by
the [gRPC research](grpc-fragmentation-research.md).

## Internal execution, source completion and ownership

Use one owned event iterator module for standalone and distributed execution:
Next(context) yields a bounded batch/fragment or an explicit EndTrace; Close
releases its owned resources. Errors and EOF are distinct from EndTrace. Each data
event owns a memory charge until its consumer releases it. Internal adapters carry
this contract without assembling model.TraceResult or InternalQueryResponse
objects containing a whole trace.

Add the candidate Scan topic described above and implement/integrate the
trace-span retrieval topic from PR #1577 with versioned native codecs. The initial
retrieval implementation uses bounded per-trace Scan calls, not a multiplexed
response whose per-trace flow control is unspecified. Requests carry the retained
view handle, selected ID, projection/layout and byte/item credits. Register both
topics' suppliers, codecs and dispatch/operation entries explicitly; this checkout
does not already provide them. Unary's existing TopicTraceQuery stays independent.
Preflight checks all plan shapes, schemas, projections, frame versions and initial
resource limits before Header. READY must not require exhausting the index or
retrieving all spans. Unknown future ID/cardinality/decode sizes can still fail
during execution. There is no opt-in header or silent old-topic fallback.

The candidate protocol must include an idempotent RELEASE_VIEW operation and
acknowledgement, handled through the internal request transport. Give retained
views a query-scoped lifetime separate from individual candidate/retrieval RPCs,
with deadline/idle-lease cleanup and explicit release by the liaison. Closing a
candidate Scan after the quota must not invalidate ongoing retrieval; cancelling
the query must reclaim all its views. Admission bounds their count and metadata.
If the coordinator disappears, lease expiry reclaims them; an expired handle on
a later call is an error, never an implicit reopen against changed data.
Renew the query-scoped lease while the caller remains active, including during
intentional payload backpressure, through bounded control traffic independent of
blocked data queues. The lease is a failure-cleanup mechanism, not a fixed total
query-duration timeout. Renewal failure terminates the query; it must not extend
the caller's deadline. Test expiry after coordinator loss and cancellation races
with in-flight retrieval/release.

Per-source retrieval supports READY, bounded BATCH/FRAGMENT, and END_TRACE with
trace identity. END_TRACE certifies that source's complete contribution, including
all selected groups, stages, parts and completion segments; it is not global
TraceComplete. A source with no contribution still explicitly completes its work.
Require successful source EOF as well as END_TRACE on each per-trace Scan before
public TraceComplete. A future multiplexed transport needs an explicit equivalent
per-trace success/credit contract; it is not an alternative implementation assumed
by these gates. A later error elsewhere still fails the query without making a
prior trace completion whole-query success. Reject missing/duplicate readiness/completion,
unknown trace IDs, malformed frames and data after END_TRACE.

Do not implement one serial iterator that waits inside A.Next while ready B data
is inaccessible. Admit K active trace tasks, with independent bounded source
readers and ready queues, and a fair sender. Independent per-trace Scan calls keep
one full A queue from hiding B's already received data. Bound the total
number of source tasks as well as K, including nodes, groups and stages. Reserve
worker/read capacity for separately admitted traces; A cannot consume every slot.

After A's source completes, its task yields to other traces even if A's next
source is blocked. Only wait for the source currently eligible to supply a winner
for that trace. Independent B can progress. If every admitted trace is stalled,
a later unadmitted trace waits for capacity; there is no unlimited bypass promise.
Do not launch unbounded tasks or accumulate payloads to bypass this limit.

Separate selection and retrieval credits so a full selected-ID queue pauses index
advancement without holding the capacity needed to drain existing retrievals.
Reserve minimum framing/completion capacity and schedule control events fairly;
a full data queue must not deadlock completion or resource release. All queues
are bounded by bytes and items. Cancellation, deadline and first fatal source
error close both phases and all active/queued work. Local backpressure pauses must
not be misclassified as remote idle failures; genuinely stalled reads still obey
idle/deadline policy.

### Retention points to replace

| Existing location | Required change |
| --- | --- |
| Secondary-index execution and trace-ID selection | Yield qualified IDs and final order incrementally; bound cursor heads, dedup state and queued IDs. No full candidate-list collection. |
| Storage queryResult.Pull/loadTraceCursors and orderedTraceSource.next | Separate existing index windows from payload cursor loading; admit per-trace probes/reads under K, then incrementally traverse blocks with charged cursors/decode units. |
| traceTagFilterIterator and traceMergePlan/sortableTraceResults | Move residual qualification into phase one; replace whole-trace look-ahead with per-trace events, including standalone multi-group. |
| processTraceResults, traceFrameBuilder, scanTraceResults and traceChunker | Native bounded batches/fragments and explicit source completion. |
| traceStreamMerge.collectRun and distributedTraceLimit | Per-trace winner state and bounded scheduling; select/count distinct traces before payload retrieval. |
| buildInternalTrace, buildTracesFromInternal and relayTraces | Forward owned events without reconstructing complete traces. |
| Public/BydbQL/HTTP/bydbctl adapters | Handle interleaved identities, positions, fragments and completion; serialize sends through one fair sender. |

## Exact deduplication without cross-trace blocking

Dedup identity is (trace_id, span_id). Span IDs are not globally unique. Use one
exact seen-ID set per active trace, owned by the liaison or standalone coordinator;
its trace ID is implicit in the owning state. Keep payload bytes out of these sets.
Own ID bytes so a small ID does not pin a large decoded block.

Freeze winner precedence: ascending node name, then requested group order, then
existing local part/cursor encounter order. For each trace, drain a higher-priority
source before accepting unique IDs from a lower-priority source. Arrival timing
must not choose the winner. Independently schedule different traces.

For example, node N1 and node N2 both hold A/s1 with different payloads. If N1 has
higher precedence and is delayed, N2's A/s1 cannot be emitted. This does not prevent
B/s1 from being emitted when B's own winner conditions are satisfied. B's s1 is
not a duplicate of A's s1. No faster-source substitution or eviction is allowed.

Scatter selects all active nodes matching the request's selectors (all registered
nodes if none are supplied); it does not inherently choose one fastest replica
per trace. Multiple selected nodes can therefore contain copies. If N1 is the
highest-priority contributor for A and B and N1 stalls globally, both traces may
wait. Interleaving isolates independent work, not a shared dependency. Benchmark
this separately from blocking only A's read, and retain bounded queues while all
slots wait. Do not accept N2 speculatively based on an assumed identical replica:
without establishing N1's winning bytes, even a hash comparison is not available.
The old merge also reads sources in node-name order within equal-key runs; do not
claim this is a new determinism penalty without measuring the matched old path.

Incrementally read the span record's canonical identity prefix, which may cross
fragments. Reserve full ID-set growth and decide keep/drop before forwarding;
pause upstream and retain only charged prefix/identity state until that decision.
If kept, forward that prefix and the remaining record from the same source;
never combine pieces from different
copies. If dropped, discard that copy through its end without buffering it.
Failure midway through a winning span fails the query; do not switch replicas
mid-payload. Complete spans use the same decision. Count the logical span only
when its complete batch entry or final fragment is successfully sent.

Release a trace's span-ID set only after all contributions end and its public
TraceComplete is sent; on errors/cancellation release all query-owned state.
Expected lookup/insertion is O(1) per span, using exact equality despite hash
collisions. Dedup memory is O(sum of unique span IDs in active traces), not constant
memory. Query-lifetime trace-ID selection state is additional. If either cannot
fit, fail cleanly rather than forgetting IDs or approximating uniqueness.

Existing merge code may preserve duplicates inside its first source entry while
suppressing later copies, and unary ties/local multi-group handling may differ.
Resolve these as explicit prerequisite correctness fixes before claiming parity.
Test identical/conflicting copies within the first entry, later entries, replicas,
groups and stages. Record baseline revisions; never silently normalize a faulty
oracle or label unequal winning payloads QUERY_EQUIVALENT.

## Memory, counters and configuration

The protector determines whether the proposed footprint fits; it does not discover
an optimal concurrency level. Configure maximum active traces K, source tasks,
selected-ID queue capacity, per-trace queue bytes, decode/read-ahead caps and Q.
Admission can lower effective K before output if necessary and reports it in the
header; once active, it must not admit work without reserved capacity. K=1 is valid
but provides no cross-trace bypass. Concurrency tests must reserve for K>=2.

Budget all retained capacities and transient overlap before allocating:

```text
selection cursors + exact trace-ID state + queued selected IDs
+ sum(active traces' span-ID sets and source metadata)
+ bounded decode / input / prefetch / output / transport buffers
+ encoding overlap and completion/control reserve
```

The trace-ID term includes positive, skipped, absent, negative and in-flight
qualification entries keyed by retained view/source as needed, expiry structures
and their capacities. The source term includes retained read-view handles,
incremental tag parser state, any tags retained for query operators, and keep/drop state for the remainder of
a duplicated fragmented span. Charge these while draining a dropped copy too;
dropping its payload does not remove its parser/cursor state.

Account for gateway/CLI validation separately from the producer lease: active
fragment/trace state, completed identity/position records, input message and
simultaneous JSON/base64/output buffers. The HTTP gateway is server-side process
memory and belongs in its memory gate. Client completed-record state grows with
returned traces even when active payload buffers are bounded. Do not describe the
entire consumer as constant-memory or omit these terms from reported totals.

The sum must fit each process's actual query lease. K alone is not a byte bound,
and small wire chunks do not bound a retained large decode buffer. The storage
writer's 2 MiB target is not a universal maximum after large spans or compaction.
Measure actual block sizes in fresh and compacted layouts. Charge transfer/refund
and pool ownership explicitly, including release on send failure. Process RSS and
transport overhead remain separate measured quantities.

Offset/limit and rows_sent/stats.rows count logical traces; completed-trace counters
advance after TraceComplete sends. Add separately named completed-span and payload
byte counters if needed. max_chunk_rows counts complete spans in a SpanBatch;
fragment/control events do not consume extra logical rows. Each event obeys its
admitted data or control cap. Report data/control frame counts separately, and distinguish raw
payload bytes from protobuf/native/HTTP encoded bytes. An optional final statistics
event is not required to establish gRPC success and cannot mask a later error.

## Verification and delivery

The companion [test and benchmark plan](trace-span-benchmark.md) specifies
reproducible scenarios and gates. Implementation tests must cover these invariants:

1. Phase-one prefix barrier: retrieve and emit an already selected trace before
   the remaining index scan is released; bounded ID queue stops read-ahead.
2. Span 900 qualifies A: return all 1,000 spans; no-match trace returns none.
   Repeat with index-resolved and residual matching passes, plus span-ID criteria.
3. A read barrier with K>=2: B produces data and TraceComplete while A remains
   blocked, then A completes after release. Repeat across storage, node and liaison.
4. Delayed higher-precedence copy of A blocks lower-priority A output, but does
   not block independently eligible B. Same span ID in A and B survives in both.
5. Large fragmented A plus small B: B is served on its next ready scheduling turn.
   A barrier inside an already blocked Send correctly blocks B until release.
6. Paused client and full active slots: all queues stay bounded, selection pauses,
   and cancellation releases both phases and all leases without a deadlock.
7. Logical ordering/offset/limit remain correct despite B completing before A;
   repeated candidate IDs across index pages/stages are never selected twice.
8. Validate exact fragment offsets, final length, incremental typed tags, one encoding per
   span, one TraceComplete, count agreement, no data after completion, and errors
   after some traces completed. OK with missing completion is a protocol failure.
9. Standalone multi-group, distributed copies, native/OTLP payloads, projection,
   exclude_span, segment completion, retained stages and unsupported-plan preflight.
10. A span payload, single tag, field/array, ID or schema exceeds the wire cap but
    fragments fit and the actual storage/operator units are admitted: exact typed
    values arrive. Test tag-only oversized spans and exclude_span. Actual decode
    or operator units exceeding the budget fail before unbudgeted allocation,
    with no omissions or OOM; metadata is not rejected merely for crossing a frame.
11. Forced trace-ID hash collisions preserve distinct full IDs. Safe frontier
    eviction checks all sources, ASC/DESC and equality; unknown bounds retain
    identity. Repeated rejected hits perform one qualification per retained view.
12. Selected/negative-ID state can exhaust its lease after visible output: return
    RESOURCE_EXHAUSTED, stop all phases and never emit a terminal success record.
13. Missing candidate before position assignment is skipped; read-view/data loss
    after assignment fails without successful gaps, page refill or renumbering.
14. A globally delayed highest-priority source can stall every active trace;
    memory stays bounded. This is distinct from independent B bypassing A.
15. Verify TRACE_SPANS, trace=true preflight rejection, optional FinalStats,
    separate data/control caps, and actual HTTP clean EOF versus truncation/error.
16. Compare ordered-query first-complete-span latency with the existing incremental
    ordered baseline on its 20-span/128-byte corpus, using fixed first-query and
    warmed-sample gates. Do not call an inherited improvement a new result.

Update trace/BydbQL protobuf response definitions and comments, shared-option unit
comments, native codecs, repository-generated bindings, all adapters and client
guides in their implementing PRs. Remove assumptions that a TraceChunk is a whole
trace, that arrival order equals result order, and that all models require the
same success trailer. Preserve unary and model query semantics; measure/stream
adopt the shared framing/flags through their own implementation workstreams.

Implement selection/qualification and native owned readers first, then per-trace
merge/dedup/scheduling, then public adapters and documentation, with focused tests
in each change. The release requires the entire pipeline and the benchmark gates;
a single-ID reader or handler-only fragmentation is not completion of this design.

## Implementation tracking

The BanyanDB-only parent is [#14395](https://github.com/apache/skywalking/issues/14395)
with four implementation workstreams. The table below defines their revised scope;
the issue bodies should follow this contract instead of the superseded single-ID
opt-in proposal.

| Child | Revised deliverable |
| --- | --- |
| [#14397](https://github.com/apache/skywalking/issues/14397) | Streaming index/qualification and selected-ID handoff; retained view/release protocol; incremental all-span retrieval, native bounded frames/fragments, source completion, standalone multi-group and ownership. The single-ID reader proposed in PR #1577 is a prerequisite to inspect/integrate, not already present in this checkout. |
| [#14398](https://github.com/apache/skywalking/issues/14398) | Exact per-trace dedup and prerequisite parity fixes, final logical selection/pagination, bounded active-trace scheduling, fair interleaving and global TraceComplete. |
| [#14399](https://github.com/apache/skywalking/issues/14399) | Shared RecordFragment schema, maximum-frame flags and adapters; trace response replacement with fragmentable tags/payloads/schema, positions/completion, BydbQL/HTTP/bydbctl, bindings, comments and guides; no opt-in mode. Stream/measure activation remains in their model trackers. |
| [#14400](https://github.com/apache/skywalking/issues/14400) | Deterministic two-phase, multi-trace stall/fragment/cancellation tests and large-prompt benchmarks with source and memory evidence. |

Native tag fragmentation belongs to #14397; fair scheduling of large-tag fragments
belongs to #14398. #14400 includes metadata-only large-record cases and shared
cross-model frame-boundary fixtures. See [shared ownership](shared-fragmentation.md#acceptance-and-implementation-ownership)
for stream/measure adoption and the issue-body updates to publish with this design.

Each child owns its focused correctness and resource tests. Larger trackers may
need sequential reviewable PRs; this document neither creates more issues nor
queues automation. OAP and external client changes remain excluded.

Continue [PR #1577](https://github.com/apache/skywalking-banyandb/pull/1577) as the
single-ID native-reader foundation. Its initial scope does not need to expand to
the entire pipeline in one PR. Review its block ownership, memory accounting,
cancellation and native Scan tests on their own merits. Follow-up changes under
#14397 add streaming selection/qualification, shared retained views and native
record fragmentation including tags. Merging that foundation alone must not close #14397 or
claim completion of this design; the public replacement remains gated on all four
workstreams.
