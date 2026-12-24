# Span-level trace streaming with explicit completion

Status: proposal, not implemented. Extends the whole-trace contract in
[Public query protobuf](public-query-protobuf.md) and addresses
[SkyWalking #14395](https://github.com/apache/skywalking/issues/14395).
The existing contract remains authoritative until this enhancement ships.

## Goal and initial scope

Opening one long trace should deliver complete spans before all of that trace's
payloads have been read. For example, 1,000 spans with 256 KiB payloads contain
about 250 MiB of raw data. A client processing them one at a time should not need
one 250 MiB message, and the data node and liaison should not retain that entire
payload. Exact deduplication still needs memory proportional to distinct span IDs.

Issue #14395 needs this for OAP's single-trace lookup, for native SkyWalking and
OTLP traces. Listing traces can continue using whole-trace streaming. The first
version therefore supports exactly one selected trace ID, including its copies
across distributed nodes, groups and selected lifecycle stages. It does not add
live subscription semantics or reconstruct data outside normal query retention.
Implementation tracking here covers BanyanDB, its public interfaces, bydbctl and
repository-owned tests/documentation. OAP and external client-library changes
are outside these implementation issues.

This is a narrower first version than a general fragmenting trace-list query.
Neither span ordering nor start-time sorting is promised. The client can build a
tree as spans arrive; changing span order must not change duplicate winners.

## Compatibility and explicit partial/final markers

Keep the existing RPC, route, request messages and existing field numbers. Whole
traces remain the default for unary Query and StreamQuery without opt-in. The
proposal adds one optional response field to the existing public Trace message:

```protobuf
message Trace {
  repeated Span spans = 1;
  string trace_id = 2;
  // Present only in negotiated span delivery: true while unfinished,
  // false on the final part. Absence retains the whole-trace contract.
  optional bool partial = 3;
}
```

This is an additive API change, not an unchanged protocol. The previous draft
used only a successful trailer to identify the final part. That avoids a field
addition but does not give the explicit mark requested by #14395. Reusing an
unrelated existing field or an unmarked empty Trace would be ambiguous. The small
addition is the proposed tradeoff; no schema or generated code changes are made
by this design document. Verify field-number availability when implementing it.

An older client remains compatible because it never requests fragments. Ignoring
an unknown field alone would not make it safe to consume fragments, so opt-in and
acknowledgement are still mandatory. Updated clients must check field presence,
including explicit false in protobuf and HTTP JSON; missing partial in negotiated
mode is a protocol error, not an implicit final part.

Proposed gRPC request metadata is `banyandb-trace-chunking: spans-v1`. The server
acknowledges the exact value in initial response metadata before StreamHeader.
Absence selects whole-trace mode. Unknown values are INVALID_ARGUMENT. Unsupported
plans or missing node capability are UNIMPLEMENTED before acknowledgement or
result data. Ordinary schema/group gate outcomes retain their existing contract;
mode validation does not turn a failed group gate into a successful result.

An older server may ignore the metadata. A client requesting spans-v1 must cancel
if acknowledgement is absent and report that negotiation failed. It may separately
choose to retry whole-trace mode. A missing header can also mean that a proxy
stripped it; it does not prove that the server is old. Do not silently fall back.

For HTTP, map the dedicated request and response header
`BanyanDB-Trace-Chunking` explicitly in both incoming and outgoing gateway matchers.
Keep existing identity/header handling intact; do not enable arbitrary metadata
forwarding. Test actual gateway header spelling, optional-field JSON presence and
browser CORS exposure. Fail before HTTP 200 where the gateway permits it; errors
after a response has started use the existing terminal error envelope, never a
success trailer.

BydbQL trace streaming forwards the opt-in and acknowledgement and applies exactly
the same eligibility rules. Native measure/stream and BydbQL statements for those
models reject this option and never acknowledge it. Updated Go/Java clients and
bydbctl consumers need explicit opt-in and fragment handling; regenerating protobuf
bindings alone does not make a consumer fragment-aware. This implementation adds
the bydbctl option and documents the consumer contract. It does not include OAP or
external client-library implementation work.

## Eligibility and filters

Check the analyzed plan, including every local plan, before acknowledging:

| Condition | spans-v1 decision |
| --- | --- |
| Criteria provably selects one exact trace ID in every participating schema; trace-ID order | Supported, including ASC/DESC where accepted by the planner. |
| Multiple distributed groups/nodes/stages for that same ID | Supported; all contributing sources participate in completion and deduplication. |
| Standalone, one group | Supported through the same incremental iterator and dedup module, without the network hop. |
| Standalone, multiple groups | Initially UNIMPLEMENTED: current local group merge can return separate entries for one ID; do not silently change their pagination. |
| Projection or exclude_span=true | Supported under the same eligibility rules; IDs and projected tags remain complete. |
| Residual post-decode tag predicate or span-ID predicate | Initially UNIMPLEMENTED, including in exclude_span mode. |
| QueryRequest.trace=true (query execution tracing) | Initially UNIMPLEMENTED; the current proto/held-last-chunk execution path is not span-incremental. This is unrelated to native versus OTLP span payloads. |
| Multiple IDs, range/list queries, or any index/key order | Initially UNIMPLEMENTED, even when StreamResultSemantics is QUERY_EQUIVALENT. |

Require an actual single-ID proof from analysis, not limit=1 or a superficial
search for an equality inside an OR expression. An absent/empty order_by index
must select the trace-ID plan (`sortByTraceID`); the semantics enum alone is not
an eligibility test. TRACE_EQUAL_KEY_RUNS remains outside this proposal.

Today `traceTagFilterIterator.Next` tests whether any span matches and then returns
the whole trace. Suppose only span 900 of 1,000 matches `kind=error`: the server
cannot emit spans 1-899 before knowing whether the trace qualifies. A pure ID
lookup can have a filter wrapper with no residual predicate; eliminate that
tautological wrapper and preserve its empty-result handling. Reject genuine
post-filters before payload delivery. Supporting them later needs a separate
tags/IDs matching pass followed by a payload pass over the same retained snapshot,
with its extra reads and memory charged. It is not implemented by filtering each
output fragment independently.

Preserve time-range selection, completion-window widening, projections and stage
selection for eligible lookups. A multi-hour conversation is complete only within
the existing query/retention rules. Select and retain the required segments and
parts, including completion tables, and release their references exactly once;
do not interpret end-of-trace as permission to omit an unvisited stage or segment.

## Public fragment and completion contract

Each data fragment contains exactly one Trace for the selected ID. Each Span is
complete. Nonfinal data fragments are nonempty and carry partial=true. The final
fragment carries partial=false and may contain the last spans:

```json
{"chunk":{"traces":[{"trace_id":"agent-A","partial":true,"spans":[{"span_id":"prompt-1"},{"span_id":"reply-1"}]}]}}
{"chunk":{"traces":[{"trace_id":"agent-A","partial":true,"spans":[{"span_id":"prompt-2"}]}]}}
{"chunk":{"traces":[{"trace_id":"agent-A","partial":false,"spans":[{"span_id":"reply-2"}]}]}}
```

Payloads and tags are omitted here. If the flush deadline already sent the last
available spans while sources were still running, the server may send exactly
one explicit completion fragment with the same ID, partial=false and no spans.
This is a documented control record, not a span or an additional trace. It avoids
holding back a payload merely to discover whether another unique span exists.
Never send an empty partial=true fragment, an empty completion for a trace that
emitted no spans, another final fragment, or data after completion. An absent
trace produces no fragments and rows=0. One-part results have partial=false.

partial=true means the entry is unfinished and needs a later final marker if the
query succeeds; that marker need not contain more spans. The final marker is sent
only after all participating sources have ended the trace and completed
successfully. Progress is never a final marker. A client may process spans on
arrival, but overall query success still requires the trailer and successful
transport termination. An error after a final marker still fails the query; a
disconnect before the marker leaves an incomplete trace. Clients that reassemble
one object explicitly accept memory proportional to that trace's payload.

## Internal transport and completion

Use a new internal Scan topic, provisionally TopicTraceSpanQuery, with its own
request supplier, native response codec and listener registration. Reuse
ScanRequest/ScanResponse and the existing QueryRequest body without changing their
protobuf fields. Register the topic in every dispatch, codec and operation map;
leave TopicTraceQuery and its frame version untouched. Old nodes reject unknown
topics instead of accidentally executing whole-trace queries. In-process calls
carry the selected mode through context, similarly to bus.WithChunkLimits.

The new topic carries versioned native control records and bounded span batches:

| Record | Meaning |
| --- | --- |
| READY | Node has validated mode, local plan, projection and resource admission for this query. Carries frame version, selected ID and projection layout; it precedes payload decoding. |
| BATCH | Complete spans for the selected ID, with source/group identity and bounded columnar tags/payloads. No whole-trace reconstruction. |
| END_TRACE | Node has exhausted all its contributing groups, parts and completion segments for this ID. Carries whether any eligible spans existed; no payload is required. |

Scan's successful final response/EOF completes the source. END_TRACE alone does
not mask a later error. A node with no match still sends READY and END_TRACE, then
ends successfully. Heartbeats retain their existing empty-body meaning and are
not READY, data or trace completion. A missing/duplicate READY, invalid version,
wrong ID, malformed lengths, or BATCH after END_TRACE is a protocol failure.

Open every selected Scan and validate its READY before publishing the in-process
StreamPlan, public acknowledgement and StreamHeader. Today dquery emits StreamPlan
before Scatter; that sequence must change for spans-v1. Recognized unknown-topic
or unsupported-capability responses map to UNIMPLEMENTED; preserve ordinary query,
admission and transport errors. Close all opened scans on any failure. Standalone
performs equivalent local preflight. Planning/handshake obey cancellation and the
request deadline; node heartbeats prevent idle timeout while handshaking but cannot
count as capability confirmation. No public progress precedes StreamHeader.

After READY a node can produce only within bounded, charged transport/prefetch
capacity while another node is still opening. Include that capacity in admission;
preflight is not permission to accumulate speculative payloads. The new topic
always uses its native codec, independently of the old topic's raw/proto flag.
Do not route spans-v1 through the execution-tracing proto fallback.

## Incremental execution and duplicate winners

Use one internal iterator interface with owned Batch and EndTrace events, an
error result, and Close. A batch carries its charge and projection layout; EndTrace
is distinct from iterator EOF and from network success. Ownership transfer and
release are part of the interface. Every operator on an eligible path must consume
these events incrementally; a whole-trace adapter is not an allowed fallback.

The implementation inventory includes all of these current retention points:

| Location | Current whole-trace behavior to replace/bypass in spans-v1 |
| --- | --- |
| Storage lookup/ordered scan | queryResult.Pull/loadTraceCursors and orderedTraceSource.next can prepare a trace or trace window before yielding. Walk selected blocks progressively and budget metadata/cursors. |
| Local logical operators | traceTagFilterIterator and traceMergePlan/sortableTraceResults hold whole entries, including one-trace look-ahead per group. Eliminate tautological filters, reject residual ones, and traverse group sources incrementally. |
| Query processor | processTraceResults, traceFrameBuilder, scanTraceResults and traceChunker accept or assemble whole model.TraceResult values. Replace their span-mode path with bounded native batches and explicit end events. |
| Distributed merge | traceStreamMerge.collectRun and distributedTraceLimit accumulate/count whole traces. Drain sources by precedence, deduplicate per span and count only completed entries. |
| dquery and public handler | buildInternalTrace/InternalQueryResponse and buildTracesFromInternal/relayTraces reconstruct entries and resultStream counts each row. Forward owned span batches to a fragment-aware emitter. |
| Standalone | executeQueryStream currently selects a proto body. Use the local incremental path for eligible single-group queries; do not retain the old whole-entry adapter. |

For duplicate winners, preserve the current whole-trace streaming cross-node
precedence: ascending node name, independent of arrival time. Within a node,
enumerate group sources in request group order, retaining each local reader's
existing part/cursor encounter order. Freeze the source list for the query. Drain
one source's selected trace to completion before emitting unique spans from the
next source. On the liaison, higher-priority node A is drained before node B;
within A, the same rule applies to its group sources. Lower-priority sources may
prefetch only bounded charged batches, then backpressure must stop them.
Transport idle detection must distinguish a stalled remote read from a read
deliberately paused by local backpressure. Waiting for A must not falsely time out
a healthy B whose bounded queue is full; request cancellation/deadlines still
apply to both. Exercise this with a trace taking longer than the idle interval.

Example: A and B both contain span X, but A is slow. Emit A's earlier available
spans while it scans; do not emit B's X until A ends. If A contains X, its complete
payload and projected tags win; otherwise B's X may be emitted. A slow
higher-priority source can therefore delay useful results from lower-priority
sources. The latency benchmark must distinguish this required wait from buffering
an entire trace on A. Do not change winners to improve time to first span.

The reference algorithm is an exact hash set keyed by span ID, owned by the query
coordinator: the liaison in distributed mode, or the local emitter in standalone
mode. The selected trace ID is fixed, so it need not be repeated in each set key.
Data nodes stream their ordered source batches without adding a second full-trace
dedup set for this feature; the coordinator suppresses copies within a batch,
across batches, and across nodes/groups/stages using the same rule.

```text
seen = empty exact set
for source in fixed winner-precedence order:
    for each bounded batch from source:
        for span in batch:
            if span.id is in seen:
                discard this copy
            else:
                reserve memory for the ID and any set growth
                insert an owned copy of span.id into seen
                send the complete span through the bounded output buffer
    require END_TRACE and successful source termination
send the final trace marker, then release seen
```

For example, A contains `[s1, s2]` and B contains `[s2, s3]`, with A first in
precedence. Send A's s1 and s2 as they become available; after A finishes, discard
B's s2 and send B's s3. Even if B arrives first, A's s2 wins. The set progresses
from `{s1}` to `{s1, s2}` to `{s1, s2, s3}`. A repeat inside A is also discarded.
Payloads can be released after the bounded consumer/send finishes; they are not
retained in seen. Own the stored ID bytes so a short ID cannot pin a large decoded
batch buffer after that batch is released.

Hash collisions must use exact ID equality, never a fingerprint-only decision or
a probabilistic filter. Keep IDs until the trace ends: a distant replica copy can
repeat an early span. Charge map capacity and retained ID bytes before allocation,
and release them on success, failure or cancellation. Expected lookup/insertion
time is O(1) per input span; dedup memory is O(unique span IDs), plus bounded payload
buffers elsewhere. It is not constant memory. If the ID set itself cannot fit the
query lease, fail cleanly without a success trailer rather than evict IDs and risk
duplicate output.

There is a prerequisite for claiming parity: current collectRun accepts its first
entry unchanged, and mergeTraceResultSpans only suppresses repeats when merging
later entries. Also, unary equal-key heap traversal and local multi-group merging
must not be assumed to have the same tie behavior as the streaming merge. Before
implementation is accepted, test identical and conflicting duplicates within the
first entry, later entries, groups, replicas and stages against both baselines.
If reachable legacy results retain repeated IDs or choose a different winner,
resolve and document that shared correctness discrepancy as a prerequisite fix
tracked with the liaison/deduplication work, with its own tests and before/after
baseline revisions. Do not normalize the
oracle silently, preserve duplicate output in spans-v1, or label unequal content
QUERY_EQUIVALENT. Default-path bug fixes are not implied by this proposal. This
release prerequisite reconciles #14395's each-span-once requirement with parity.

The projected tag layout is fixed from the analyzed request projection before
READY/first payload, shared by every source, with explicit NullTagValue for a
missing projected value. Preserve projection order and typed tag values. Do not
discover new output columns from a late batch or amend an earlier span. Validate
schema compatibility during planning using existing rules. The oracle compares
unique spans by ID, payload and the complete projected tag sequence including
explicit nulls; it does not require a span delivery order.

## Limits, statistics and memory ownership

- offset, limit and effective_limit count logical traces. For a single-ID lookup,
  offset>=1 yields no result; limit=0 retains the existing default, not unlimited.
  limit=1 must not stop after its first fragment. Increment completed trace rows
  only after the public final fragment is sent, and apply LIMIT_REACHED only at a
  complete entry using the existing termination-reason rules. No next trace is
  needed to establish completion because internal END_TRACE is explicit.
- In negotiated spans-v1, max_chunk_rows counts payload spans. The acknowledgement
  declares that unit and StreamHeader reports the effective settings. Completion
  control records contain zero spans; they still count as a chunk and encoded
  bytes. Default clients retain trace-row units. Progress rows_sent and stats.rows
  count completed traces, so they may stay zero while prompt bytes are arriving.
- max_chunk_bytes targets the fully serialized response including flags, wrappers
  and tags. Never split Span.span. An oversized span may travel alone only if it
  fits admitted memory and all applicable message limits; otherwise fail with
  RESOURCE_EXHAUSTED. Client receive limits are not automatically known to the
  server: clients configure their target/receive cap, and either end can fail a
  too-large message. Total trace size may exceed that cap while each message fits.
- Flush available spans on the existing deadline, using the explicit empty final
  marker if needed later. Backpressure and cancellation reach storage mid-trace.
  Do not wait for all sources to finish merely to mark the first payload final.
- Reserve before allocation for retained capacities, selected-table/cursor
  metadata, IDs, tags, compressed/decompressed blocks, batches, queued frames and
  temporary decode/encode overlap. Transfer/refund charges with ownership, including
  error paths and transport sends. Record transport/pool overhead separately where
  it is process-owned; it still appears in process memory gates.

The intended retained memory is bounded decode/input/output/prefetch buffers plus
active metadata and exact dedup state, not all prompt bytes in the trace. Metadata
must itself fit admission; do not eagerly clone every block cursor. Storage uses
maxUncompressedSpanSize=2 MiB as a target. The initial writer checks the threshold
before adding the next span, so one large span can overshoot it. Compaction can
combine whole blocks and raw-copy existing ones; 2 MiB plus one span is not a
universal decode-memory bound. Measure actual blocks and tag/ID buffers in both
fresh and compacted layouts. Reject oversized decoding units before unbudgeted
allocation rather than hiding them behind a small outgoing chunk size.

One complete span and the minimum storage decoding unit remain lower bounds.
This enhancement helps a 250 MiB trace made of 1,000 spans of 256 KiB; it does not
stream a single 250 MiB Span.span in smaller pieces. Byte-level fragmentation
would need a separate identity/offset/finality contract. Never reuse the same
span_id for partial raw-byte pieces under spans-v1.

## Verification and delivery

Follow the [agent conversation benchmark](trace-span-benchmark.md). Required
correctness and integration checks include:

- Default behavior, unknown/missing acknowledgement, missing partial presence,
  new client/old server, old data node, READY validation, HTTP and BydbQL handling.
- Eligible single-ID native SkyWalking/OTLP payloads, single/multiple distributed
  groups, replicas/stages, standalone single group, projections and explicit nulls,
  missing ID, offset, limit, exclude_span and every declared rejection.
- First-entry and later-entry duplicate fixtures, differing duplicate payloads,
  source precedence and baseline parity after the prerequisite audit/fixes.
- Multi-block, completion-window/segment crossing and retained lifecycle-stage
  fixtures; TTL and snapshot behavior match the existing query contract.
- Exactly one final marker, final-with-payload and empty-final, lost final marker,
  success-trailer loss, data after final, node failure after END_TRACE, cancellation
  mid-trace and no success-shaped partial result.
- Actual-storage barriers: the first source delivers useful spans before its later
  blocks are read; a delayed higher-priority duplicate source correctly blocks
  lower-priority output. Include slow consumers and prompt resource release.
- A total trace larger than an explicitly configured client receive cap, with
  individually supported spans/messages, succeeds without raising that cap.

Update Trace/TraceChunk/StreamOptions comments, implementation comments assuming
whole entries, generated bindings for the additive field, client guides and
examples together. Explain opt-in, partial presence, the empty-final exception,
query success, trace-versus-span counts, supported plans and atomic-span limits.

Delivery order is: settle duplicate/parity prerequisites; implement and verify the
owned iterator and accounting; add native topic/preflight and public negotiation;
add BanyanDB's BydbQL/HTTP/bydbctl support and documentation; then run correctness and
benchmark gates. Multi-ID/list streaming, standalone multi-group parity, residual
filters and query execution tracing require later explicit designs. This proposal
does not silently broaden or replace the current whole-trace contract.

## Implementation sub-issues

Use [#14395](https://github.com/apache/skywalking/issues/14395) as the tracking
parent with four BanyanDB-only children. Combine
duplicate correctness with liaison merging, and group the public entry points
under one shared fragment contract. The issues below are filed and assigned to
hanahmily for BanyanDB 0.13.0, with database and enhancement labels. Their bodies
contain the relevant design and acceptance criteria; filing does not make an
issue an implementation-ready automation task. Every implementation
child owns its focused correctness/resource tests and documentation; the final
benchmark child does not replace those tests.

| Child | Deliverable and activation | Dependencies |
| --- | --- | --- |
| [#14397: Incremental data-node reads and native chunks](https://github.com/apache/skywalking/issues/14397) | Owned span iterator, progressive single-ID storage reads, completion segments, local group traversal, memory/cancellation accounting and READY/BATCH/END_TRACE Scan topic. Activate through the internal Scan listener and test real stored multi-block data. | Agreed native frame/ownership contract; revalidate current main and focused RED tests before implementation. |
| [#14398: Liaison merging and exact deduplication](https://github.com/apache/skywalking/issues/14398) | Preflight all nodes, drain in winner order, use one coordinator seen-ID set, propagate completion/backpressure and release charges. Own the first-entry/cross-source baseline parity audit and any prerequisite correctness fixes; verify with the real two-node path. | #14397 for integration; parity fixtures and confirmed fixes can begin independently. |
| [#14399: Public API, BydbQL, HTTP and bydbctl](https://github.com/apache/skywalking/issues/14399) | Add optional Trace.partial, negotiation, eligibility checks, fragment-aware limits/stats and standalone single-group activation. Carry the same contract through BydbQL/HTTP/bydbctl; update protobuf comments, repository-generated bindings, examples and guides. | #14397 and #14398 for activation; a compatible optional-field expansion may precede activation if needed. |
| [#14400: Long-trace and large-prompt benchmark](https://github.com/apache/skywalking/issues/14400) | Deterministic conversation generator, real-storage early-delivery barriers, bounded consumer, memory observations and paired comparisons with unary/whole-trace queries. Publish reproducible raw results for BanyanDB interfaces using the companion plan. | #14397-#14399 for acceptance runs; generator/harness preparation can proceed alongside implementation. |

These four issues track the implementation; an issue can contain sequential,
reviewable PRs where needed, especially the shared public contract and its adapters.
Do not treat a broad tracking issue as an automation-ready leaf. Revalidate the
merged prerequisite interface and record focused RED tests for each executable
slice. OAP adoption and external Go/Java client-library work are excluded.
