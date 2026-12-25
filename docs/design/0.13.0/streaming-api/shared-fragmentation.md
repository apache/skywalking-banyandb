# Shared streaming fragmentation and frame limits

Status: proposed 0.13.0 contract, not implemented or measured. Updated 2026-12-25.
This revision applies to trace, stream and measure streaming, including native
data-node traffic, public gRPC, BydbQL, HTTP and bydbctl. It supersedes the soft
byte targets and oversized-row exceptions in [public query protobuf](public-query-protobuf.md)
and the payload-only fragments in [trace span streaming](trace-span-streaming.md).
Unary queries and persisted storage formats are unchanged.

## Relationship to gRPC and HTTP/2

Application fragments are required even when the transport supports bidirectional
streaming. HTTP/2 automatically divides network traffic into DATA frames, but
these boundaries do not split one gRPC message into independently deliverable
messages. grpc-go v1.86.0, pinned by this checkout, reads a complete message before
invoking its codec; its normal protobuf path also marshals a complete message.
CodecV2 buffer slices can reduce copies but do not provide partial-message Recv.
See the [gRPC transport research](grpc-fragmentation-research.md) for primary
specifications and pinned implementation references.

Each RecordFragment is therefore one ordinary, bounded gRPC message. Keep the
existing server-streaming Scan and public StreamQuery RPC shapes: changing them
to bidirectional streaming is not necessary for response fragmentation. A future
interactive request/control protocol is a separate decision. Both server and
bidirectional streaming preserve message order in each direction; scheduling
another trace between A's pieces requires separate application messages, not
smaller HTTP/2 frames inside one giant A message.

Use gRPC flow control for transport backpressure and the query budget for
application memory admission. Neither replaces the other. Size and reserve each
fragment before gRPC serialization: the configured SendMsg limit can reject a
message after encoding has already allocated its buffer. Never rely on that
check to prevent the allocation of a whole large span or tag.

## One framing contract for all three models

A logical record may exceed a transport frame. Fragment the entire record's
incrementally encoded representation, including IDs, typed tags, arrays, field
values, schema/projection metadata and trace payload bytes. No variable-length
tag or value must fit the first fragment. Tags exceeding a frame ceiling are
supported, not rejected merely for that size. Preserve exact bytes, type, null
state, ordering and projection semantics across boundaries.

Fragmentation is size-driven, not restricted to a tag-type allowlist. Current
string, binary, string-array and integer-array tags may span pieces; an array
entry may itself cross a boundary. Integer, timestamp and null tags are covered
too, although individually small. Measure string/integer/binary/float/null fields
use the same mechanism. This does not add new schema types or relax validation.
One large value or many small values whose combined record exceeds the ceiling
both require fragmentation; a batch of individually fitting records is first
split at record boundaries.

Small records retain their model's direct batch event. Before a batch exceeds
its effective cap, flush it. A single oversized record uses the shared
`RecordFragment` event: one trace span, one stream Element, or one measure
DataPoint. Oversized logical schema/control events use the same framing layer
with an explicit control record kind. Do not fragment a whole result or trace as
one giant record. Fragmentation does not make a blocking measure aggregate or a
materialized secondary-index filter incremental; their execution requirements
remain separate.

The conceptual fragment envelope has only bounded scalar routing fields:

| Field | Contract |
| --- | --- |
| record_id | Nonzero uint64, assigned monotonically on each sending hop when a record starts; never reused within that stream. Not an element/span identity or a dedup key. |
| record_kind | Shared enum selecting the typed logical record or control event decoder; fixed for the record. |
| byte_offset | Offset in that record's encoded bytes, starting at zero and increasing contiguously. |
| data | The next encoded bytes, bounded by the effective frame ceiling after envelope overhead. |
| is_last | Ends exactly this logical record. Nonterminal fragments are nonempty. |
| total_bytes | Present on the last fragment and equal to byte_offset + data length. Not required at the start; do not pre-encode a record merely to discover its length. |

The encoded record contains the complete model identity, tags and values. A trace
span also contains trace_id and result_position. They are not repeated as
unbounded strings in the fragment envelope. Bytes may cross a protobuf field,
string, UTF-8 code point or array boundary; the incremental typed decoder restores
the original value. Native codecs can have a different representation from
public protobuf, but use the same framing rules and limit configuration.
Implement a shared framing module and shared boundary fixtures; do not create
three divergent fragment protocols. Allocate actual protobuf field numbers and
record-kind enum values against the implementation revision.

Canonical record encoding places routing/dedup identity and position fields
before bulk tags/values. These fields may themselves span frames. A merge
consumer incrementally reads that prefix, reserves the exact identity state and
decides keep/drop before forwarding the record; it pauses upstream rather than
reading the remaining large fields while that decision is pending. Identity
retention is charged separately and may fail for real budget exhaustion. Once
qualified, forward the retained prefix and stream the rest without whole-record
buffering. Do not rely on arbitrary protobuf field order for this contract.

One logical record uses direct or fragmented encoding, never both. Interleaved
record_ids are permitted only within an explicitly bounded active-record set.
Trace keeps at most one unfinished span per active trace, and may schedule another
trace between fragments. Stream and measure preserve their existing logical row
order: finish the current row before starting the next row on that output.
Transport record IDs may change at the liaison; logical model identities may not.

Validate offsets, kind, final length, integer overflow, repeated starts, duplicate
final fragments, record-ID reuse and bytes after completion. Reserve active
decoder state before accepting a record. Use a completed-ID frontier plus bounded
active/out-of-order completion state; never add an unbounded set of every frame
or record ID. Cancellation or EOF with an unfinished record fails that logical
record and cannot produce successful query completion.

The framing layer sits below the model event state machine. A fragmented Header
must finish before logical data events, and a fragmented terminal control event
must finish before success. TraceComplete follows all finished spans for that
trace; stream/measure retain their existing trailer plus successful gRPC status.
Do not add a mandatory trace QueryComplete. Consumers cannot treat a physical
fragment as a logical row or successful completion. Record/span/element/data-point
counters advance once after the complete record is delivered. Query-row and
pagination counters retain their model meaning (logical traces for trace queries,
with trace completion counted at TraceComplete). Frame/encoded-byte counters count
each physical frame separately. Partial bytes delivered before failure remain
incomplete.

## Shared configuration and effective ceilings

Add these server flags, with identical meaning for trace, stream and measure:

| Flag | Proposed default | Meaning |
| --- | --- | --- |
| `--streaming-max-frame-bytes` | 2 MiB | Hard ceiling on the complete encoded native/public protobuf message at each sending hop, including ScanResponse, model/BydbQL wrappers and fragment envelopes. Applies to data and control frames. |
| `--streaming-http-max-event-bytes` | 2 MiB | Hard ceiling on one fully encoded HTTP streaming event, including JSON/base64, its wrapper and record delimiter. It does not limit the entire response. |

Here, frame means a BanyanDB application frame / encoded gRPC message body,
not an HTTP/2 DATA frame. The byte count includes all protobuf/native event and
fragment wrappers, before transport compression. It excludes the five-byte gRPC
length/compression prefix and HTTP/2/TCP/TLS framing; those transport buffers still
consume accounted/measured memory. Do not change HTTP/2 SETTINGS_MAX_FRAME_SIZE
to implement this flag. Each fragment independently obeys the endpoint gRPC
message-size limits. The HTTP flag instead includes its actual JSON envelope and
delimiter, as specified above.

These are maximums, not minimum fragment sizes, and are proposed configuration,
not existing flags. Validate nonpositive/unrepresentable values at startup. A
configuration unable to carry even the bounded fixed framing envelope must fail
clearly; shrinking the envelope does not authorize truncating values. Apply a
finite default when request max_chunk_bytes is zero, and make nonzero
max_chunk_bytes a hard fully encoded DATA frame ceiling for all three models.
max_chunk_rows keeps each model's logical row meaning and cannot increase a byte
ceiling. Controls have separately reserved memory but obey the shared server and
transport ceilings; a tiny request data cap does not constrain a logical Header.

For each hop, the effective ceiling is the minimum of:

- the configured streaming frame ceiling;
- the request's effective data ceiling, for public data events;
- known sender and receiver message limits on that hop;
- the output allowance that can be reserved after accounting for concurrent
  input, decode, encode, queue and control state.

Memory credit is not itself a serialized-byte count: derive a safe output
allowance from the actual allocations/overlap and reserve it before copying.
Under pressure, shrink the next fragment or wait with cancellation and the
existing stall policy. Do not emit empty fragments, busy-loop, or exceed a hard
cap. Fail cleanly if a required admitted decoding/operator unit cannot fit.
Report configured/effective data and control ceilings in logical headers; actual
frames can be smaller as credit changes. Reserve a control path so a full data
queue does not deadlock completion or cancellation.

Native and public effective caps need not match. Forward or re-fragment input
incrementally without rebuilding the whole record. Native-to-public typed
transcoding also uses incremental field readers/writers. Count the entire
encoded enclosing message, including variable-length prefixes, before Send;
subtract its actual overhead from the payload allowance. Transport compression
cannot justify exceeding the uncompressed encoded-message ceiling. Respect any
additional compressed/wire cap independently.

The server cannot infer an arbitrary external client's receive cap. The client
must set an appropriate request max_chunk_bytes and a receive limit large enough
for the advertised data/control ceilings; configure gateway gRPC reception
explicitly. The liaison's inbound request-size limit is not a response limit.
Do not silently retry a partially delivered query with different sizes.

## HTTP and client behavior

Enforce the HTTP event ceiling on actual JSON output, not protobuf size. For a
fragment's bytes field, budget base64 length as 4 * ceil(n / 3), plus the exact
JSON envelope/newline. Direct events may also expand through string escaping.
If a direct logical event would exceed the HTTP ceiling, emit shared fragments
instead. The gateway must request an appropriate upstream ceiling or incrementally
re-fragment/transcode, charging input/output overlap. Never first build a whole
oversized JSON object to decide that it needs splitting.

All three HTTP/BydbQL/CLI adapters understand the same fragment envelope and typed
record decoder. A streaming consumer may process a large field incrementally or
write it to a file. An application choosing to reconstruct a whole object owns
and budgets that memory. The gateway must not reconstruct whole large records.
Preserve each model's existing terminal-status convention; fragments, HTTP 200,
or a truncated body are not proof of query success.

An external proxy must allow streaming without whole-response buffering. Limits
on total response size or total duration cannot be solved by reducing frames;
document those deployment settings separately from per-event caps.

## Encoding, decoding and memory

Do not implement fragmentation as proto.Marshal(whole record) followed by slicing,
or as concatenation into a whole-record receive buffer followed by proto.Unmarshal.
Use length-aware field sources and incremental encoders/decoders. The parser must
handle nested lengths and preserve types while bounding scratch space, reject
malformed lengths, and never allocate an advertised total_bytes up front. Obtain
lengths from stored field metadata or a bounded length pass, not by materializing
large values; account for any extra pass in latency/I/O benchmarks.

Streaming a tag over the network does not eliminate operator state: sorting,
filtering, deduplication and projection may need some fields or full identities.
Charge those retained values independently. Preserve exact equality; do not
replace full IDs with lossy hashes to make the envelope small. Reject actual
state-budget exhaustion with RESOURCE_EXHAUSTED, not a frame-size error or omitted
data. Forwarding-only paths keep bounded parser state and do not retain every
large tag until the end of the record.

Likewise, existing compressed storage blocks may need a decode unit larger than
a frame. Admit that real unit before allocation, release owners when references
end, and report it separately. The framing change alone does not supply an
incremental storage codec or a spill path. No persisted format changes are
included in this proposal.

## Acceptance and implementation ownership

For each model and native/public/BydbQL/HTTP hop, test small direct records and a
single record with an 8 MiB string tag, binary value and typed-array value under a
256 KiB frame ceiling. Also test oversized IDs/schema/control metadata, projected
nulls, empty values, UTF-8/field/length boundaries and exact reconstruction against
independent fixtures. Tags may be the only large value; a small payload must not
hide the metadata case. Exercise unequal native/public caps, 1 KiB/256 KiB/2 MiB
ceilings, lowered receiver limits and HTTP expansion with transport compression
both disabled and enabled. Check every actual encoded frame, not only averages.

Hold later field fragments behind a barrier: the first fragment must reach the
client before the whole tag is encoded/read, when its storage unit permits it.
Trace B must progress between A's large-tag fragments when independently ready.
Stream/measure order, offset/limit, duplicate winners and aggregate results must
remain unchanged. Inject malformed/interrupted fragments, low credit, slow
consumers and cancellation; assert prompt cleanup with no false success. Record
heap/RSS and retained capacity across growing values, with decoding/operator
state reported separately. The [trace benchmark plan](trace-span-benchmark.md)
adds these cases to its existing pipeline tests; each model owns equivalent
integration fixtures.

Use real gRPC calls to distinguish message fragmentation from HTTP/2 framing:
with a 1 MiB receive limit and transport compression disabled, one unsplit 8 MiB
record must be rejected, while the same logical record in messages at most
256 KiB must arrive exactly. Hold its later application fragments behind a
barrier and verify that Recv returns the first fragment before release. Run both
server-streaming and a bidirectional harness to show that changing RPC direction
does not change the message-size boundary. A custom CodecV2 must not silently
reassemble the entire record. Keep exact encoded sizes and memory reservations
observable; these tests are requirements, not completed measurements.

This is a shared prerequisite delivered in reviewable dependent PRs, not one
automation-ready leaf. [#14397](https://github.com/apache/skywalking/issues/14397)
owns native trace integration, [#14398](https://github.com/apache/skywalking/issues/14398)
trace scheduling, and [#14399](https://github.com/apache/skywalking/issues/14399)
the shared public framing/flags/adapters plus trace activation.
[#14297](https://github.com/apache/skywalking/issues/14297) owns stream adoption;
[#14298](https://github.com/apache/skywalking/issues/14298) owns measure adoption
under [#14295](https://github.com/apache/skywalking/issues/14295).
[#14400](https://github.com/apache/skywalking/issues/14400)
owns cross-hop trace benchmarks and shared boundary scenarios. Each implementation
owns focused correctness/resource tests; do not defer them all to benchmarks.

The eight linked issue bodies were updated with this amendment on 2026-12-25;
their requirements do not imply implementation is complete. The merged design
PR [#1579](https://github.com/apache/skywalking-banyandb/pull/1579) is the earlier
baseline; this document proposes its follow-up design amendment. Pin the actual
merged native/public codec seams before implementing dependent slices.
No new RED tests or benchmark measurements were run for this design revision.
Suggested focused suites are api/data, banyand/query, banyand/dquery,
banyand/liaison/grpc, banyand/liaison/http, bydbctl and each model's streaming
integration suites, with generated protobuf checks when schemas change.

The shared response schemas, native codecs and all repository consumers must
change together before the 0.13.0 release. New fragment events are not understood
by old consumers: an additive oneof field alone is not behavioral compatibility.
Do not silently fall back to oversized frames. Reassess version negotiation if
any affected contract ships independently before this change. Preserve unary
behavior, model query semantics and persisted data; do not infer compatibility
from unchanged RPC names.

## Delivery and contributor coordination

Implementation status checked on 2026-12-25:

| Workstream | Existing baseline | Follow-up scope |
| --- | --- | --- |
| Measure | Native API [#1555](https://github.com/apache/skywalking-banyandb/pull/1555) and BydbQL [#1556](https://github.com/apache/skywalking-banyandb/pull/1556) are merged. | #14298 tracks shared record framing adoption across existing paths, large tags/fields, hard caps and additional tests. |
| Stream | Internal multi-group merge [#1567](https://github.com/apache/skywalking-banyandb/pull/1567) is merged; public API [#1578](https://github.com/apache/skywalking-banyandb/pull/1578) is open. | #14297 tracks separate fragmentation adoption and cross-hop validation after the shared contract is agreed. |
| Trace/shared | Span-pipeline design [#1579](https://github.com/apache/skywalking-banyandb/pull/1579) is merged; #14395 tracks its implementation. | #14399 owns the common framing/configuration foundation; #14397/#14398 integrate native retrieval/scheduling and #14400 verifies the extended cases. |

This is a new proposal affecting contributors' plans. It does not reopen merged
PRs, invalidate their original acceptance evidence, or require an existing open
API PR to absorb all-model fragmentation. Existing correctness review comments
still apply to the original scope. Discuss this design amendment with the model
contributors before implementing its protocol changes; issue amendments track
proposed follow-up work rather than asserting that the design is accepted.

Sequence delivery as shared schema/codec/configuration, then separate model and
adapter adoption PRs with focused tests, followed by the extended benchmark
report. The shared foundation may use the expand-only contract tests described
above; each activation names its actual merged prerequisite. Stream and measure
need not wait for the entire trace pipeline. Preserve prior benchmark results
and add new reports for the new cases. No implementation tracker is closed by
this documentation change.
