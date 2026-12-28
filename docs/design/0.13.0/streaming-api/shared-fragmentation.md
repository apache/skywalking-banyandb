# Shared streaming fragmentation and frame limits

Status: proposed 0.13.0 contract, not implemented end to end or measured. Updated
2026-12-28. The `api/data` framing foundation is under review in
[#1592](https://github.com/apache/skywalking-banyandb/pull/1592), not merged and
with no production caller; see [foundation status](#foundation-status-and-limitations).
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
`RecordFragment` event: one trace span, one stream Element, one measure
DataPoint, or on a native measure hop one partial aggregate. Oversized logical
schema/control events use the same framing layer with an explicit control
[record kind](#record-kinds). Do not fragment a whole result or trace as
one giant record. Fragmentation does not make a blocking measure aggregate or a
materialized secondary-index filter incremental; their execution requirements
remain separate.

The conceptual fragment envelope has only bounded scalar routing fields:

| Field | Contract |
| --- | --- |
| record_id | Nonzero uint64, assigned monotonically on each sending hop when a record's first fragment is sent; never reused within that stream. Not an element/span identity or a dedup key. |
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
three divergent fragment protocols.

The envelope uses protobuf wire encoding with fields 1 through 6 in the table
order above. A zero byte_offset and a false is_last are omitted. total_bytes is
present exactly on the last fragment, including when it is zero, and the last
fragment may carry no data. The decoder is strict: unknown or duplicate fields,
wrong wire types, truncation and unknown record kinds fail. Extending the
envelope therefore needs a coordinated consumer upgrade. The containing Scan and
public response field numbers are still to be allocated with their schemas.

Canonical record encoding places routing/dedup identity and position fields
before bulk tags/values. These fields may themselves span frames. A merge
consumer incrementally reads that prefix, reserves the exact identity state and
decides keep/drop before forwarding the record; it pauses upstream rather than
reading the remaining large fields while that decision is pending, unless the merge rule needs
later records first, as for a [measure sort window](#native-final-point). Identity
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
record and cannot produce successful query completion. The only exception is a
partial record of a scan that the liaison itself
[cancels after satisfying LIMIT](#execution-diagnostics-limit-cancellation-and-failure);
it is discarded.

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

## Record kinds

The record kind selects the payload decoder and hop representation. For generic
native control records (kind 1), the native protocol must identify the specific
control type unambiguously. Zero is invalid and unknown values
fail the stream. Values are wire identifiers: append, never renumber.

| Value | Kind | Payload | Hop |
| ---: | --- | --- | --- |
| 1 | Control | Oversized native schema or control event with no dedicated kind | Native |
| 2 | TraceSpan | One public trace span record | Public |
| 3 | StreamElement | One `stream.v1.Element` | Public |
| 4 | MeasureDataPoint | One `measure.v1.DataPoint` | Public |
| 5 | NativeTraceSpan | One native trace span | Native |
| 6 | NativeStreamElement | One canonical native stream element | Native |
| 7 | NativeMeasureDataPoint | One canonical native final measure point | Native |
| 8 | NativeMeasurePartialAggregate | One partial aggregate; reducer input only | Native |
| 9 | NativeExecutionDiagnostics | A data node's query execution trace, not trace-model data | Native |
| 10 | StreamHeader | One `model.v1.StreamHeader` | Public |
| 11 | BydbQLStreamHeader | One `bydbql.v1.StreamQueryHeader` | Public |
| 12 | StreamTrailer | One `model.v1.StreamTrailer`, shared by model and BydbQL streams | Public |

Native kinds are never public protobuf, and an adapter must reject them on a
public stream and must not forward them there. StreamProgress is never fragmented
and has no kind. No kind is defined yet for an oversized public control other than
a header or trailer, such as a TraceComplete with a very large trace ID. The
adopting PR must append one before it emits such a record; kind 1 is not a public
substitute.

## Incremental writing, coalescing and flush

The framing module offers two ways to write one record. Both size every complete
outgoing message against the hard ceiling before emitting it.

- A whole-source write sends each read as soon as it returns. It suits one
  already-encoded source, but many small sources would become many small messages.
- A record appender coalesces encoded pieces: append copies bytes into one
  bounded buffer and sends a fragment only when the buffer is full and more bytes
  arrive. Finish sends the last fragment; abort drops the buffered bytes.

A producer must flush the appender before it waits on anything that may block,
such as reading a large tag from storage, waiting for a source head or for memory
credit owned by the consumer. Otherwise the identity prefix and earlier fields
stay buffered while the receiver waits for them. Appending from a reader flushes
before every read. Nothing flushes on a timer. Appending fields already in memory
coalesces them, so fifty small tags share one message.

The emit callback must encode or copy the fragment before returning, because its
data aliases a reused buffer, and must send before returning so that transport
backpressure reaches the producer. The writer reserves its data buffer and output
copy from the query budget when a record begins and releases both on finish,
abort, error or cancellation. The first error is final. A record abandoned after
a fragment was sent stays unfinished at the receiver, so the sender must fail that
stream. The one exception is the receiver's own deliberate cancellation, described
under [execution diagnostics](#execution-diagnostics-limit-cancellation-and-failure).

## Foundation status and limitations

[#1592](https://github.com/apache/skywalking-banyandb/pull/1592) provides the
envelope codec, record kinds, writer, appender, validator and receiver in
`api/data`. This section describes [revision eb9ee2e77](https://github.com/apache/skywalking-banyandb/pull/1592/commits/eb9ee2e771ff253f97408d422c1c5d3c956ba789)
under review. Its tests cover envelope fixtures and malformed input,
ceilings across length-prefix growth, every kind's worst-case envelope,
coalescing, delivery of buffered small fields before a blocked large input,
budget and active-slot release, backpressure and cancellation, validator
reservations, and an 8 MiB record over real server-streaming gRPC with a 256 KiB
ceiling and a 1 MiB receive limit. They establish the framing layer only.

It does not provide:

- production callers, proto declarations, server flags or HTTP/JSON sizing;
- typed record encoders or decoders, including identity-first public and native
  layouts, so it accepts any bytes under any known kind;
- hop enforcement: the validator does not know whether a kind is native or public;
- scheduling or fairness between traces, progress timers or stall timeouts;
- cancellation of a blocked source read: the source must observe the context;
- a bound on operator state, storage decode units or a client's reconstruction.

One appender is not safe for concurrent use. The validator keeps its active-record
reservation at the high-water mark while any record is unfinished, and releases
it when none is, or on close.

## Stream integration contract

These decisions resolve the [stream contributor's boundary questions](https://github.com/apache/skywalking-banyandb/pull/1588#issuecomment-8087512845).
They are proposed follow-up requirements for #14399 and #14297, not additional
acceptance requirements for public stream API PR #1578.

### Native ordering prefix and Scan dispatch

An oversized native stream element uses a canonical typed record with its
optional order key (including type and missing/null state), timestamp and element
ID before projected tags. Preserve the query comparator and its tie-breaking
rules. The hidden order key is retained for native merging and removed during
incremental public transcoding. Public bytes remain a valid `stream.v1.Element`,
with element ID and timestamp before tag families; native bytes have a distinct
record kind and must never be interpreted as public Element protobuf.

Do not slice the current one-row columnar stream frame as the oversized-element
encoding: its order-key column follows tags. Reading an 8 MiB tag merely to find
the heap key would defeat incremental merging. Small direct columnar batches
remain supported. Their decoder and the canonical native-record decoder expose
the same ordered-element interface to the merge operator. Keys/IDs may span
fragments and require separately admitted exact comparison/dedup state; there
is no promise of constant memory for an arbitrarily large sort key.

Add a shared RecordFragment alternative at the ScanResponse envelope level,
dispatched before the model's raw/protobuf codec selection. A response contains
either a legacy direct body, a fragment, or a control event, never competing
payloads. Keep existing field numbers; allocate new fields and record kinds in
the shared schema change. Both raw-enabled and raw-disabled streaming paths,
including `trace=true`, must understand this alternative. A codec flag must not
select an oversized whole-record fallback. Unary behavior is unchanged.

### Execution-trace metadata and completion

For stream queries with `trace=true`, data-node execution diagnostics follow the
shared [execution diagnostics contract](#execution-diagnostics-limit-cancellation-and-failure).

### Progress between element fragments

After the logical header completes, an unfragmented StreamProgress may appear
between fragments of an unfinished element when progress is due. It does not
start another element, change byte offsets, close the current record or advance
pagination/dedup state. The next data fragment resumes the same record_id and
expected offset. Native heartbeat events have the same nonterminating behavior.
Progress uses reserved control credit and obeys the effective control ceiling.
A bounded output scheduler must be able to send it while the producer is waiting
for later payload bytes; blocked network writes still obey backpressure and
cancellation and cannot guarantee periodic delivery.

For example, after two fragments of element A, rows_sent is unchanged while
bytes_sent includes those two successfully sent encoded data messages, including
their wrappers. Only A's successful final fragment increments rows_sent. Physical
data-frame counters increment per successful Send. Headers, progress, execution
diagnostics and trailers are excluded from data-byte/frame counts whether direct
or fragmented. HTTP adapters preserve upstream statistics rather than replacing
them with JSON event counts; HTTP wire-byte measurements are reported separately.
No progress is emitted before a fragmented header completes or after terminal
control delivery starts.

## Measure integration contract

These decisions answer the
[measure contributor's questions](https://github.com/apache/skywalking-banyandb/pull/1588#issuecomment-8084508059)
and record the [agreed direction](https://github.com/apache/skywalking-banyandb/pull/1588#issuecomment-8114763316).
They are proposed requirements for #14298.

Small native batches remain columnar frames. An oversized point uses a canonical
native record, not a sliced one-row frame. Flush the pending direct batch first so
a source keeps its row order, and give the merge operator one ordered-row
interface over both forms. Fragments use the same ScanResponse-level alternative
as stream, dispatched before codec selection.

### Native final point

Encode a NativeMeasureDataPoint in this order:

1. the sort key, only when the plan orders by a tag or field rather than time,
   including its missing/null marker;
2. timestamp, version, series ID (sid) and shard ID;
3. the column layout needed to decode the rest, then tag families and fields.

The prefix has fixed types, so it can be read without the layout. Each source's
layout may differ, as raw frames already can during a tag move. Preserve the
existing merge rules:

- compare the same encoded sort-key bytes, or timestamp, in the query direction;
- within one equal-sort-key window keep the highest version of each
  (sid, timestamp), and keep the first accepted copy when versions are equal;
- in index mode, also emit each (storage group, sid) once across windows, taking
  the group from the Scan source as today;
- apply offset and limit to the surviving points.

The sort key and shard ID are native-only and are removed by public transcoding.
A large sort key or identity may span fragments and is charged while retained.

Identity-first encoding lets the liaison compare the record at the head of each
source without reading its bulk fields. It does not make a whole window streamable:
a winner is known only when its window closes, and the next record of a source
cannot be seen until the current one is consumed. A candidate that must be passed
to reach later identities is retained under the query budget, or the query fails
with RESOURCE_EXHAUSTED. An implementation may avoid that retention with a proven
identity order or identity list from data nodes; this design does not assume one,
and must not change winner selection to get it.

### Partial aggregates

A partial aggregate uses NativeMeasurePartialAggregate, never the final-point
kind. Encode it in this order:

1. shard ID and, for a bucketed query, the bucket timestamp;
2. the column layout;
3. group key tags, by tag family and name, with types and nulls;
4. typed aggregate state for each aggregate: the value, plus the count for MEAN,
   including null state;
5. the other projected tags the reducer carries through.

Group tags, other tags and state may cross fragment boundaries. A scalar reduce
has no group keys. The liaison decodes these records into input for the existing
reducer and keeps its rules: replica deduplication on storage group, shard ID and
the group key including the bucket; combination across different shards; the
existing consumption order, which floating-point sums depend on; and the existing
MEAN, Top and bucket-frontier behavior. A replica copy can be recognized after the
key prefix, and the rest is then drained without being retained.

Partial aggregates are never public DataPoints. Final points produced by the
reducer use the public kind. Fragmentation does not remove the wait for all
required inputs or frontiers, or the reducer's memory: group keys and state that
the reducer keeps are whole values, charged to the query budget however they
arrived, and may exhaust it.

### Public DataPoint encoding

The reassembled bytes of a MeasureDataPoint record are a valid
`measure.v1.DataPoint`. Encode identity first, keeping every existing field number
and wire type:

| Order | Field | Number |
| ---: | --- | ---: |
| 1 | timestamp | 1 |
| 2 | sid | 4 |
| 3 | version | 5 |
| 4 | tag_families, in projection order | 2 |
| 5 | fields, in projection order | 3 |

Protobuf decoders identify fields by number, so this order is valid. The generated
marshaler writes fields in another order, so this needs an explicit incremental
encoder. Write each singular field once, omit zero sid and version as proto3 does,
and derive nested length prefixes from value lengths without materializing the
values. Tests compare decoded messages, not bytes against `proto.Marshal`.

A client may concatenate the fragment data of one record and call the normal
protobuf decoder, if it accepts holding the whole point. Over HTTP it decodes each
base64 piece before concatenating. The data node, liaison and gateway must process
the record incrementally and must not do this.

## Execution diagnostics: LIMIT, cancellation and failure

This applies to measure and stream queries with `trace=true`; trace-model queries
reject it (see [trace span streaming](trace-span-streaming.md)). Diagnostics are
best-effort about stopped work, never part of the result, and never counted as
rows or data bytes.

A data node sends diagnostics as a separate trailing Scan control record of kind
NativeExecutionDiagnostics, fragmented if it exceeds the control ceiling. It is
not attached to the last data chunk or held with the last record. The node sends
its last data, then diagnostics, then the Scan terminal marker. The public trailer
keeps its existing `trace_query_result` meaning and uses the StreamTrailer kind if
it is oversized.

| Outcome | Upstream scans and diagnostics | Public result |
| --- | --- | --- |
| EXHAUSTED | Every scan must deliver its complete diagnostics and terminal marker. EOF without them, or inside a record, is a failure. | Trailer, then gRPC OK. |
| LIMIT_REACHED | The liaison cancels unfinished scans and does not wait for or drain them. It keeps diagnostics already completed, discards partial records and releases their reservations. The resulting upstream cancellation is expected, not a node error. | Trailer with LIMIT_REACHED, then gRPC OK. The diagnostics may omit canceled nodes; the liaison span marks which. |
| SHORT_CIRCUITED | No scan runs. | Trailer with any liaison diagnostics, then gRPC OK. |
| Client cancellation or deadline | Cancel all scans; do not collect diagnostics; release all state. | CANCELLED or DEADLINE_EXCEEDED; no success trailer. |
| Failure | Node error, unexpected EOF, malformed or interrupted record, or budget exhaustion. Cancel sibling scans and discard partial records. | Non-OK status; no success trailer, so no promise of diagnostics. |

The receiver closes its validator for a deliberate LIMIT cancellation instead of
requiring every record to be finished. It may do so only after the liaison has
decided the limit is satisfied. An unfinished record found for any other reason is
a failure. A later failure while sending the public trailer also fails the query.

Collecting and merging diagnostics is budgeted: fragmenting their transport does
not permit an unbounded execution-trace object. Existing summarization of per-node
traces may bound it; state that still cannot be admitted fails the query with
RESOURCE_EXHAUSTED.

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
Report configured/effective data and control ceilings in logical headers. Add
an explicit `effective_control_bytes` field to the shared StreamHeader;
`effective_options.max_chunk_bytes` remains the advertised data ceiling. BydbQL's
header must expose the same effective values. model.v1.StreamHeader,
bydbql.v1.StreamQueryHeader and model.v1.StreamTrailer have their own
[record kinds](#record-kinds), so decoders do not guess a protobuf type from
payload bytes.
These advertised ceilings bound the stream; actual frames can be smaller as
credit changes. A fragmented header itself obeys the control ceiling. Clients
must configure a bootstrap receive cap compatible with server configuration:
a header cannot negotiate acceptance of its own first message. Reserve a control
path so a full data queue does not deadlock completion or cancellation.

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
For a direct multi-row batch whose JSON would exceed the HTTP ceiling, first
split at logical row boundaries into smaller direct events, preserving order and
row identity. Only an individual row that cannot fit as a direct JSON event uses
RecordFragment, carrying canonical protobuf bytes in base64. An oversized control
event similarly uses its typed control fragments. Native-only order keys must
not leak into public fragment bytes. Already fragmented records may be
re-fragmented without reconstructing a whole row. Use bounded length calculation
and incremental field sources to choose direct versus fragmented encoding before
emitting an event; never emit half a JSON event and then change its encoding.
The gateway must request an appropriate upstream ceiling or incrementally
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

### Stream boundary acceptance cases (not yet run)

- Use ASC/DESC index ordering with a hidden, non-projected sort key and an 8 MiB
  tag. Hold tag bytes after the native prefix behind a barrier; establish the
  ordered source head without reading them, then forward the first permitted
  fragment before releasing the remaining tag. Cover missing/null keys, equal
  keys, duplicate IDs and an identity/key that itself crosses frame boundaries.
  Check exact public Element reconstruction with no hidden key leakage.
- Exercise raw enabled/disabled and `trace=true` through native Scan, liaison
  and standalone/public adapters. Each must obey the same hard cap and must not
  reassemble the oversized element to select a codec.
- Finish with a near-cap element and oversized execution diagnostics. Require
  separate diagnostic control fragments before the terminal marker, with every
  enclosing message below its cap. Interrupt diagnostics and require failure;
  verify cleanup and separate memory admission for diagnostic construction.
- With `trace=true`, reach LIMIT while one node is paused inside an element and
  another inside its diagnostics. Require OK with LIMIT_REACHED without releasing
  either node, the omitted nodes marked and all reservations released. Cancel at
  the same points and require CANCELLED with no trailer; fail a node there and
  require a non-OK status with no trailer.
- Pause element A after two fragments beyond progress_interval_ms. Require a
  progress event before releasing the payload barrier, unchanged rows_sent,
  increased data bytes and the correct offset when A resumes. Repeat with slow
  consumers, cancellation and low credit; exclude all control fragments from
  data counters and forbid element B overtaking unfinished A.
- Use a fragmented native/public/BydbQL header, a small request data cap and a
  larger control allowance. Verify advertised effective caps and typed control
  dispatch, no data/progress before header completion, and clean failure on an
  interrupted header. Reject configurations too small for fixed control framing.
- Use multi-element batches that fit protobuf but exceed the HTTP event cap
  through JSON escaping. Require smaller direct events first. Then use a single
  oversized element and require canonical-protobuf/base64 fragments. Check every
  actual JSON event including delimiter, exact reconstruction, unequal upstream
  and HTTP caps, unchanged upstream counters, and bounded gateway memory.

### Measure boundary acceptance cases (not yet run)

- Order by a hidden tag or field, ascending and descending, with an 8 MiB tag held
  behind a barrier after the native prefix. Establish the source head without
  releasing it. Cover null sort keys, equal keys, conflicting and equal versions,
  replicas, index mode across groups, and a window whose candidates exceed the
  budget, which must fail rather than drop or reorder.
- Reduce partial aggregates whose group tags exceed the frame ceiling, over
  several shards and replicas, groups with equal shard numbers, buckets and Top,
  for SUM, COUNT, MIN, MAX and MEAN. Compare with an independent oracle and the
  unary result. Require that no partial reaches a public client, and that a group
  state too large for the budget fails with RESOURCE_EXHAUSTED.
- Reassemble fragmented public points, including zero sid and version, nulls and
  empty values, and decode them with the standard `measure.v1.DataPoint` decoder.
  Require equality with the expected message.
- Emit fifty small tags and one 8 MiB tag, and block before the large value. The
  buffered small tags must arrive, and the number of messages must not grow with
  the number of small tags.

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

Implementation status checked on 2026-12-28:

| Workstream | Existing baseline | Follow-up scope |
| --- | --- | --- |
| Measure | Native API [#1555](https://github.com/apache/skywalking-banyandb/pull/1555) and BydbQL [#1556](https://github.com/apache/skywalking-banyandb/pull/1556) are merged. | #14298 tracks shared record framing adoption across existing paths, large tags/fields, hard caps and additional tests. |
| Stream | Internal multi-group merge [#1567](https://github.com/apache/skywalking-banyandb/pull/1567) is merged; public API [#1578](https://github.com/apache/skywalking-banyandb/pull/1578) is open. | #14297 tracks separate fragmentation adoption and cross-hop validation after the shared contract is agreed. |
| Trace/shared | Span-pipeline design [#1579](https://github.com/apache/skywalking-banyandb/pull/1579) and the data-node span reader [#1577](https://github.com/apache/skywalking-banyandb/pull/1577) are merged; #14395 tracks the implementation. The framing foundation [#1592](https://github.com/apache/skywalking-banyandb/pull/1592) is open. | #14399 owns the common framing/configuration foundation; #14397/#14398 integrate native retrieval/scheduling and #14400 verifies the extended cases. |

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
