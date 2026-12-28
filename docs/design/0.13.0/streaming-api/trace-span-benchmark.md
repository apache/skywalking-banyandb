# Agent conversation correctness and benchmark plan for span streaming

Status: test and benchmark design, not implemented or measured. This validates the
[span streaming design](trace-span-streaming.md) and the common transport contract
in [shared fragmentation](shared-fragmentation.md). No example budgets, sizes or
thresholds below are measured results or claims about production traffic.

The scope is BanyanDB, including its repository-owned clients. The motivating
[SkyWalking issue #14395](https://github.com/apache/skywalking/issues/14395)
reports a 50 MiB OAP receive limit. Exercise an explicitly configured 50 MiB receive
limit in the BanyanDB benchmark client and record it; this is not a verified
universal OAP default. OAP implementation and external client changes are outside
scope.

## Contract under test

There is one span-level `StreamQuery`, replacing the unreleased whole-trace
streaming implementation. Unary `Query` remains a comparison path. There is no
opt-in mode, negotiation header, whole-trace streaming fallback or `partial` flag.
The old streaming revision is a pinned historical benchmark baseline only. The
single-ID native reader is implementation work in
[PR #1577](https://github.com/apache/skywalking-banyandb/pull/1577), not an assumed
capability in this checkout; record its actual merged/base revision in each run.

The [published trace benchmark](trace-benchmark.md#reading-the-index-in-step-with-the-stream)
already tested an ordered path that reads the index incrementally into trace
windows. Do not describe that baseline as always collecting all IDs first.
Its main corpus has 20 spans per trace and 128 payload bytes per span. These new
tests verify finer-grained handoff, large individual traces and stall isolation;
they are not the first evidence of incremental index selection.

The complete pipeline must stream with bounded admission and backpressure:

```text
secondary index -> selected trace-ID batches -> retrieval of ALL selected spans
                -> data-node frames -> liaison merge -> client
```

Phase one selects traces, not the output subset of spans. A trace selected because
span 900 matches must return all its eligible spans in phase two. A plan with a
residual predicate must qualify the trace before emitting its payload, using a
bounded metadata/match pass where needed. Do not buffer preceding prompt payloads
or emit an unqualified trace. Completion follows the query's existing retrieval,
retention and segment-completion rules; it does not include future writes.

Several admitted traces can progress concurrently, and their batches may
interleave. Every logical trace-data/completion record carries trace identity and
the stable `result_position` assigned by logical query order; fragment envelopes
carry only their bounded record identity, not repeated variable-length trace IDs.
Wire arrival order does
not determine ranking. Assign dense positions only after qualification and a
pinned existence probe, in logical rank order. Missing candidates before that
point do not consume OFFSET/LIMIT; after publishing a position, read-view loss
fails the query instead of creating a silent gap or replacing the trace. OFFSET
and LIMIT count distinct qualified, nonempty traces, not ID occurrences, spans,
payload fragments or completion markers.

Each selected trace has exactly one public `TraceComplete` after every relevant
source finishes and all accepted spans are delivered. A data-node completion
covers only that node's contribution. Successful gRPC stream termination completes
the query; there is no required public `QueryComplete` message. HTTP streaming
needs an explicit terminal success/error envelope so a truncated connection cannot
masquerade as success. Exercise the custom trace HTTP forwarder against real
upstream gRPC status, including its charged fragment/completion checker; a stock
forwarder's clean HTTP EOF is not a success signal. Optional final statistics
carry completion reason and nodes queried, and do not replace transport success.
The header advertises the new `TRACE_SPANS` result semantics (next unused enum
value 4, rechecked when implementing). For trace, stream and measure,
`max_chunk_bytes` is a hard fully encoded frame ceiling. The shared
`--streaming-max-frame-bytes` flag defaults to 2 MiB and caps every encoded native
and public frame, including control messages. The shared
`--streaming-http-max-event-bytes` flag defaults to 2 MiB and caps the complete
HTTP JSON event after base64 and envelope encoding. These are maximums; available
memory credit can reduce the emitted size. For trace queries, `trace=true` is initially
unsupported and must fail `UNIMPLEMENTED` before header emission or scans.

Large records use the common `RecordFragment` envelope: bounded numeric
`record_id`, `record_kind`, `byte_offset`, `data`, `is_last`, and final `total_bytes`
(optional before the last fragment). Each record encodes one complete typed span,
including its IDs, projected tags and payload; the same mechanism carries a stream
`Element`, measure `DataPoint`, or oversized schema/control record. Variable-length
IDs and tags belong inside that record, not repeated in the fragment envelope.
Encoding and parsing proceed incrementally; whole-record marshaling followed by
slicing is not sufficient. Small events remain direct. Offsets are contiguous
within a record, and that record counts once after its final valid fragment.
Trace query pagination/row counts still count logical traces, not span records.
Batches from other traces can be scheduled between bounded-size fragments.
Trace completion semantics are unchanged. An already-sending gRPC message cannot
be bypassed. Fragmentation bounds wire and queue units; it does not prove that
storage decode units or a client's chosen whole-record reconstruction fit the same
small bound.

## Questions the tests must answer

1. Does retrieval start from a bounded prefix of index results before phase one
   reaches EOF, and does the client receive useful data before all traces are read?
2. Does selecting one matching span still return the entire selected trace?
3. Can trace B complete while trace A waits for storage or a higher-precedence
   duplicate source, without changing query ranking or duplicate winners?
4. Does fragment scheduling let B progress between A's large-payload fragments,
   while accurately exposing the shared transport's head-of-line blocking?
5. Are ID queues, active traces, exact dedup state, decode units, output buffers
   and transport queues all admitted and charged, including cancellation overlap?
6. What throughput, latency, CPU and memory costs remain at equal limits, and
   which larger workloads become feasible compared with unary and old streaming?

## Deterministic conversation generator

Use a versioned generator and publish its seed, schema and size manifest. Record
raw payload bytes, encoded span bytes and encoded response bytes separately. Sizes
below refer to raw Span.span bytes, not tokens. Do not estimate tokens from bytes.

Each trace is one conversation, with stable trace/span IDs and a parent/turn
structure encoded in synthetic payloads. Span kinds include prompt, model response,
tool call and tool result. Tags include conversation, turn, kind and a payload
ordinal; retain enough tags to check projection and explicit null values. Include
native and OTLP schema/codec fixtures supported by the corresponding ingestion
paths; record the stored atomic unit, without splitting a payload merely to make
the benchmark pass.

Seed an immutable corpus, stop writes, and establish the recorded flush and
lifecycle state before querying. Keep TTL stable during paired runs. This test
snapshot does not claim a new snapshot-isolation or live-subscription guarantee.
Generate payloads incrementally with an upper-bounded write batch, not by building
an entire multi-GiB conversation in the benchmark process. The generated data must
not change when a repetition runs another comparison path.

### Payload profiles

| Profile | Definition | Purpose |
| --- | --- | --- |
| Small | 2 KiB per span | Baseline overhead and span-count scaling without large payloads. |
| Fixed prompt | 256 KiB per span | Isolate increasing trace length at a fixed maximum span size. |
| Mixed | In each 100 spans: 80 at 2 KiB, 15 at 64 KiB, 4 at 1 MiB, 1 at 8 MiB; seeded shuffle | Many short operations with a small number of very large prompts/results. Mean raw size is 134.08 KiB; report the tail too. |
| Growing history | Four spans per turn: prompt, model response, tool call, tool result. Prompt size is min(8 KiB + 32 KiB * history_age, 2 MiB); other sizes are seeded choices of 2, 16 and 64 KiB. Reset history_age every 64 turns; a second variant does not reset. | Increasing prompts model resent history: cumulative prompt bytes grow quadratically before the cap or reset. In the reset variant age ranges from 0 to 63, so the largest prompt is 2,024 KiB and does not reach the 2 MiB cap. |
| Clustered large spans | Same IDs, size multiset and total bytes as Mixed, with large spans encountered first/middle/last in the controlled physical traversal | Detect burst buffering and distinguish early delivery from later stalls. This does not introduce a public span-order guarantee. |
| One large span | Otherwise small conversation with exactly one 256 KiB, 2 MiB, 8 MiB or 16 MiB prompt; separate boundary fixtures around actual limits | Find storage decode cost, fragment boundaries and safe failure behavior. |

Mixed with 1,000 spans contains about 131 MiB of raw payload; at 10,000 spans it is
about 1.28 GiB. Fixed prompt with 10,000 spans contains about 2.44 GiB. Report actual
bytes including tags and encoding instead of relying on these estimates.

Use two content variants: repeated synthetic conversation prefixes, and seeded
high-variation synthetic text. Report actual on-disk and wire compression ratios.
Do not use a repeated zero byte as the sole large-prompt fixture. Storage compression
is identical for compared paths; disable transport compression in the primary
comparison, then run a named compression-enabled subset with identical settings.

## Workload matrix

These are selected suites, not a Cartesian product. Publish every executed
combination and explain skipped or infeasible cases. Include exact-ID lookups,
multi-ID selection and secondary-index searches supported by the query planner.
Index filtering and index ordering are separate dimensions: an ordering plan must
establish stable logical ranks before exposing them, using bounded iterators and
source frontiers. Whole-input sorting is not an all-stage streaming plan; reject
such plans in preflight until an incremental selection operator exists. This
design does not include an external sorting or spill implementation.

| ID | Dataset/query | Required variations | Purpose |
| --- | --- | --- | --- |
| A0 | Published incremental-index corpus: 20 spans per trace, 128 payload bytes per span | Same ordered queries, storage layout and corpus scales as the pinned published benchmark; unique rank keys for strict parity | Differential ordered-query first-complete-span regression gate against the existing incremental path. |
| A1 | One Small conversation | 100, 1,000, 10,000, 100,000 spans | Long chats and exact dedup-state scaling. |
| A2 | One Fixed prompt conversation | Paired sizes: 16, 32, 64 spans; capacity sizes: 100, 1,000, 10,000 | Fixed-width payload scaling independent of total trace bytes. |
| A3 | Mixed conversations | 100, 1,000, 10,000 spans per trace; miniature paired variants scale all payloads by 1/16, 1/8, 1/4 | Variable prompt size and large tails. |
| A4 | Growing history | 25, 250, 2,500 turns; reset/no reset | Long agent chats and expanding context. |
| A5 | Clustered large spans | 1,000 spans, large spans physically first/middle/last | Burst memory and first-prompt latency. |
| A6 | One large span | Listed sizes plus boundaries around fragment, message and decode-budget limits | Fragment delivery and clean rejection of unsupported decode units. |
| A7 | 100,000 Small spans across conversations | 1,000 traces x 100 spans; 100 x 1,000; 10 x 10,000; exact-ID and index-selected subsets | Phase-one cost, bounded ID handoff and logical pagination. |
| A8 | One long Mixed trace A and 99 short Small traces | A ranks first/middle/last; block A; select several traces; vary active admission | Later traces progress independently of A and retain their logical positions. |
| A9 | Replicated A3 over nodes, groups, parts and lifecycle stages | One/two groups; 0%, 5%, 20% duplicates; conflicting-copy correctness fixtures | Stable winners, identity scope, completion across all sources. |
| A10 | A3/A4/A6/A8 under backpressure | Normal, byte-rate-limited, paused client; blocked node; cancellation | Queue bounds, fairness, lifecycle and cleanup. |
| A11 | Equal total payload, different span widths | Totals 8 MiB and 256 MiB, all-2-KiB/all-256-KiB/all-8-MiB spans | Separate total payload, span count and decode-unit costs. |
| A12 | Index-selected 1,000-span traces | Only span 900 matches; no match; early match; repeated matching spans; residual-filter variant | Two-phase all-span semantics and qualification before output. |
| A13 | Oversized typed records across trace, stream and measure | Large projected tag values, supported typed arrays/values, variable-length IDs and projected schema; small payload with huge tags and huge payload with small tags | Common fragmentation and hard caps cover the complete logical record and control/schema metadata, with no payload-only exception. |

Run representative A1, paired/large A2, A6, A8, A12 and pipeline barriers through
both distributed and standalone execution, including multi-group selection.
Exercise native and OTLP stored payloads, native gRPC, BydbQL and HTTP on a selected
subset. Any unimplemented required path is a reported gap, not an implicit pass
or a silent fallback to whole-trace streaming. `exclude_span=true` is a separate
metadata-only correctness case and does not demonstrate large-prompt delivery.

A2/A3 must include traces whose aggregate encoded size exceeds the configured
50 MiB receive cap. A6 must include an ingestible span whose logical payload
exceeds that cap but whose individual fully encoded fragments fit it, if the
storage decode budget supports that span. Report unsupported ingestion or decode
capacity separately. Do not raise limits only for the new implementation.

### Duplicate winners and identity

Deduplication identity is `(trace_id, span_id)`. Reusing span ID `s1` in traces A
and B must keep both. Across sources contributing to the same trace, freeze the
source-precedence order in the manifest. A lower-precedence conflicting copy
cannot be emitted while a higher-precedence source could still supply that ID.
Drain each trace's sources in precedence order, with bounded prefetch. Other
admitted traces remain schedulable while that trace waits if they have independent
ready sources. Delaying the same higher-precedence replica for every active trace
can stall all of them; test this separately, without promising bypass or accepting
a lower-priority copy speculatively, even when its bytes appear identical. Release the trace's
exact seen-ID state only after its accepted output and source completion are
settled. Charge metadata and retained capacity, not only payload bytes.

Reproduce the baseline merge's first-entry duplicate quirk before claiming parity:
duplicates inside the first entry can survive while later entries are deduplicated.
The new contract requires unique logical spans. Verify against the seeded exact
oracle, report this intentional correctness difference explicitly, and use a
reviewed corrected baseline or non-quirk fixtures for performance parity. Do not
silently normalize incorrect old output and then claim exact API equivalence.

Record lifecycle-stage precedence and test identical and conflicting copies across
parts, groups and nodes. A trace spanning adjacent segments and the configured
completion window must yield exactly the spans selected by existing completion
rules. Freeze writes and TTL during pairs. A separate expiry fixture records the
reference time and verifies retained-data visibility. Projection order and nulls
must remain correct when groups/stages lack columns.

## Deterministic concurrency and protocol tests

Use test-only barriers controlled by the harness, scoped by run, query, trace,
source, storage block and span/fragment ordinal. Record arm, entered, released and
cancellation acknowledgements. A timeout is a failure, not proof that a barrier
worked. Hooks must not introduce a production public query option. Unit sources
verify scheduling, but the pipeline gates also require real ingested storage and
actual native transport. Use separate client/management connections so the harness
can release a barrier while the query's gRPC send is blocked.

A small deterministic configuration starts with two active traces, one queued
batch per admitted trace/source, a 16-ID handoff batch, and a 64 KiB fully encoded
frame ceiling. The 16-ID batch is a test setting; the current index path starts
with a 256-trace window. Preserve bounded metadata windows but move payload cursor
loading behind per-trace admission, so a large window does not open all its
payload cursors before the active cap is applied. Freeze the actual source count, transport windows, tag sizes and
memory lease in the manifest. Size payload slices below the ceiling after all
encoding overhead; the limit is not a raw-payload allowance. Exercise active caps
1, 2 and 4 separately. These are test parameters, not new production defaults.
For the small scheduler fixtures, target an 8 MiB admitted query lease with
controlled decode units no larger than 512 KiB and at most two sources per trace;
record the actual metadata charge before admitting both traces. If that ledger
cannot fit, report the fixture failure instead of increasing its lease during the
run. Reserve sufficient output credit per admitted trace so A cannot consume every
shared byte and prevent B's ready frame from being scheduled.

| Case | Controlled scenario | Required assertions while the barrier is closed and after release |
| --- | --- | --- |
| T1: index/retrieval overlap | Emit one bounded ID batch from the real secondary-index cursor, then block the next index read; selected trace A has stored payload ready. | Phase two reads A and the client receives A's first complete span before index EOF or barrier release. ID-queue occupancy stays within its cap; after release all distinct selected traces complete. Repeat with 10x later index entries and the same permitted prefix. |
| T2: complete selected trace | A has 1,000 spans and only span 900 satisfies the whole predicate X AND Y. Repeat with index-resolved and supported residual predicates, then with no match; in a third variant span 3 satisfies only X and span 900 only Y, with no span satisfying both. | Matching cases return all 1,000 eligible spans once, including spans 1 and 1,000. Both no-match variants emit neither A payload nor A completion; matches on different spans cannot satisfy a same-span conjunction. A residual qualification pass retains bounded metadata rather than 899 prompt payloads. Report its extra read work. |
| T3: blocked trace A | A and B have passed qualification/existence probes and received positions; stop A before its next payload storage read; B is short and ready. | B emits its spans and `TraceComplete(B)` before A resumes. B retains its assigned result position even if A ranks first. A completes correctly after release. A cap of 1 is a negative control: B cannot be admitted until A releases its slot. |
| T4: large-span scheduling | A's prompt requires at least four payload fragments; B has a ready small batch. Pause scheduling immediately after one A frame finishes sending. | At the next fair scheduling opportunity, B sends before a second consecutive A quantum while both are ready. A's reconstructed payload is exact, offsets are contiguous, and its span is counted once. Record first-fragment and first-complete-prompt latency separately. |
| T5: occupied gRPC send | Hold A's current frame in the actual send path, using a controlled reader/window barrier; B becomes ready. | B cannot overtake the in-flight message on that connection. Queues remain bounded. Once the send is released and B is ready, B receives the next fair turn; the test must not promise bypass of an already-sending message. |
| T6: paused client | Pause application reads long enough to consume the measured transport read-ahead and fill bounded queues, then resume. | Outstanding bytes plateau within the frozen ledger, storage/index work stops after bounded in-flight work, and all results complete after resume. A separate pause beyond the configured timeout fails cleanly. Account for HTTP and gRPC transport buffering separately. |
| T7: saturated admission | Set active cap 2; block A and B while phase one discovers C and many later IDs. Cancel while admission waits. | C is not retrieved before a slot is available; the bounded ID queue backpressures selection, with no uncharged accumulation or spill fallback. Cancel wakes every wait and releases ID, source, transport and dedup owners. Releasing B instead admits C within the next admission opportunity. |
| T8: precedence stall | For trace A, higher-priority source N1 is blocked and N2 has a conflicting copy of span s1 ready. Independent trace B is ready. | N2's A/s1 is not emitted speculatively; B completes. Release N1 and verify N1's A/s1 wins exactly once. Repeat by delaying lower-priority N2: A completion waits for N2, while B still progresses. |
| T9: repeated selected IDs and pagination | Index matches produce A repeatedly across batches and sources, then B and C. Use stable logical ranks, OFFSET=1, LIMIT=1; delay the selected trace's payload. | Only B enters payload-return retrieval and is emitted as the paginated result; qualification/existence probes for skipped candidates are accounted separately; duplicate A hits do not consume extra positions or slots. Vary batch boundaries and completion order without changing selection or positions. Include offset beyond the end, default limit and explicit-ID queries. |
| T10: same span ID in different traces | A/s1 and B/s1 have distinct payloads; A/s1 also appears twice in one source and across sources. | Both traces retain s1; A emits its winning logical span only once, including when that span is fragmented. No dedup lookup uses span ID globally. |
| T11: distributed completion | A has contributions from two nodes and two groups; one source ends early, another has a delayed final span. | No public A completion until every selected source is finished, all fragments and dedup output are sent, and the last span is complete. Standalone multi-group has the same semantics. Exactly one public completion; no later A data. |
| T12: malformed protocol | Inject gaps/overlaps/reordered offsets, inconsistent final total_bytes, unknown or changed record_kind, illegal record_id reuse, invalid typed record contents, early or missing is_last, data after completion, duplicate completion, and source completion during an unfinished span. | Incremental decoder rejects each malformed sequence deterministically; it does not mark a record or trace complete or allocate unchecked total_bytes. Query fails and all owners release. Valid interleaving of A and B records remains accepted. |
| T13: trace done, query fails | Finish B, leave A incomplete, then inject a data-node failure or transport error. | Client retains the fact B completed but reports the query failed; A remains incomplete. No required public query-completion event is awaited. An HTTP disconnect without terminal success is failure. A successful gRPC EOF with unresolved trace/span state is a protocol error. |
| T14: cancellation points | Cancel during index iteration, ID admission, qualification, decode, queued fragment, blocked send and source-completion wait. | Every wait observes cancellation, all source cursors close, leases return, and no late success/completion is emitted. Verify cleanup after both no-output and partial-output requests. |
| T15: empty and exact boundaries | Query selects no traces; separately return an existing span with zero payload, an exclude_span metadata result, and payloads just below/at/above the encoded frame ceiling. | Empty selection ends successfully without invented trace completion. Zero-length spans and metadata-only results preserve IDs/tags and complete once. Nonempty payload fragmentation never exceeds the fully encoded ceiling; no extra logical span appears at an exact boundary. |
| T16: shared replica stall | Use replication factor 2 with A and B routed to higher-priority N1 and lower-priority N2; after positions are assigned, hold N1 retrieval for every active trace while N2 is ready. | Neither trace emits a speculative lower-priority span. Queues/leases plateau, cancellation releases all owners, and both finish with deterministic winners after release. Repeat identical and conflicting copies. Report delay against the historical path, without an unconditional first-prompt improvement gate. Record actual replica routing so this is not an assumed scatter behavior. |
| T17: repeated rejected candidates | Each of 100 rejected trace IDs occurs in 100 index rows across windows/nodes; the residual match pass examines all spans. | Each distinct ID is qualified once per source/group/read-view scope while reachable by candidate frontiers. Cache a global negative only after all relevant contributions reject; a rejecting source cannot change a qualifying source's representative rank key. Scoped negative results and full IDs are charged to the selection ledger. Repeated occurrences do not restart the pass or consume pagination. Exhaustion fails rather than evicting entries and repeating qualification. |
| T18: candidate disappearance | Seed an index candidate A with no surviving payload in its retained view before the existence probe; separately lose its retained read view after its position is published. Include OFFSET/LIMIT and next-page queries against a frozen visibility reference. | Before publication, missing A is skipped consistently with unary semantics and surviving result positions are dense. After publication, read-view loss yields non-OK, no silent position gap, no replacement/refill and no A completion. Release all retained node read handles on either outcome. |
| T19: identity-state exhaustion after output | Finish B, then exhaust the exact selected/examined-ID budget with new candidates; repeat with negative-qualification entries and large variable-length IDs. | Return `RESOURCE_EXHAUSTED` midstream, cancel scans/retrieval and release leases. B stays completed, the query fails, and unfinished traces remain incomplete. Charge actual retained capacities and full ID bytes; no approximate membership, silent eviction or requalification fallback. Test through gRPC and HTTP. |
| T20: execution tracing preflight | Set `trace=true` for native gRPC, BydbQL and HTTP requests. | Reject `UNIMPLEMENTED` before header, phase-one scans, payload reads or completion events. No buffered execution-trace fallback. |
| T21: header and effective ceilings | Inspect TRACE_SPANS semantics and boundary-sized trace, stream and measure records; independently lower the shared frame flag, request max_chunk_bytes, native sender/receiver caps, public send/receive caps and available credit. | Every data/control/schema frame respects its effective fully encoded ceiling; native framing can differ from public framing, with incremental refragmentation and exact offsets. No oversized-row or oversized-tag escape exists. Validate optional FinalStats completion reason/nodes_queried and separately omit it; its absence does not invalidate otherwise successful transport completion. A cap too small for the fixed fragment/control envelope fails explicitly. All three models obey the same hard-cap contract. |
| T22: real HTTP terminal status | Run through the actual gateway: normal gRPC OK; truncated downstream after data; upstream non-OK after B completes; upstream OK with incomplete A fragments; validation-state budget exhaustion. | Only valid upstream OK with complete trace state produces the terminal success envelope. All other variants remain failures, preserve completed B when observable, and never synthesize success at EOF. Gateway uses the same metadata-only fragment rules as bydbctl, charges active fragment/completed-trace state and native-decode/JSON-encoding overlap, and cancels upstream when its budget or downstream connection fails. It retains neither whole payloads nor all emitted span IDs. |
| T23: exact trace IDs and frontier expiry | Inject identical hash/fingerprint values for different full IDs A and B, including rejected candidates. Repeat candidates exactly at a potential eviction boundary, then strictly beyond it, for ASC/DESC across all sources. | Full-ID equality preserves both identities. No eviction at equality or while any source could still supply the ID. Only a proven all-source frontier beyond every possible occurrence permits removal; otherwise retain query-lifetime state. Completion alone never permits selection-ID eviction. Repeats after a claimed safe boundary expose an invalid proof and fail the test. |
| T24: plan shapes and distributed rank | Cover default `OrderBy=nil`, explicit trace-ID ASC/DESC, non-indexed qualification, explicit-ID lookup, multi-group/stage selection and index-key ASC/DESC. Give A different candidate keys on two nodes and include tied keys. | Required shapes stream via bounded candidate/read-handle paths. A ranks by its minimum qualifying key for ASC or maximum for DESC; payload retrieval includes all routed sources, not just the matching node. Default trace-ID order is bytewise ID order. Equal index-key ties use fixed source ordinal/local encounter order after all heads/EOF are known, without buffering the whole tie run. Plans lacking an incremental ordering operator fail preflight; required residual tag/span-ID qualification is not silently excluded. |
| T25: window larger than admission | Keep the real initial 256-ID window, set active cap K=2, block admitted A/B and instrument cursor ownership for C and every later ID. | Metadata selection may reach its bounded window/queue limits, but C has no payload cursor or payload decode before admission. Releasing a slot admits C; cancellation frees window metadata and retained read handles. Repeat window growth so its size cannot bypass K. |
| T26: global qualified quota | Each node emits repeated IDs, rejected candidates and missing candidates before later valid IDs; use OFFSET=1/LIMIT=2 with candidates crossing nodes. | Local raw candidate streams are not blindly capped at OFFSET+LIMIT. Stop after the global distinct qualified/nonempty quota is established or all sources end. Verify two correct results and dense positions. An optimized local cap is allowed only with a demonstrated safe proof for that plan. |
| T27: retained-view lifecycle | Exhaust or close the candidate Scan while per-trace retrieval is running, pause payload consumption beyond the view's renewal interval, then separately cancel or terminate the coordinator. | Closing selection does not free an active retrieval's view. Bounded control renewal keeps a live query's view valid despite data backpressure, without extending the caller deadline. Explicit release is idempotent; cancellation releases all references; coordinator loss expires handles within the declared lease. A stale handle fails rather than reopening changed data. Exercise native retrieval and standalone ownership equivalents. |
| T28: oversized tags and typed records | Across trace, stream and measure, exceed one frame with a supported tag value, ID, array/value or projected schema; split inside length prefixes, multi-byte UTF-8 sequences and typed values. Repeat with multiple large fields and small payloads. | Incremental encoding/parsing preserves exact typed values, nulls, projection order and identities. IDs/tags need not fit the first fragment. No full-record marshal or reassembly allocation occurs; a logical row counts once only after the final valid fragment. Independently admissible records complete even when their encoded size exceeds the frame ceiling. |
| T29: HTTP and cross-hop limits | Exercise all three models through the real gateway with smaller HTTP event caps than native/public frame caps; vary base64 remainder lengths, JSON envelope overhead and numeric offset widths at exact boundaries. Repeat with request caps below server caps and the reverse. | Measure each complete JSON event and encoded gRPC/native frame against its own hard cap. Gateway derives a safe upstream chunk ceiling or incrementally refragments without whole-record reassembly. Reconstruction is exact; neither compression nor a payload-only size estimate bypasses a cap. An undersized fixed envelope is rejected, while oversized record metadata fragments normally. |
| T30: partial metadata and cleanup | Cancel or inject truncation while a large tag, ID, schema/control record or measure typed value is partly parsed, across all three models and HTTP; inject duplicate final fragments and terminal success with an unfinished record. | No incomplete row or success is reported. Incremental parser, encoder, native/gateway buffers and leases release; upstream work stops. Errors are bounded even when declared lengths are enormous. No implementation retains the full partial record merely to validate termination. |
| T31: gRPC message versus transport frames | Use real server-streaming calls for each model with compression disabled, a 1 MiB receive limit, and an 8 MiB logical record. Send it once unsplit and once in application messages at most 256 KiB; hold later fragments behind a barrier. Repeat the framing boundary in a bidirectional harness. | The oversized single message fails despite HTTP/2 fragmentation. Bounded application messages deliver exact content, and Recv returns the first fragment before releasing the remainder. Bidirectionality does not bypass message limits. Count complete encoded message bodies including wrappers, excluding the five-byte gRPC prefix. Reserve before encoding; neither custom codecs nor the receive path may rebuild a whole logical record to forward it. |

For T8 also fill N2's bounded queue while N1 drains beyond the remote-idle
interval. A source locally paused by backpressure must not be falsely classified
as remotely idle. A real remote stall, deadline or cancellation must still fail
and clean up. Record which timer is armed and why.

T2 also covers span-ID predicates and correlated tag predicates: different spans
must not jointly satisfy a predicate that requires one matching span. Encountering
an early nonmatch cannot cache a negative result before later span 900 is examined.
T9 includes trace-ID and supported index-key ordering, ties, repeated IDs after an
earlier trace completes, and IDs split across groups/stages. Check result_position
against the final reference rank, not the first index hit's arrival order. Use
unique-key fixtures for strict unary rank/page parity. Unary equal-key tie order
is unspecified: tie fixtures freeze source order for the new implementation and
accept a valid tied subset against unary, rather than requiring lexical trace-ID
ties or sorting an unbounded equal-key run. Plans without a bounded incremental
ordering proof must fail before any payload.
T12 also rejects wrong completion counts, direct-record plus fragment encoding
for one logical record, missing required projected fields at record completion,
integer overflow and completion with an unfinished fragmented span. Check native,
public and HTTP incremental decoders. Fragment record IDs are framing identities;
deduplication still uses each model's logical identity.

Fairness is tested at scheduler opportunities, not as an arbitrary wall-clock
promise. With two ready traces, a round-robin scheduler should dispatch B on the
next turn after A's current quantum. Blocking storage calls must not run on the
only scheduler goroutine. Exhausted global memory or a stopped client may pause
all traces; report those shared-resource cases rather than claiming unlimited
independence.

### Real-storage bounded-prefix gate

Use A2 fixtures of 1,000 and 10,000 spans with the same initial blocks. Freeze a
prefix of B storage blocks sufficient to produce a complete prompt span and an
I/O read-ahead allowance R. Stop read/decode at block B+1. Require the client to
receive the complete prompt while the barrier remains closed. Before it arrives,
decoded blocks must be <= B and payload bytes read must be <= the compressed
prefix bytes + R. Do not enlarge B or R for the longer trace. Report and charge
index/metadata work separately. Repeat with phase-one T1 and blocked-trace T3 to
prove both stages and cross-trace scheduling, not merely a pre-buffered sender.

Also run A0 against the pinned incremental-index baseline using identical ordered
queries and data. Measure on the client monotonic clock from request dispatch to
the first complete span, including selection setup and probes, not just the first
ID or fragment. Record phase-one cursor timing as a separate server diagnostic;
do not subtract clocks from different processes without a validated clock model. Require the new/old latency
ratio's upper 95% bound <=1.10 separately for first-query and warmed samples. This
is a regression gate preserving an existing improvement, not a claim of a new
improvement; passing a bounded-prefix barrier alone does not satisfy it.

The physical manifest must identify parts, segments, span IDs, block bytes and
observed cursor order. Timestamps alone do not establish traversal order. For A5,
verify the intended large-span placement after compaction; report an infeasible
layout instead of claiming a first/middle/last run. A periodic 30 ms paused / 10 ms
running node is a separate load perturbation, not a substitute for these barriers.

## Memory ownership and individual-span limits

Freeze a byte ledger before running each gate. It includes bounded phase-one ID
batches and selection/order state, including exact full IDs for selected,
examined and negatively qualified traces; retained per-node read handles; active
trace/source metadata; exact seen-span-ID state per active trace; compressed and
decoded storage units; incremental typed-record encoder/parser state and any
retained projected tag or ID owners; duplicate-fragment skip
cursors; fragment bytes; encode/decode overlap; queued frames; gateway active
validation and completed-trace records; and measured transport read-ahead.
The client records completed IDs/positions separately from active assembly state;
report its query-lifetime state rather than charging it to a server lease. Include
capacities and pooled live owners, not just slice lengths. No external spill path is assumed by this design.

The baseline HTTP receiveWholeChunks interceptor allows math.MaxInt32 messages;
T21/T22/T29 must verify configured native/public and HTTP caps across trace,
stream and measure forwarders. Their budgets include retained view/control
metadata, incremental parser state and validator growth, not only currently queued
payload bytes. Huge declared record/field lengths never authorize an unchecked
allocation; a transport consumer can validate and drain large fields incrementally.

A schematic bound is:

```text
query memory = selection state + active metadata + exact dedup state
             + simultaneously live decode units + queued/encoding frame bytes
             + transport buffers
```

All terms must fit the actual admitted lease, with transport memory additionally
accounted at process level where it is outside that lease. An active-trace cap
alone is not a memory bound: one active trace can have many span IDs and a large
decode unit. Exact dedup must charge growing identity state and fail predictably
when admission cannot fit it; it must never become approximate or silently evict
IDs. Selection/negative-ID
state may expire only after a proven all-source frontier has passed every possible
occurrence; otherwise retain it for the query lifetime. Cardinality is unknown at
initial admission, so a midstream `RESOURCE_EXHAUSTED` is a specified failure, not
an unexpected admission-only condition. Repeated rejected IDs cannot trade that
failure for unbounded requalification work. If all slots wait for memory,
the implementation must release/reject work rather than deadlock with buffers
that can only be freed by admitting additional work.

Test fixtures below and above the encoded frame ceiling, query allocation budget,
and actual transport message limit. A span larger than one message is deliverable
through fragments when ingestion and the decode unit fit their budgets. A stored
unit that cannot be decoded within the lease requires a predictable non-OK result,
no OOM and released owners. Fragmentation alone does not fix that storage limit.
Tags, IDs, supported typed values and schema/control records larger than a frame
must fragment as well; their size alone is not a transport rejection reason.
Fail explicitly if the available ceiling cannot fit the bounded fixed envelope or
if actual retained state/storage units cannot fit admitted memory. Never silently
exceed a hard limit or collect a whole record to discover its encoded size.

The writer's 2 MiB span-byte flush target does not bound every decode unit after
compaction. Publish maximum compressed/uncompressed units including tags and IDs.
An indivisible oversized compacted block is a disclosed limitation, not a capacity
pass. Do not split stored fixtures artificially to hide unsupported decode cost.

### Frozen small-fixture ledger

Use the following conservative 8 MiB lease envelope independently for each
participating process in the scheduler fixture. These are **budget caps**, not
measured implementation costs; the harness must report actual charges and reject
a fixture whose owners cannot fit. Co-hosted gateway work shares the liaison
ledger; a separate gateway needs its own reported budget. Count an owner once,
even when referenced by multiple operators.

| Retained owners | Cap | Arithmetic or scope |
| --- | --- | --- |
| Simultaneously live storage units | 2 MiB | K=2 x at most 2 sources x 512 KiB combined compressed/decoded ownership per source. If 512 KiB describes only decoded bytes, the extra compressed owners must also fit this cap. |
| Native source queues | 256 KiB | 4 queues x one 64 KiB fully encoded frame. |
| Encoding/decoding overlap | 512 KiB | Temporary buffers distinct from charged storage/source frames. |
| Public output and reserved scheduling credit | 256 KiB | At least one 64 KiB quantum reserved per active trace; remaining credit covers bounded in-flight/queued ownership. |
| Candidate windows, exact examined IDs and negative cache | 1 MiB | Full ID bytes, capacities, ranking state and hash-table overhead. |
| Per-trace exact span dedup state | 1 MiB | Sum over all active traces. |
| Read handles, source metadata, retained tags and duplicate-skip state | 512 KiB | No hidden per-window payload cursors. |
| Gateway validation records | 512 KiB | Active fragments and completed IDs/positions if co-hosted. |
| Other charged scratch and retained allocation capacity | 1 MiB | Publish the actual owner breakdown. |
| Unallocated lease headroom | 1 MiB | Residual reserve, not permission to enlarge a frozen category. |
| **Total admitted lease** | **8 MiB** | 2 + 0.25 + 0.5 + 0.25 + 1 + 1 + 0.5 + 0.5 + 1 + 1. |

Freeze and report transport read-ahead/process allowance separately wherever it
cannot be charged to this lease; the 8 MiB lease does not claim 8 MiB total RSS.
If real retained costs exceed a category or the residual lease, admission must
reject or the test must report exhaustion. Do not revise the ledger during a run
to make it pass. Larger fixtures have separately frozen budgets.

## Correctness oracle and bounded client

The generator defines selected traces, their logical ranks and an exact mapping
from `(trace_id, span_id)` to winning payload and projected tags. Validate query
selection against an independent small reference evaluator and unary results where
semantically applicable. Never compare only counts. Fragment checks validate byte
content incrementally against the seeded generator, along with record kind/ID,
offsets, final length, logical identity, typed tags and final markers. A compact exact bitset can track seeded
span ordinals; report its memory separately from production ID maps.

The primary verifier parses typed fragment bytes incrementally and releases them,
including giant tags/IDs and fields crossing fragment boundaries. It keeps bounded
active-record/trace metadata and does not assemble all prompts, tags or traces.
Retain compact completed identity/position records until query termination to
detect late data or repeated completion, and report this query-lifetime state
separately from active assembly buffers.
Validate projected tag sequence and explicit nulls in request order, not an
unordered tag map. Interleaved events do not change logical ranking. Track complete
spans, completed traces and terminal query status separately; reject missing or
duplicate completion and any data after completion.

Small fixtures may reconstruct complete traces for direct comparisons. A client
that chooses whole-span or whole-trace reconstruction is a separate benchmark
whose memory may grow accordingly; do not hide that cost in the main streaming
verifier. The primary suite proves BanyanDB delivery and an incremental consumer,
not OAP application behavior.

## Fair comparison and environment

Compare new span streaming with unary Query and a pinned historical whole-trace
StreamQuery revision. The historical path is the primary performance regression
comparator where both return the same logical results successfully. It is not a
second supported mode in the new server. Run revisions on identical immutable
data and record ingestion/storage compatibility. Keep requests, projection,
logical limits, allowances and transport send/receive limits equal. Wire bytes
can differ because framing changes; measure that overhead.

Use dedicated, pinned resources: one liaison and two data nodes, each with a
separate two-CPU cpuset, GOMAXPROCS=2 and a recorded memory limit. Pin the client
separately. Start with 1.5 GiB per server and record actual admitted query leases,
cgroup limits, page cache, peak process memory and host headroom. The host must
supply the declared resources. Label shared-resource runs separately; the existing
one-container 4-CPU/6-GiB layout is a contention/compatibility run, not the primary
10% regression gate. Publish commits, image digests, compiler and hardware.

Use real ingestion and native transport. Establish a recorded flush/compaction
state, then freeze writes and retention during pairs. Include compacted and
overlapping-parts layouts. Use identical storage compression; disable transport
compression for primary comparisons and run a named identical-settings compressed
subset. HTTP JSON/base64 costs need separate measurements, not a gRPC ratio.

Primary shared frame and HTTP event caps are each 2 MiB, using
`--streaming-max-frame-bytes` and `--streaming-http-max-event-bytes`, with a 256-span
batch count cap and fragment data sized after all encoding overhead. Sensitivity
runs use 256 KiB, 2 MiB and 8 MiB caps, explicitly configuring both flags for each
model and process. Legacy chunk count units are whole
traces and must be reported as such. T4/T5's 64 KiB test quantum is an intentional
fairness stress setting. Record admitted active traces and per-trace/source queue
limits in every run. Main query concurrency is 1; selected A3/A7/A8 runs use 4 and
16 independent queries, separately from multiple active traces within one query.

For each case publish the following effective-cap table with actual configured
limits and measured maximum encoded frame sizes. Let `N` be the native-frame
ceiling: the minimum of its configured shared flag, applicable propagated request
cap, native sender/receiver limits and
available native queue/encoding credit. Public quantum `Q` is independently the
minimum of its configured shared flag, `max_chunk_bytes` for any of the three
models, server send limit and available
public queue/encoding credit. The benchmark additionally configures and checks the
client receive limit; it is not implicitly negotiated by the server. Account for
the fragment envelope before choosing record bytes, and measure HTTP JSON/base64
expansion against its separate cap `H`. No equality between N, Q and H is assumed:
liaison/gateway refragmentation must respect each applicable cap. A row cap is an additional limit and cannot
increase either byte ceiling. Record the actual queue-client receive setting for
native traffic; the liaison server receive setting for incoming requests does not
set the response ceiling. Control/schema records obey the same frame ceiling and
fragment when necessary. Memory credit can lower a frame size; no configured
minimum forces a frame larger than the available credit.

| Case family | Native target / public target | Additional count cap | Effective values to freeze before timing |
| --- | --- | --- | --- |
| T scheduler fixtures | 64 KiB / 64 KiB | At most 256 complete spans per batch | N and Q after the independent transport/credit minima; a smaller result is recorded, never silently treated as 64 KiB. |
| Primary paired/capacity runs | 2 MiB / 2 MiB | At most 256 complete spans per batch | N and Q after minima; actual small-span batches may reach the count cap first. |
| Sensitivity runs | 256 KiB, 2 MiB, 8 MiB targets, named individually | Same 256-span cap | One frozen N/Q pair per run, including independent native/public mismatches. |
| T21/T29 boundary runs | Caps above and below each tested native/public/HTTP transport or credit limit | Include row cap 1 and 256 | Exact lower effective ceiling, fragmented oversized metadata, rejection only when the fixed envelope cannot fit or another admitted resource is exhausted, and no oversized frame/event. |

For fairness gates, a scheduling quantum is one actual bounded data frame, even
when the count cap or a short span makes it smaller than Q. This makes the 64 KiB
scheduler test and 2 MiB performance target explicit, distinct experiments.

A slow consumer drains at 8 MiB/s of raw payload, with bounded read buffers. Use
byte-based pacing, not one sleep per frame. Pause reads for 2 seconds with a longer
send timeout, then separately exceed the timeout. Record actual transport
read-ahead; application pause does not immediately stop gRPC's internal reads.

### Fixed measurement procedure

Preflight A2's 16/32/64-span candidates, A3's miniature variants and larger capacity
sizes under frozen limits. Publish these untimed outcomes, then freeze paired
sizes, expected capacity failures and sample counts. Do not invent a ratio when
one revision cannot complete. Unexpected timed failures remain failures.

Use exactly 10 independent fresh-process pairs for each paired case, alternating
old/new execution order. Collect one first query and exactly 10 warmed attempts
per process; all attempts must succeed. The process pair is the independent unit.
Predeclare the statistic: full-drain latency and throughput gates use each
process's median of its 10 warmed attempts; the first-query sample is reported
separately and never substituted. A0 ordered-query first-complete-span and the declared
first-complete-prompt latency gates each require two separate comparisons: the
first-query sample and the warmed median. Both must pass their respective gate.
Let r_i be new/old for the same statistic in each process pair;
calculate the geometric mean and two-sided 95% interval as
`exp(mean(log(r_i)) +/- 2.262 * sample_sd(log(r_i)) / sqrt(10))`.
Publish samples and log-ratio assumptions. Gates apply per predeclared case, not
as family-wide 95% coverage. Publish the predeclared case count and explicitly
warn that many cases make occasional inconclusive outcomes likely; do not claim
multiplicity-adjusted confidence. Intervals crossing a threshold are inconclusive;
do not extend sample counts conditionally or retry until favorable.

Use exactly three fresh-process full-drain runs per large capacity case and report
all outcomes. Profile separately from timing. Process restart does not clear OS
page cache: document controlled cache state or call it uncontrolled. The above
sample counts do not support a p99 gate; collect at least 1,000 successful
observations in a separately declared experiment before applying one.

## Measurements and acceptance gates

| Dimension | Required report |
| --- | --- |
| Selection | Index matches, unique trace IDs, selection latency, first ID handoff, phase overlap, logical ranks and pagination. |
| Responsiveness | First fragment, first complete span/prompt, B completion while A waits, per-trace completion, terminal query status and inter-frame gaps. |
| Completion | Wall time, queries/s, spans/s, raw payload MiB/s, successful paired ratios and fixed intervals. |
| Correctness | Selected IDs, exact payload/tag checks, fragment validation, duplicate winners, completion/source state and error outcomes. |
| Memory | Per-server/client RSS and live heap, lease high-water, ID and dedup state, active slots, decode units, queues, encoding overlap and transport buffers. |
| Cost | CPU, allocations, GC, disk bytes/blocks, network bytes, temporary-storage I/O and post-cancellation work. |
| Limits | Actual leases, message ceilings, frame targets, admission/queue bounds, largest decode unit, rejection reasons and cleanup duration. |

1. **Correctness:** every deterministic T case passes with zero lost/duplicate
   logical spans, incorrect winners, rank changes, malformed accepted sequences
   or leaked owners. gRPC and HTTP completion behavior is verified independently.
   All-span phase-two semantics and interleaving are mandatory, not optional modes.
   T21/T28/T29/T30/T31 also pass for stream and measure, preserving their ordering,
   deduplication and pagination semantics while fragmenting complete typed records.
2. **Pipeline and fairness:** T1 and the real-storage prefix gate pass at both
   lengths with unchanged prefix allowances. T3/T8 allow independently ready B to
   complete while A is blocked; T16 instead requires bounded waiting when every
   active trace depends on the same delayed source. T4 dispatches ready B on its next fair turn. T5 documents the unavoidable
   in-flight send barrier instead of asserting impossible transport bypass.
3. **Performance:** for every predeclared successful paired full drain, completion
   latency ratio upper 95% bound <=1.10 and throughput ratio lower bound >=0.90.
   Include A0, Small and feasible prompt cases. A0 additionally requires
   ordered-query first-complete-span ratio upper bound <=1.10, separately for first
   query and warmed median against the pinned existing incremental index path. For predeclared multi-block prompt
   cases, first-complete-prompt latency upper bound must be <1.0; a tiny first
   fragment alone does not pass that gate. One-span and unavoidable ordering/source
   precedence barriers have no unconditional first-prompt improvement requirement.
4. **Capacity:** traces larger than whole-trace message/budget capacity complete
   under identical new-path limits when all actual storage units and exact state
   are admissible. Verify every fragment. Record an unsupported unit separately;
   never count a baseline failure as a measured speedup.
5. **Memory:** freeze and enforce the full ledger for every run. For fixed-width
   A2 scaling, retain the diagnostic ceilings of <=64 MiB query-attributed retained
   heap per server and RSS growth <=25% of its allowance (384 MiB at 1.5 GiB), in
   all three capacity repetitions. These ceilings do not enlarge a smaller actual
   lease. Growing exact-ID state and storage metadata remain charged and disclosed.
   For multiple active traces, the budget must include all their simultaneous
   decode/state owners; fixed record-byte queues cannot grow with total result
   bytes, oversized tag size or schema size. Any separately required logical
   identity state remains fully charged; no whole-record transport buffer is hidden.
6. **Backpressure and cleanup:** paused-client queues plateau within the frozen
   budget; neither index scanning nor payload retrieval runs ahead unboundedly.
   In controlled cancellation tests, scans stop and live leases/owners release
   within 1 second. First-fragment cancellation in the 10,000-span A2 case targets
   data-node CPU below 10% of a full new-streaming drain. Do not require immediate
   RSS shrinkage from Go pools. Explain any uninterruptible storage operation that
   prevents the cleanup target instead of silently relaxing it.

## Harness and artifacts

Extend distributed querybench and the standalone runner with these fixtures,
barriers, memory ledgers and incremental verifier. This document specifies the
required tests; it does not claim executable new flags or completed measurements.

CI runs small protocol/correctness cases, native/OTLP two-phase selection,
real-storage prefix tests, multi-trace fairness, source precedence, segment
completion, budget rejection and cancellation. A provisioned performance job runs
the selected large matrix sequentially. Publish fixture and block manifests,
barrier events, baseline feasibility, raw samples, configurations, revisions,
images, commands, failures and separate profiles. Keep inconclusive results.

The report must distinguish first fragment from first complete prompt; local source
completion from public trace completion; trace completion from successful query
termination; and bounded transport fragments from storage decode-unit memory.
State which long and large-prompt workloads work, which limits remain, and the
measured cost of allowing independent traces to make progress.
