# Agent conversation benchmark for span-level trace streaming

Status: benchmark design, not implemented or measured. This validates the proposed
[span delivery mode](trace-span-streaming.md); no numbers below are measured results
or claims about typical production traffic. The fixtures deliberately stress long
agent conversations and uneven prompt sizes. They use generated content only.

The initial scope follows [SkyWalking issue #14395](https://github.com/apache/skywalking/issues/14395):
open one native or OTLP trace by its ID, deliver its stored spans incrementally, and
avoid assembling a whole large trace at each hop. The issue reports a 50 MiB OAP
receive limit. Use an explicitly configured 50 MiB client receive limit as one
fixture in the BanyanDB benchmark client, recording its configuration; this is not
a verified universal OAP default. An aggregate trace larger than that limit must
be deliverable when each encoded response and each atomic span fits the effective
limits. Changing the receive limit for only the new mode is not a valid comparison.
This plan tests BanyanDB and its repository-owned consumers. OAP integration and
external client-library changes are outside scope.

## Questions this benchmark must answer

1. Can a client begin processing a prompt after reading a bounded prefix of one
   selected conversation, while later storage blocks remain unread?
2. Can a long trace complete with bounded payload buffers when its total prompt
   bytes exceed the query budget or one response's receive limit?
3. What happens when individual spans vary greatly in size, including one span
   larger than the chunk target or the supported message size?
4. What latency, CPU, allocation and network overhead does span delivery add at
   sizes where both modes can return the same result?
5. Do replicas, lifecycle stages, segment completion, slow clients, concurrent
   lookups and cancellation preserve results and resource ownership?

A stored span remains atomic, including the native or OTLP payload represented by
that span. Passing this benchmark cannot establish that bytes inside an arbitrarily
large prompt span are streamed. Record that limit explicitly.

## Eligible requests and compatibility

Every successful spans-v1 workload proves an exact lookup of **one trace ID** in
the plan, with no residual post-decode tag or span-ID predicate and no index/key
ordering. A wrapper whose only predicate is that same trace ID is allowed only
when the planner proves it tautological after lookup. This is narrower than a
plan merely reporting QUERY_EQUIVALENT. Initial distributed coverage includes
multiple groups, nodes and requested lifecycle stages. Standalone coverage is
single-group only; standalone multi-group is initially rejected.

Use limit=1 for the main workloads. Separately check explicit higher limits, the
default limit, and offset=1 against the same one-ID lookup: there is still at most
one selected trace, and offset=1 returns none. Count logical completed traces,
never fragments. Multi-ID lists, ranges, general search, index-ordered requests,
residual filters, QueryRequest.trace=true and standalone multi-group requests are
rejection cases, not v1 latency comparisons. A future multi-trace benchmark is
outside this version.

The compatibility suite must cover these cases before timing:

- Opt-in spans-v1 acknowledgement before application data; all required data-node
  capabilities confirmed first; mixed-version nodes and missing acknowledgement
  fail without a silent whole-trace fallback. Unknown modes are rejected.
- Native gRPC, eligible BydbQL trace lookup, and HTTP request/response header
  forwarding. Missing or proxy-stripped acknowledgement is not a successful
  negotiation. Measure/stream model requests must not acknowledge the trace mode.
- Default clients keep complete Trace entries with the proposed optional `partial`
  field absent. In opted-in results, `partial=true` denotes an unfinished fragment,
  and explicit `partial=false` ends the trace. Check presence, not just the bool
  getter's default. A final empty fragment is allowed only to complete a trace
  whose payload was already emitted; it must not invent a missing trace.
- Complete one span, multiple fragments, missing trace, offset skip, and final
  data followed by a transport error. Trace completion does not replace the
  required success trailer and successful transport end for query success.
  Progress/trailer rows count completed traces, so they stay zero until final
  delivery; an empty final fragment adds one chunk and its encoded bytes, no span.
- A 1,000-span trace whose only matching tag or span-ID predicate occurs at span
  900, plus a no-match variant: both residual-filter plans are rejected before
  acknowledgement or data, regardless of the match outcome. Also test the pure
  trace-ID wrapper, projection, and exclude_span=true with no residual predicate.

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
not change when a repetition runs the other query mode.

### Payload profiles

| Profile | Definition | Purpose |
| --- | --- | --- |
| Small | 2 KiB per span | Baseline overhead and span-count scaling without large payloads. |
| Fixed prompt | 256 KiB per span | Isolate increasing trace length at a fixed maximum span size. |
| Mixed | In each 100 spans: 80 at 2 KiB, 15 at 64 KiB, 4 at 1 MiB, 1 at 8 MiB; seeded shuffle | Many short operations with a small number of very large prompts/results. Mean raw size is 134.08 KiB; report the tail too. |
| Growing history | Four spans per turn: prompt, model response, tool call, tool result. Prompt size is min(8 KiB + 32 KiB * history_age, 2 MiB); other sizes are seeded choices of 2, 16 and 64 KiB. Reset history_age every 64 turns; a second variant does not reset. | Increasing prompts model resent history: cumulative prompt bytes grow quadratically before the cap or reset. In the reset variant age ranges from 0 to 63, so the largest prompt is 2,024 KiB and does not reach the 2 MiB cap. |
| Clustered large spans | Same IDs, size multiset and total bytes as Mixed, with large spans encountered first/middle/last in the controlled physical traversal | Detect burst buffering and distinguish early delivery from later stalls. This does not introduce a public span-order guarantee. |
| One large span | Otherwise small conversation with exactly one 256 KiB, 2 MiB, 8 MiB or 16 MiB prompt; separate boundary fixtures around actual limits | Find the atomic-span cost and safe failure behavior. |

Mixed with 1,000 spans contains about 131 MiB of raw payload; at 10,000 spans it is
about 1.28 GiB. Fixed prompt with 10,000 spans contains about 2.44 GiB. Report actual
bytes including tags and encoding instead of relying on these estimates.

Use two content variants: repeated synthetic conversation prefixes, and seeded
high-variation synthetic text. Report actual on-disk and wire compression ratios.
Do not use a repeated zero byte as the sole large-prompt fixture. Storage compression
is identical for compared modes; disable transport compression in the primary
comparison, then run a named compression-enabled subset with identical settings.

## Workload matrix

These are selected suites, not a Cartesian product. Store an explicit manifest of
every executed combination; skipped or infeasible cases must have a reason. All
query selections below are one-ID lookups, including datasets containing many
other conversations.

| ID | Dataset/query | Required variations | What it establishes |
| --- | --- | --- | --- |
| A1 | One selected conversation, Small | 100, 1,000, 10,000, 100,000 spans | Cost of long chats and growth of exact span-ID state. |
| A2 | One selected conversation, Fixed prompt | Paired-size candidates: 16, 32, 64 spans; capacity/scaling candidates: 100, 1,000, 10,000 spans | Payload-buffer scaling at fixed span width; successful paired regressions separated from baseline capacity failures. |
| A3 | One selected conversation, Mixed | 100, 1,000, 10,000 spans; paired miniature variants keep 100 spans and scale every payload by 1/16, 1/8 or 1/4 | Variable-width prompts and tail costs; miniature variants are labelled separately from the original profile. |
| A4 | One selected conversation, Growing history | 25, 250, 2,500 turns (100, 1,000, 10,000 spans), reset/no-reset | Prompt growth correlated with conversation length and context reduction. |
| A5 | One selected conversation, Clustered large spans | 1,000 spans; large spans encountered first/middle/last | Burst handling and first-prompt latency, with a verified physical block manifest. |
| A6 | One selected conversation, One large span | Listed sizes; just below/above chunk target and actual message/budget limits | Atomic-span delivery, isolation of oversized spans, and clean rejection. |
| A7 | 100,000 stored Small spans distributed across conversations; select one ID | 1,000 traces * 100 spans; 100 * 1,000; 10 * 10,000; selected IDs at varied positions among unrelated IDs | Same stored total, different selected trace lengths; unrelated traces must not be emitted or assembled. |
| A8 | One long Mixed trace among 99 short Small traces; select the long ID | ID sorts first/middle/last among unrelated traces; limits 1, 2 and default, plus offset 1 | Lookup isolation and trace-level pagination without a range-query or cross-trace ordering assumption. |
| A9 | A3 with 1,000 spans over groups, nodes, parts and lifecycle stages | One/two groups; replicas at 0%, 5%, 20%; delay higher/lower-precedence source separately; projection/schema changes; segment-completion subset | Exact dedup, stable winners, complete projected tags, and explicit source finality. |
| A10 | Selected A3/A4 and A6 variants under backpressure | Normal drain; fixed byte-rate drain; paused consumer; slow node; mid-trace cancellation | Bounded in-flight memory, stall handling, and resource release. |
| A11 | One trace with equal total raw payload but different span sizes | At each total of 8 MiB and 256 MiB, use all-2-KiB, all-256-KiB and all-8-MiB spans | Separate total-byte cost from atomic-span size and span-count overhead. Report count and tag/framing overhead; equal raw bytes do not imply equal wire bytes. |

A2/A3 include an aggregate encoded trace above the configured 50 MiB receive cap,
while each response is below it. This is a capacity case if whole-trace mode cannot
deliver under the same receive cap or query budget. Run both distributed and
eligible standalone single-group variants of A1, one successful paired A2 size,
one large A2 size, A6 and the first-block barrier; A9's multi-group cases remain
distributed only. Use the native/OTLP variants on this selected subset rather than
multiplying every row of the matrix.

### Replicas, duplicates and long-lived traces

In A9's main performance comparison, duplicate copies have identical span IDs and
bytes, in distant blocks/fragments as well as adjacent ones. Separate correctness
fixtures vary payloads to check the specified source-precedence winner. Record the
source order and drain the higher-precedence source's selected trace before
emitting spans from the next source. Delaying higher-precedence A before its first
span must block B even if B already has a duplicate; this case has no early-delivery
gate. Delaying a later block of A may allow earlier A spans, but still not B spans.
Delay lower-precedence B separately to test completion waiting and cleanup.
Also let B fill its bounded queue while draining A for longer than the transport
idle interval. B's locally paused read must not cause a false remote-idle timeout;
its queued bytes stay charged and bounded. Independently verify that an actual
remote stall, request deadline or cancellation still terminates and cleans up.

Before claiming baseline parity, reproduce the current merge's first-entry
duplicate behavior: duplicates within the first source entry may survive, while
duplicates in later entries are suppressed. Cover overlapping parts on the first
source and duplicates within later entries. The new design requires exact unique
span IDs. If the old path exposes the quirk, resolve it as an explicit, reviewed
correctness prerequisite within the liaison/deduplication issue and identify that
baseline revision. Never silently
normalize away old duplicates in the verifier or exempt the fixture from a failing
parity gate. Identical-copy performance data cannot substitute for this check.

For A9's segment subset, place one trace across adjacent storage segments and
across the currently supported trace-completion window. A narrow query range
must retrieve exactly the same spans as the existing completion rules, including
eligible spans in widened segments and excluding data outside those rules. Record
the actual completion-window and segment settings; do not promise retrieval of an
arbitrarily old part of a long conversation. Test requested lifecycle stages
individually and together, with copies in two stages during a stable transition
state. Verify projected columns in their request order, with explicit nulls where
a stage/group lacks a value.

Keep TTL from expiring data during performance pairs. A separate deterministic
correctness fixture establishes expiry before lookup and verifies the existing
visibility rules, including completion-segment selection. Publish the reference
time and retention configuration. Never compare modes against changing contents
or count intentionally expired spans as streaming data loss.

## Modes, environment and fair comparison

Compare unary Query, current whole-trace StreamQuery and proposed spans-v1. The
primary regression comparator is whole-trace StreamQuery. Unary is a secondary
baseline and a capacity result when it cannot return the trace. Use identical
requests, stored contents, projection, limits, server allowances and transport
send/receive limits across modes. Never increase a limit for spans-v1 alone.

Run the primary performance suite on dedicated, pinned server resources: one
liaison and two data nodes, each with its own two-CPU cpuset, GOMAXPROCS=2 and
recorded memory limit. Pin the client/verifier to separate CPUs and account for its
memory outside the server limits. Use 1.5 GiB allowed per server initially, but
record both the configured allowance and the actual admitted per-query lease
(often 48 MiB in the existing harness), cgroup limit, page-cache charge, peak
process memory and host headroom. Ensure the physical host can supply all reserved
resources. If it cannot, label the run shared-resource and do not use it to pass
the clean performance gates. Report client verification cost separately.

The existing one-container 4-CPU/6-GiB querybench layout is a separately labelled
contention/compatibility run. Three GOMAXPROCS=2 servers and a hashing client share
those CPUs; it is not the primary environment for a 10% regression decision.
Record image digests, all commits, compiler, host CPU, cpusets, memory limits and
competing host workloads. The previous 8-CPU trace results are not a direct speed
baseline for either new configuration.

Use real ingestion, storage, query and native transport paths. After seeding, wait
for a specified flush/compaction state and capture it in the manifest. Run both a
compacted and an overlapping-parts layout on selected A2/A3/A9 cases. Publish block
counts and maximum compressed/uncompressed bytes, including span IDs and tags.
The writer's 2 MiB span-byte flush target is not a strict bound on every decode
unit: compaction can combine whole blocks, and span bodies are not all retained
bytes. Measure the actual layout instead of sizing leases from that target alone.

For A5, publish each block's part/segment, trace ID, span IDs, raw/encoded sizes and
cursor visitation order in a test manifest after compaction. Verify where the large
spans occur using the observed scan sequence before timing. Use deterministic
test-controlled flush/merge boundaries if needed. If the intended placement cannot
be produced, report it as infeasible, not as a first/middle/last run. Timestamps
alone do not establish emission order. Fake sorted-span sources are useful unit
tests, but cannot validate end-to-end decode work or memory.

Primary chunk target: 2 MiB, with explicit span-mode max_chunk_rows=256 and the
whole-trace settings reported in their trace units. The negotiated mode identifies
the unit; the numeric option alone does not. Sensitivity subset A3/A6 uses 256 KiB,
2 MiB and 8 MiB targets, and 1, 32, 256 spans per chunk. Keep the same byte target
for paired modes. A complete span may exceed the target, never a hard limit.

### Preflight and fixed statistical procedure

Before timed measurement, run feasibility preflight under the frozen limits on
the A2 candidates 16, 32 and 64 spans and A3's miniature variants, then the larger
listed sizes. These are separately reported untimed runs. Freeze the successful
paired-size set, the largest tested successful whole-trace size per profile, the expected
capacity failures, and the sample counts before collecting performance samples.
If no paired size succeeds, report that blocker rather than inventing a speed
ratio. Unexpected timed failures fail that case; do not remove its failed samples.

Use exactly **10 independent fresh-process pairs** for each paired performance
case, alternating whole-trace/spans-v1 order. For each process collect the first
query separately, then exactly 10 warmed query attempts with fixed contents; all
must succeed. Do not retry failures to fill a successful-sample quota. Treat
the process pair, not each inner query, as the independent statistical unit. For
warm measurements calculate the median in each process; for first-query results
use that process's single first-query value. For latency let r_i be spans-v1 /
whole-trace; for throughput use the same numerator/denominator. Calculate the
geometric mean ratio and two-sided 95% interval as
exp(mean(log(r_i)) +/- 2.262 * sample_sd(log(r_i)) / sqrt(10)), using t with 9
degrees of freedom. Publish all per-process values and state the independent-pair
and approximate log-ratio assumptions. Apply each gate per predeclared case; do
not imply family-wide 95% coverage across the matrix.

An interval crossing a threshold is inconclusive. There is no conditional extension
from 5 to 10 pairs, stopping after a favorable result, or pooling an unplanned rerun.
A later experiment needs a separately declared design and report. Use exactly
three independent fresh-process full-drain repetitions for each large capacity
case; report all three absolute outcomes without inventing a comparative CI when
the baseline fails. Profile in separate runs from latency measurements.

A process restart does not clear the OS page cache. Document a controlled cache
procedure or label storage cache state uncontrolled; do not call first-query
results cold-storage measurements without evidence. Collect at least 1,000
successful observations before using p99 as a gate. The fixed repetitions above
do not meet that count; report medians, intervals where applicable and raw samples.

Concurrency is 1 for the main matrix, with 4 and 16 concurrent one-ID lookups for
selected A3/A7 cases. Report admission refusals, successful throughput and aggregate
memory. Distinct query IDs select conversations independently; this is not a
multi-trace request. A per-query bound does not imply the same process-wide bound
at higher concurrency.

Run primary measurements through native gRPC. Require correctness and large-payload
subsets through eligible BydbQL trace streaming and HTTP. HTTP JSON/base64 costs
and limits have their own results, not a direct ratio against gRPC. Include an
BanyanDB benchmark-client fixture with recorded receive and consumer-buffer limits.
It verifies server delivery and bounded consumption, not OAP's application memory
or behavior; those require separate downstream integration work.

## Early delivery, backpressure and cancellation

Implement deterministic cross-process hooks in a benchmark-only build, controlled
through a localhost-only test endpoint or equivalent harness IPC. Scope each hook
to a harness run, query, source and block/span ordinal. Propagate correlation only
through test-only internal context/codec plumbing. Hooks must not add a public
query option or be enabled in production builds. Arm/release and cancellation
acknowledgements must be observable so that a timeout cannot masquerade as a pass.

Use a single-source A2 fixture with an identical first prefix for 1,000 and 10,000
spans, no residual filter, and the first payload identified as a prompt. The
manifest fixes a prefix of B storage blocks sufficient to produce a chunk and a
bounded I/O read-ahead allowance R before timing. Block reading/decoding block
B+1 with the hook. Require a complete nonempty prompt-bearing fragment while the
barrier remains closed. Before that fragment, decoded blocks must be <=B and
payload bytes read must be <=the manifest's compressed prefix bytes + R, independent
of total trace length. Index/metadata reads are reported separately and still
charged. Do not enlarge B or R for the longer trace. This work gate is stronger
evidence than simply being faster than a baseline that buffers the entire trace.

Repeat selected barriers at the data-node and liaison boundaries, including the
eligible standalone path. A barrier on A's later block may permit earlier A
payloads; a barrier before higher-precedence A's first payload forbids bypassing
A with B's duplicate. The latter is a correctness/stall test, not a first-fragment
deadline. Also run the existing 30 ms paused / 10 ms running node schedule as a
separate load perturbation; it does not replace the deterministic storage hook.

A slow client drains at a fixed raw-payload rate (primary 8 MiB/s), with a bounded
read buffer and no accumulating result list. Limit by bytes rather than sleeping
once per chunk, so chunk size does not change the effective rate. A separate case
stops reads for 2 s then resumes, with the send timeout longer than the pause.
Another exceeds that timeout and checks terminal failure and cleanup. Record
transport read-ahead and its byte bound. A final empty completion fragment must
not be charged as payload bytes for rate limiting.

Cancel (a) after the first complete span fragment, (b) after 10% of expected raw
payload bytes, and (c) during decode/send of a large span using a scoped hook.
Record admitted work, scanned blocks and data-node CPU up to quiescence; compare
only with a full spans-v1 drain of that workload. Also inject failure after the
trace's final partial=false fragment but before successful query termination:
the client must report a failed query, even though it observed trace completion.

## Individual-span limits

For A6, separate four outcomes: fits the byte target; exceeds target but fits hard
limits; exceeds the query's available allocation budget; exceeds a transport
message limit. Calculate thresholds from the fully encoded message and required
simultaneously live buffers, not raw prompt length alone. Place fixtures just below
and above the actual threshold, with all settings fixed for paired modes. If an
ingestion limit prevents storing a fixture, report it; do not present it as a query
rejection or bypass it with a fake storage source.

Only the first two categories require complete-span delivery. The last two require
a predictable non-OK status, no success trailer, no process OOM, and released
resources. A huge span must not silently become several same-ID partial spans:
partial applies to Trace, not to the bytes of Span. Include exclude_span=true as a
separate metadata-only eligible lookup, verifying the same IDs and projected tags
with absent payload bytes. It is not evidence of large-prompt delivery, and adding
a residual filter must cause rejection even in this mode.

## Correctness oracle and client memory

The seeded oracle defines the one selected trace ID and an exact mapping from span
ID to the expected winning payload and projected tags. Compare spans unordered
within that trace: no span emission order is promised. Compare each span's projected
tag sequence in the specified projection order, including explicit null entries;
a map comparison that drops nulls is insufficient. Payload checks use the generated
bytes/checksum, not only lengths or aggregate counts.

For each arriving span, verify its value, mark its ID in a compact exact bitset,
then release the payload. Reject duplicate IDs, including duplicates across
fragments. Follow the source-winner contract and resolve the baseline duplicate
prerequisite above before asserting parity. Check counts, fragment flags and field
presence, exactly one valid trace completion for an existing result, pagination,
trailer statistics and terminal status. No span may follow partial=false for that
trace. Empty final completion is distinct from an empty result or a duplicate span.

Use bounded generation of expected payloads, and measure verifier state and CPU
separately. Apply equal verification to successful compared modes; whole-trace
mode still has to decode its complete message. Small fixtures may additionally
reconstruct a full Trace for direct parity. Large client/SDK reassembly is a
separate case whose memory is expected to grow with total bytes; report it rather
than hiding it in the main incremental verifier.

## Required measurements

| Dimension | Required output |
| --- | --- |
| Dataset | Trace/span counts; min/p50/p95/p99/max span bytes; prompt distribution; raw/projected/encoded bytes; seed; physical layout, completion window and largest actual decode unit. |
| Responsiveness | Time to first complete span excluding headers, first prompt, first large prompt, explicit trace-completion fragment, and final query status; inter-chunk gaps. |
| Completion | Wall time, successful queries/s, spans/s, raw payload MiB/s; paired ratios and defined intervals only where both paths succeed. |
| Correctness | Expected/received counts, duplicate IDs, payload/tag checks, optional partial presence, source finality, error classification, and successful/failed/canceled calls. |
| Memory | Each server and client idle/peak RSS and live heap; query charge high-water; payload/decode/encode buffers, seen-ID state, metadata and queues separately; retained capacity and encoding overlap. |
| Cost | CPU, allocations, GC, disk bytes/blocks and network bytes per completed query; payload versus metadata work before first span and after cancellation. |
| Limits | Actual leases, effective options and units, message/write limits, benchmark-consumer buffer limits, rejected allocations, oversized spans/chunks and cleanup time. |

First prompt and first large prompt mean complete application payloads, not a tiny
early tool span. If the first eligible span is itself huge, expose its atomic
latency. A8 queries only the selected ID; there is no later-trace latency or
interleaved multi-trace delivery claim in v1.

## Acceptance gates fixed before measurement

1. **Correctness and compatibility:** zero mismatches, duplicate output IDs,
   protocol violations or leaked leases/owners. Resolve and disclose the existing
   duplicate quirk before claiming default-path parity. Default delivery semantics
   remain whole-trace. Validate explicit trace completion and successful query
   termination separately; all unsupported plans fail before acknowledgement/data.
2. **Early delivery:** pass the real-storage B/R prefix gate at both A2 lengths,
   independently of total trace size. On predeclared multi-block, multi-fragment
   successful paired prompt cases, first-prompt latency's upper 95% ratio bound
   must also be below 1.0. Preflight must identify at least one such paired A2
   case; one-chunk miniature profiles remain regression cases only.
   This ratio is supplementary; it cannot replace the bounded-work gate. There
   is no improvement requirement for a one-span trace or a required precedence
   barrier before its first payload.
3. **Regression:** for every predeclared successful paired full drain, completion
   ratio upper 95% bound <=1.10 and throughput ratio lower bound >=0.90 against
   whole-trace StreamQuery. Include Small and feasible prompt cases. Report an
   interval crossing a threshold as inconclusive, retaining the fixed sample
   count. Regression beyond the baseline's successful sizes is unmeasured, not
   implicitly passed by a capacity success.
4. **Capacity and memory:** supported A2/A3 traces exceeding whole-trace budget
   or message capacity must complete in spans-v1 under identical limits, with
   every payload checked. For fixed-256-KiB A2, retain the existing trace gate:
   query-attributed retained heap <=64 MiB per server and RSS growth <=25% of its
   allowance (384 MiB at 1.5 GiB), in each of the three capacity repetitions.
   Independently, every allocation reservation must fit the actual query lease,
   including transient overlap: a 64 MiB diagnostic ceiling does not increase a
   smaller lease. Freeze a buffer ledger and show payload buffers remain bounded
   as span count grows. Count exact seen-ID state and storage metadata in the
   total budget while reporting their growth separately. Fix the maximum span
   and actual decode-unit size for the scaling comparison.
5. **Variable-width memory:** A3-A6 must charge all retained bytes and overlap,
   fit the lease for accepted units, and fail cleanly when a single span or actual
   decode unit cannot fit. An ingestible trace with individually supported units
   must not fail merely because the path assembles a whole trace. An indivisible
   oversized compacted block is a disclosed limitation, not a capacity pass.
6. **Slow consumer and cancellation:** stalled reads must not retain the remainder
   of the trace. In the controlled test all scans stop and live leases/owners
   release within 1 s of cancellation. First-fragment cancellation in A2 at 10,000
   spans targets data-node CPU below 10% of a full spans-v1 drain. Do not require
   immediate RSS shrinkage from Go pools.

Record expected capacity failures separately from correctness or performance
failures. If the baseline fails, publish its reason and spans-v1's absolute
measurements; there is no valid completion-speed ratio for that pair. A source
priority stall, deliberately rejected filter, or indivisible-span failure is not
evidence of a performance improvement. Freeze gates and supported classifications
before execution and disclose every later revision as a separate experiment.

## Harness and artifacts

Extend distributed querybench with a dedicated agent-conversation suite and an
eligible standalone runner. Reuse startup, resource observation and transport
handling; implement the fixed paired analysis above and a verifier that releases
payloads. This document specifies behavior, not runnable new flags: commands are
to be added with the harness implementation.

CI runs small compatibility/correctness, first-source duplicate parity, native and
OTLP lookup, real-storage prefix barriers, segment completion, budget exhaustion
and cancellation checks. A dedicated job runs the selected large matrix
sequentially on a provisioned host. Capture raw samples, fixture/block manifests,
baseline feasibility, limits, source/dependency revisions, image digests, commands,
error outcomes, hook events and separate profiles. Keep failing and inconclusive
results, including cases not feasible under the available resources.

The report must show each case/mode's status, first-span/first-prompt/trace-complete/
query-complete latency, throughput, server/client memory, dedup state and correctness.
Explain which long single-ID traces now work, which individual spans or storage
units still cannot fit, the limits of baseline comparison, and the measured cost
of the benefit. Link the issue's native/OTLP and configured-receive-cap acceptance
cases directly to their artifacts.
