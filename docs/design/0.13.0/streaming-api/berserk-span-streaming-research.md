# Berserk span streaming research

Checked against official documentation on 2026-12-25. This is a documentation
review, not a runtime benchmark or an audit of Berserk's server implementation.

## Finding

Berserk supports querying spans as rows and progressively delivering query
results. Its documented public contract does not establish the stronger contract
proposed for BanyanDB: an append-only stream of complete spans, with explicit
completion of each trace before the whole query finishes.

Berserk's tracing interface distinguishes matching span rows from traces
containing those spans and has a separate single-trace waterfall view. This
supports treating spans as queryable records; it does not alone prove how the
waterfall is delivered internally.
[Official trace UI parameters](https://docs.bzrk.dev/docs/ui/url-parameters/)

The live `trace-find` documentation describes trace-summary output, without
per-span output; downstream `project` selects summary columns. This differs from
querying the span table directly. The live canonical page was checked by direct
HTTP fetch because a cached `/docs/` version claimed span projection support.
[Current trace-find comparison](https://docs.bzrk.dev/query-language/compared-to-traceql/)

## Result delivery and completion

The gRPC response carries schema, row batches, progress, metadata, and query
completion or error frames. The published frame definition has no per-trace
completion variant. `RowBatch.finality` distinguishes provisional rows, which a
later iteration may replace, from final rows, which later iterations retain and
may extend. Progressive delivery can prove finality for some ordered queries;
final-only delivery waits until execution finishes. Delta encoding represents
replacement snapshots rather than introducing trace boundaries. These are
documented wire semantics, not evidence that every query streams append-only.
[Official gRPC API and protobuf](https://docs.bzrk.dev/docs/access/api/query-grpc/)

Within one result iteration, clients append batches. A different nonempty
`result_iteration_id` requires clearing accumulated rows across all tables.
`is_iteration_complete` closes that table's current iteration; metadata closes
the snapshot. Neither says a particular trace is finished. Documentation also
warns that oversized rows can be omitted and reported in warnings.
[Official streaming protocol](https://docs.bzrk.dev/docs/access/api/)

For example, one snapshot could contain spans A1 and A2, and a later snapshot A1,
A2, and A3. That example illustrates snapshot replacement, not an observed test:
the client must not append both snapshots and duplicate A1/A2.

For a query restricted to one trace, successful query completion is the available
completion boundary in the documented protocol. However, completion must be
interpreted together with query limits, time bounds, warnings, and partial
failures. The protobuf explicitly permits a satisfied `take N` query to report
completion without reading more input, and has an incomplete outcome for unread
input. Consequently, query completion alone cannot prove all stored spans were
returned.
[Completion and outcomes](https://docs.bzrk.dev/docs/access/api/query-grpc/)

## Implications for BanyanDB

Keep the proposed distinction between `TraceComplete(trace_id)` and whole-query
completion. A final span batch proves the included rows will not change; it does
not prove there are no further spans for that trace. Likewise, a snapshot boundary
cannot replace a trace-completion marker.

The reviewed documentation does not verify bounded memory at every internal
stage, index-to-client backpressure, exact cross-node span deduplication, or
lossless delivery of unusually large prompt spans. These remain unverified,
rather than proven unsupported. Berserk is evidence for progressive span-row
delivery, not an established implementation reference for all of BanyanDB's
pipeline requirements.
