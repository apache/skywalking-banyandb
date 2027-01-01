# Schema compatibility research for PR #1623

Research date: 2026-12-31. This is documentary research, not an implementation or
a reproduction of database behavior. The reviewed PR head is
[`5f21da4c3630f146e918819cef34db5a2b142603`](https://github.com/apache/skywalking-banyandb/blob/5f21da4c3630f146e918819cef34db5a2b142603/docs/design/0.13.0/schema-diff/README.md).
Its implementation references use `07dc3507`. The local worktree is at
`450c73a3a`, so pinned remote sources were used where the local tree differs.
Unversioned product documentation below means the pages retrieved on this date,
not a guarantee about every installed release.

The [revised design](README.md) incorporates these findings. The assessment below
continues to refer to the original pinned PR, preserving the research context.

## Finding

The design broadly satisfies the original request, but its deployment-safety
contract needs tightening before implementation. Explicit-schema time-series
databases provide useful precedents: Apache IoTDB, TDengine, QuestDB, TimescaleDB,
and InfluxDB 3 Enterprise. There is no need to exhaust the schema-less or
traditional-database fallbacks to find relevant mechanisms.

The useful distinction is between schema declaration, storage compatibility,
application compatibility, and transition safety. Accepting DDL does not establish
that old queries still return complete results or that old writes retain their
meaning. Recommendations below are BanyanDB design judgments; product facts are
linked to their owning sources.

## Alignment with the original issues

[#14496](https://github.com/apache/skywalking/issues/14496) requests read-only
file/server and file/file comparison, field-level explanations, compatibility
classification, eight resource kinds, machine-readable output, distinct CI
outcomes, and exclusion of server-managed metadata. PR #1623 covers these and a
reusable Go comparison layer. Separating importer policy from deployment safety
is appropriate: a shape difference alone does not distinguish additions from
destructive changes.

The [maintainer response](https://github.com/apache/skywalking/issues/14496#issuecomment-8179953878)
requires index changes that hide existing rows to be breaking, accepts directories
per resource kind, and requests binding-time behavior, server-only reporting, and
reproducible tests. The design addresses each subject, but non-blocking notes for
future unsafe transitions do not establish the deployment safety the issue seeks.

The older issues do not require migration or cleanup in this command:

- [#12796](https://github.com/apache/skywalking/issues/12796) proposed versioned
  groups. Its [closing explanation](https://github.com/apache/skywalking/issues/12796#issuecomment-2896450976)
  deferred that mechanism and distinguished ordinary column changes from changes
  to file encoding and indexing modes. Closure does not prove a general versioned
  migration mechanism shipped.
- [#12826](https://github.com/apache/skywalking/issues/12826) proposed removal of
  unused resources but was rejected. Its
  [closing explanation](https://github.com/apache/skywalking/issues/12826#issuecomment-2611587326)
  pointed to moving between groups. Reporting server-only resources without
  implying deletion respects that boundary.

## Changes recommended before implementation

These are findings about the proposed contract, not reproduced runtime defects.
Section numbers refer to the pinned PR document above.

### Future unsafe transitions must affect the deployment verdict

Section 3.3 can return compatible today for a binding that activates tomorrow and
then causes historical rows to disappear from query results. A note cannot protect
a pipeline that deploys automatically on compatible results. The metadata resolver
does use wall-clock binding windows:
[IndexRules and Subjects](https://github.com/apache/skywalking-banyandb/blob/07dc3507/banyand/metadata/client.go#L441).

Compare old and proposed effective rules at the evaluation time and relevant future
activation/expiry boundaries. A newly introduced unsafe transition should block
deployment and report its effective time. Compare both timelines so an identical
pre-existing transition is not mislabeled as a new difference. Actual node
activation timing also needs reload/cache tests.

For a small first release, conservatively block changed future bindings whose
safety is unproven. A horizon can be added later, with an explicitly time-limited
guarantee. Inject the evaluation clock and include it in output.

### Compare the effective post-deployment state

Sections 3.3 and 3.6 need an explicit connection between index resolution and the
promise that omitted server resources survive. In server mode:

```text
effective_after = copy(live_in_scope)
effective_after[each supplied resource identity] = supplied full resource spec
```

This replaces resources, not recursively merged fields. Resolve references against
that effective state, retaining server-only bindings and subjects. Otherwise a
rule supplied without its unchanged binding could appear unused, or an omitted
binding could appear removed. A shared rule can also affect a subject absent from
the files.

Creation status is independent of safety: a new binding targeting an existing tag
must undergo historical-data checks. Section 3.6's general created-is-compatible
rule needs this exception. Offline mode should require complete snapshots and
explain that a left-only resource represents hypothetical removal, not a deletion
performed by ordinary file-application commands.

### Qualify the compatibility promise and fail on incomplete evidence

Keep separate effects for registry rejection, stored data, old queries and old
writes. State supported server versions, topology, write protocols, client reload
behavior and input completeness. Arbitrary application compatibility cannot be
inferred from schemas: adding a field can preserve named projections but change a
wildcard result consumed positionally.

BanyanDB's [measure update contract](https://github.com/apache/skywalking-banyandb/blob/07dc3507/docs/interacting/bydbctl/schema/measure.md#update-operation)
already makes order significant. Keep order checks even though other databases
offer named writes. The revision-gate exception also needs an explicit assumption
that clients reload/retry after schema expiration.

Descriptor coverage tests protect the CLI's compiled schema; they cannot detect
every field in a newer server. Require a supported server/ruleset combination or
reject unknown fields and enum values. Partial collection, unresolved references,
authorization failures and inconsistent snapshots must fail comparison rather than
look like absence. Preserve 0/9/10 and distinct error codes; give unknown safety a
stable reason even if it maps to the breaking exit code.

Include report/ruleset version, evaluation time and source revisions or fingerprint.
These enable a deployment-time recheck without making diff mutate the server.
They do not make multi-resource reads atomic or prevent subsequent changes.

### Preserve scope without overstating partial analysis

The groups/streams/measures-only implementation stage can report structural
differences but cannot promise full deployment safety without required index and
binding context. Rejecting supplied unsupported files does not prove inputs are
complete. Restrict the early contract or defer its safety guarantee until the
dependent kinds are supported.

Keep historical index coverage separate from index configuration. Other engines'
readiness mechanisms explain why additions can be safe there; they cannot justify
downgrading BanyanDB's missing-history case. Until backfill or a complete scan
fallback is proven, retain the breaking classification.

TopN accuracy settings need an explicit policy: accepting changed approximation
quality is not proof of unchanged results. Keep uncertain topology rules
conservative until distributed tests establish behavior.

## Explicit-schema time-series database precedents

| Database | Relevant mechanism | What BanyanDB can learn |
|---|---|---|
| Apache IoTDB 2.0.x | Typed device identity, attributes and measurements; named and positional inserts | Separate identity from values; preserve protocol-specific ordering rules |
| TDengine | Shared supertable schemas, row/schema versions, consumer dependencies | Track identity and dependent consumers, not just column names |
| QuestDB | Explicit typed tables; optimizer use after index completion | Configuration alone is insufficient evidence of historical coverage |
| TimescaleDB | Chunk-aware DDL and index build status | Account for heterogeneous historical storage and partial operations |
| InfluxDB 3 Enterprise 3.12 | Explicit declarations and additive-only evolution | Conservative rules can simplify distributed compatibility |

### Apache IoTDB: schema roles and write protocols

IoTDB's table model separates TIME, TAG, ATTRIBUTE and FIELD. TAG combinations
identify devices; attributes describe devices; fields hold measurements. Its DDL
supports adding columns and dropping ATTRIBUTE/FIELD columns but forbids TAG
deletion. Automatic schema creation is configurable. `SHOW CREATE TABLE`, documented
since 2.0.5, includes defaults absent from the original declaration. A textual diff
therefore needs normalization. The documented ALTER grammar is not evidence of
arbitrary type-change support.
[Table management](https://iotdb.apache.org/UserGuide/latest-Table/Basic-Concept/Table-Management_apache.html).

Named-column inserts allow omitted columns to read null, while inserts without a
column list use physical order. Missing columns and type mismatches can produce
explicit errors. Schema enforcement does not itself eliminate positional-client
hazards.
[Write behavior](https://iotdb.apache.org/UserGuide/latest-Table/Basic-Concept/Write-Updata-Data_apache.html).

For BanyanDB, compare identity, type and order independently. Normalize only
server defaults whose semantics are established; do not normalize a value such
as an interval spelling if the actual validator distinguishes it.

### TDengine: schema identity and dependent consumers

Supertables define typed schemas shared by device subtables; changes propagate to
subtables rather than allowing independent subtable schema edits.
[Basic concepts](https://docs.tdengine.com/quick-start/basic-concepts/).

Current DDL supports column/tag additions and removals, limited variable-length
expansion rather than arbitrary type conversion, and column rename since 3.4.3.0.
New tags default to null on existing subtables. The documentation also warns about
write locking when dropping indexed tags and stale results for certain tag changes
with `tagFilterCache` enabled. Legal DDL can have correctness and operational
consequences.
[Supertable DDL](https://docs.tdengine.com/tdengine-sql/ddl/stable/).

The official data-format header contains row schema versions (`SRow.sver`), schema
versions (`STSchema`) and column IDs (`STColumn`, `SColVal`, `SColData`). These are
building blocks for preserving historical interpretation; the structures alone do
not prove safe rename, drop/re-add or rolling client behavior.
[Data-format source](https://github.com/taosdata/TDengine/blob/main/include/common/tdataformat.h).

Query topics fix their output structure, including expansion of wildcard columns
at creation. From 3.4.0.0, relevant changes require `RELOAD TOPIC`. Recreating a
same-named table changes its identity and does not automatically reconnect the old
subscription. Supertable topics have different evolving-schema semantics.
[Topic contracts](https://docs.tdengine.com/data-subscription/topic/).
Stream documentation separately warns that successful schema changes can leave
streams unable to read or write; queries are not automatically rewritten.
[Stream compatibility](https://docs.tdengine.com/stream-processing/operations/schema-and-compatibility/).

For BanyanDB, dependency analysis must include bindings and TopN computations.
Stable field identities and schema history are potential future engine work, not
features a snapshot diff can substitute for.

### QuestDB: index completion and explicit conversion costs

QuestDB supports typed table declarations. Designated timestamp and partitioning
strategy changes require a new table and migration.
[Schema design](https://questdb.com/docs/schema-design-essentials).
Adding columns does not populate historical values; single-column addition is
atomic, while a multi-column operation can partially complete before an error.
[ADD COLUMN](https://questdb.com/docs/query/sql/alter-table-add-column/).

Its conversion reference distinguishes lossless and lossy conversions. Some
conversions can produce nulls, lose precision or overflow. Native data may require
rewriting, and read-only partitions constrain supported operations. Current
Parquet behavior can instead defer some conversion to reading.
[Type conversions](https://questdb.com/docs/query/sql/alter-table-change-column-type/).

Most relevant here, an added index on an existing SYMBOL column becomes available
to the optimizer when construction completes. This is a concrete readiness
condition, beyond the existence of an index definition.
[ADD INDEX](https://questdb.com/docs/query/sql/alter-table-alter-column-add-index/).
The same reference documents Enterprise restrictions for cold or delta-active
partitions and replicas that can skip index creation while retaining slower
queries. Readiness and capability must therefore be evaluated in the actual
storage/deployment configuration.

Its dbt connector also offers ignore, fail, append and synchronize policies for
schema changes. Those are pipeline policies, not proof that old applications
remain compatible.
[dbt connector](https://questdb.com/docs/connect/connectors/dbt/).

For BanyanDB, a future engine could build and catch up an index before exposing it
to queries, or retain a complete scan fallback. The current diff should classify
the current implementation's behavior; it should not assume those mechanisms exist.

### TimescaleDB: logical schema versus historical chunks

Hypertable DDL propagates to chunks. Current documentation allows several
columnstore schema operations but restricts type conversion while columnstore
chunks exist, and dropping segment/order columns while columnstore is enabled.
Unsupported changes can require conversion back to rowstore and restoration of
policies after DDL.
[Schema alteration](https://www.tigerdata.com/docs/build/performance-optimization/alter-update-table-schema).

Hypercore configuration changes can coexist with older settings in existing
columnstore chunks; newly converted chunks use the new settings. Today's logical
configuration does not describe every historical physical representation.
[Hypercore ALTER TABLE, since 2.18.0](https://www.tigerdata.com/docs/reference/timescaledb/hypercore/alter_table).

Index builds can use a transaction per chunk. A partial failure may leave some
chunks without the index and marks the root index invalid; indexes already built
can still work. This option does not support unique indexes, and the documented
hypertable API does not support `CREATE INDEX CONCURRENTLY`. Successful completion
establishes coverage of all chunks.
[Per-chunk index construction](https://www.tigerdata.com/docs/reference/timescaledb/hypertables/create_index).

For BanyanDB, schema-only analysis cannot prove physical readiness, older schema
generations or storage migration completion. Keep that limitation visible and
require historical-data tests for rules depending on it.

### InfluxDB: explicit enforcement and additive evolution

InfluxDB 3 Enterprise 3.12 offers an explicit mode requiring table and column
declarations before writes. Core does not support that mode. Wrong types and
tag/field mismatches are rejected. Nodes can temporarily lag a declaration and
reject writes referencing a new column; additive evolution prevents a stale
catalog from accepting a write that a newer catalog would forbid. The feature
also changes catalog compatibility: 3.11.x cannot load an explicit-schema catalog.
[Explicit schema enforcement](https://docs.influxdata.com/influxdb3/enterprise/admin/databases/enforce-schema/).

Column changes are additive: no removal, rename or retyping. Repeating a declaration
at the same type is a no-op, and a different type fails.
[Column updates](https://docs.influxdata.com/influxdb3/enterprise/admin/tables/update/).

Earlier InfluxDB Cloud TSM also supports explicit measurement schemas, typed
tag/field declarations, introspection, rejection of invalid writes, and column
additions only. This must not be generalized to OSS v2.
[Cloud TSM bucket schemas](https://docs.influxdata.com/influxdb/cloud/admin/buckets/bucket-schema/).

For BanyanDB, additive evolution is a useful conservative precedent. It still
requires testing positional writes, revision refresh and cluster convergence.
Engine-version compatibility and application-schema compatibility are different
checks.

## ByteDance: identified system, unresolved evolution contract

ByteDance's technical-team article identifies **ByteTSD** as its internal TSDB and
describes named tag/value writes through its Metrics SDK, including tag validation.
The cloud-native team's OneAgent article describes Prometheus Remote Write and
InfluxDB SDK inputs routed to ByteTSD.
[Metrics SDK article](https://developer.volcengine.com/articles/7599494025741566015),
[OneAgent article](https://developer.volcengine.com/articles/7366542000189308954).

These establish the system and input model, not a strict schema-declaration or
add/drop/retype contract. Public ByteDance speaker decks found through mirrors
describe tag dictionaries, shared tag-key-set IDs and adaptive indexes, but were
not used as authoritative compatibility evidence. Such storage representations
do not establish declared schemas, permanent field identities or historical
index completeness.

The public material reviewed did not settle ByteTSD's schema-evolution behavior.
That is an evidence gap, not a contradiction of the user's knowledge. ByteHouse
should not be substituted: its authors describe an OLAP/data-warehouse engine.
[ByteHouse paper abstract](https://arxiv.org/abs/2602.08226).

## Bounded fallback checks

The explicit-schema TSDB evidence above satisfies the first research priority.
The following are small complementary checks, not a reason to pivot the design.

### What smarter implicit-schema ingestion contributes

InfluxDB 3 Core still has typed columns, collision checks, column limits and
identity derived from timestamp and non-null tags. Missing values become null.
Its first write establishes physical column order, and later tag columns append.
Automatic declaration therefore does not mean absence of a stored schema.
[Core schema design](https://docs.influxdata.com/influxdb3/core/write-data/best-practices/schema-design/).

If BanyanDB later adds automatic evolution, useful requirements would be strict
type/role checks, bounded growth, deterministic identity, additive changes and
observable catalog convergence. These would need an ingestion/registry feature;
they are not a replacement for the read-only comparison requested here.

### Traditional schema tools: useful reporting and validation patterns

The original issue cites pg-delta. Its current documentation separates extraction,
diff, planning, proof on a disposable database, and application with a source
fingerprint check. It is documented as a breaking-change alpha, so its current
API should not be assumed stable. Clone-based proof checks schema convergence and
seeded-data survival; that is not universal proof about an arbitrary old
application.
[pg-delta workflow](https://github.com/supabase/pg-toolbelt/blob/main/docs/getting-started.md).

Stripe's Go `pg-schema-diff` distinguishes hazards and builds a replacement index
before dropping the old one. The transferable ideas are separate risk dimensions
and dependency-aware handling. Implementing migration execution would exceed
#14496's scope.
[pg-schema-diff](https://github.com/stripe/pg-schema-diff).

PostgreSQL's concurrent index build scans existing data and tracks validity;
failed builds can leave invalid indexes that query planning does not use. Thus
safe index creation depends on storage-engine behavior, not a generic rule that
all index additions preserve query completeness.
[PostgreSQL 18 CREATE INDEX](https://www.postgresql.org/docs/18/sql-createindex.html).

## Focused verification plan for the eventual implementation

The PR already calls for regression tests. Extend that plan with these concrete
cases; these tests were not executed as part of this documentary research:

| Case | Required observation |
|---|---|
| Old positional writer after tag insertion/reordering | Detect wrong-value placement, not merely a successful status |
| Append with old writers and historical rows | Old fields retain meaning; new fields have documented missing-value behavior |
| New binding on an existing tag | A created resource can still produce a breaking effect |
| Edited rule with omitted live binding/subject | Retained dependencies participate in the effective-state analysis |
| Future activation and expiry | Deterministic boundary tests; unsafe new transitions block automation |
| Existing future transition unchanged | Not mislabeled as a newly introduced difference |
| Index change over old and new data | Test predicates and ordering across both cohorts, after flush/reopen too |
| Staggered schema visibility and revision-gated writes | Supported retry/reload behavior and distributed data meaning remain correct |
| Unsupported fields, versions or incomplete collection | Fail with an error or explicit blocked result; never report compatible |
| Remove then re-add with another type | Document the snapshot limit; do not claim history was verified |
| Same snapshot, reordered files and injected time | Deterministic report; server-only absence never implies deletion |

Start with the pure comparison package and its clock/dependency tests. Add
server-backed tests for every claimed runtime compatibility rule, including
distributed cases where standalone evidence is insufficient. Keep mutation out of
the diff command; enforce that independently at its HTTP boundary.

No reviewed first-party TSDB tool was established to provide the entire proposed
file/server comparison plus conservative old-client verdict. That bounded search
result does not prove no such tool exists. The evidence is strongest for the
underlying schema, dependency and readiness mechanisms, which are sufficient to
improve this design without expanding it into a migration system.
