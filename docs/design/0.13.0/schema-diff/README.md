# Schema diff: compare a schema with a running server

Status: **initial implementation** with conservative rules pinned to `07dc3507`.
The [command documentation](../../../interacting/bydbctl/schema/diff.md) lists the currently
implemented classifications and evidence. Candidate compatible rules below remain blocking with
unknown certainty until their regression evidence is sufficient. Released-version support is not
implied by this milestone directory.
Tracking issue: [apache/skywalking#14496](https://github.com/apache/skywalking/issues/14496).
Code references and original runtime observations are to `main` at `07dc3507`.
Revised using the [schema compatibility research](research.md); those observations still require
committed regression tests before the rules ship.

## 1. Summary

`bydbctl schema diff` reports what would change if a set of schema files were applied, and whether
each change is compatible or breaking. It changes nothing.

```shell
bydbctl schema diff -f ./schema/ --target-version <version>
bydbctl schema diff --from ./old --to ./new --target-version <version>
```

A change is **compatible** only if all of these hold:

1. The registry accepts it.
2. Data that is already stored stays readable and keeps its meaning.
3. Supported previous clients can continue writing and querying under the contract below.
4. No newly introduced scheduled index transition violates these conditions.

The contract covers named query projections and both positional and schema-bearing writes accepted
by the supported server. Clients must handle the documented schema-refresh/retry responses. It does
not prove compatibility with arbitrary application assumptions, including fixed-width wildcard
results, or uninterrupted operation while resources are applied one by one. The verdict describes
the effective schema after installation and its scheduled behavior, not an installation sequence.

Anything else is **breaking**, including a well-formed change whose safety has not been established.
Such a finding has `certainty: unknown` and a stable rule ID, distinct from a demonstrated break
(`certainty: known`). Missing inputs or an unsupported target are comparison errors, not safe results.
A pipeline may accept exit codes 0 and 9 only under the report's assumptions.

Out of scope: applying changes, generating migrations, index backfill, introducing schema history or
stable column IDs, and comparing two live servers. No server mutation is added by this design.

### 1.1 Lessons used from other databases

The [research](research.md#explicit-schema-time-series-database-precedents) provides explicit-schema
TSDB precedents. IoTDB reinforces separating identity from values and named from positional writes;
TDengine demonstrates dependent consumer contracts; QuestDB and TimescaleDB distinguish index
configuration from historical coverage/readiness; InfluxDB Enterprise demonstrates additive
evolution with catalog convergence requirements. These motivate the contract and tests here.
They do not establish that BanyanDB implements the same storage or migration mechanisms.

## 2. What exists today

| Piece | Where | Use here |
|---|---|---|
| Update validation | `StreamUpdate`, `MeasureUpdate`, `TraceUpdate`, `GroupUpdate` in `api/validate/validate.go` | Called as is; a refusal is a breaking change |
| Documented update rules | `docs/interacting/bydbctl/schema/*.md` | The contract for tags and fields: append only, fixed order, no change to existing ones |
| Field-level diff | `DiffFields` in `pkg/transfer/importer/schemadiff.go` | Moved to the new package and shared ([§6](#6-code-layout)) |
| Ignored server fields | `DiffFields`; `CheckerMap` in `banyand/metadata/schema/checker.go` | Starting point; apply the explicit exceptions and strict decoding in §4.2 |

The documented contract for tags and fields — append only, fixed order, no change to existing ones —
is stricter than what the registry mechanically enforces on an update. This command checks the full
contract for callers, without changing what the registry itself accepts.

The importer's `DiffSchemas` answers another question: may these rows be written to that target? Its
classes (`identity`, `topology`, `shape`, `behavior`) select an import policy. They do not say
whether a change is safe: adding and removing a tag are both `shape`. So the importer keeps its
classes, and only the comparison below them is shared.

## 3. Rules

Known breaking changes carry one or more effects. Unknown-safety findings may have an empty
effects list rather than claim an unproven failure:

| Effect | Meaning |
|---|---|
| `rejected` | The registry refuses the update |
| `stored-data` | Stored values become unreadable, are deleted earlier, or change meaning |
| `old-queries` | Queries of the previous application version fail or miss rows |
| `old-writes` | Writes of the previous application version are refused, or stored wrongly |

Each finding also carries a stable rule ID and evidence basis. Unknown safety blocks automation
without inventing an effect that has not been established. Operational cost alone is a note, not a
claim that data or query semantics break. Schema normalization uses only documented server defaults;
order, identity, types and explicitly supplied index IDs remain significant.

The **Basis** column says what a rule rests on: **D** documentation, **V** update validation, **T** an
existing test, **R** observed on a running standalone server at `07dc3507` while writing this design,
**C** reading the code only. The **R** checks used a standalone server with a measure, a stream or a
trace. Every **R** and **C** rule needs a test in the repository before it ships ([§8](#8-test-plan)).

### 3.1 Tags and fields

A write without a `tag_family_spec`, `data_point_spec` or `tag_spec` is matched to the schema **by
position** (`handleTagFamily` in `banyand/measure/write_standalone.go`, and the stream and trace
equivalents). A value whose type differs from the schema's is stored as null, without an error.
This is why the order is part of the contract.

| Change | Result | Effects | Basis |
|---|---|---|---|
| Append a tag to the end of its family, or a field to the end | compatible; older rows read null | | D, R |
| Append a tag family after the existing ones | compatible | | R |
| Insert a tag, field or family before an existing one, or reorder them | breaking | `old-writes` | D; R for tags, C for the rest |
| Remove an entity tag | breaking | `rejected` | V |
| Remove another tag, or a field | breaking | `stored-data`, `old-queries`, `old-writes` | D, R |
| Change the type of a tag | breaking | `stored-data`, `old-writes` | D, R |
| Move a tag to another family | breaking: older rows read null | `stored-data`, `old-writes` | T: `test/cases/schema/tag_family_move.go` |
| Change an existing field | breaking | `rejected` | V, R |

For example, after `region` is inserted between `svc` and `host`, an old client that writes
`[svc, host]` gets `STATUS_SUCCEED`, but its host is stored as the region. After `host` is moved before
`svc`, the two values are swapped, and the row belongs to another series.

A changed type reads as null because a column is looked up by name **and** type
(`unmarshalTagFamily` in `banyand/measure/block.go`).

Properties differ. Their tags are matched by name (`checkPropertyTags` in
`banyand/liaison/grpc/property.go`), so order does not matter. Adding a tag is compatible; removing
or retyping one makes the liaison refuse old writes (`old-writes`).

### 3.2 Streams, measures and traces

| Change | Result | Effects | Basis |
|---|---|---|---|
| `entity` of a stream or measure | breaking | `rejected` | V |
| `interval` or `index_mode` of a measure | breaking | `rejected` | V |
| `sharding_key` of a measure | breaking: new points of a series can go to another shard ([§9](#9-evidence-required-before-release)) | `stored-data` | C |
| `trace_id_tag_name`, `span_id_tag_name` or `timestamp_tag_name` | breaking | `stored-data`, `old-writes` | C |

`interval` is compared as text by the validation, so `60s` and `1m` differ here too.

### 3.3 Index rules and bindings

Rules and bindings are resolved against the effective schema sets defined in §4.2, including retained
server-only resources. A tag can have multiple effective rules: compare the complete resolved set,
including IDs and rule semantics, using the server's resolver behavior. An unused rule is not the same
as a rule whose binding was omitted from the input files. New bindings targeting old subjects and
changes to shared rules must be evaluated on every affected subject, even subjects absent from files.

Capture one UTC evaluation time for the comparison. The pure package receives it as an input; it
never reads the clock. Build the union of future `begin_at` and `expire_at` boundaries in both states.
Evaluate at the run instant, at each boundary and immediately after it using the server's timestamp
precision and inclusive/exclusive predicates; retain the preceding interval's state as well.
Resolve all changes sharing a boundary together. After the last boundary, the effective set is
constant. There is no finite look-ahead horizon in v1.

Compare both the old and proposed timelines, and examine transitions within the proposed timeline
for affected subjects. A new unsafe transition is breaking now, even if it first takes effect later.
An unchanged baseline transition is not a new difference. However, a changed rule, subject or earlier
activation can change the meaning of a later, otherwise unchanged expiry; compare its resolved
context, not just its timestamp. Record `effective_at` and `phase` (`at` or `after`) on scheduled
findings and include them in the overall verdict and exit code.

Historical coverage is not implied by a delayed activation. Writes between deployment and activation
can also lack the new index. Likewise, expiry can affect rows written while a rule was active.
This applies to newly created subjects and tags as well as pre-existing ones. Never infer that TTL has
eliminated all affected rows from schemas alone. If a changed schedule's safety cannot be proven,
emit `scheduled-index-safety-unknown`, breaking with unknown certainty.

Example: adding a binding today that gives an existing stream tag an inverted index tomorrow is
breaking today, with tomorrow's activation in the report. It must not return compatible plus a note.
Adding a tag and its index together may be compatible under the rule below only if their effective
use starts together and no later scheduled transition creates an unsafe coverage gap.

The registry resolver checks wall-clock windows, but node reload/cache behavior can delay activation.
The integration tests must establish the timing assumptions for each supported target. Until then,
changes depending on that behavior remain breaking with unknown certainty.

| Change of a tag's effective rule | Result | Effects | Basis |
|---|---|---|---|
| Initial rule for a new tag, effective with the tag and with no unsafe later transition | compatible after its regression test establishes missing-value behavior | | C |
| An existing stream tag gains a `TYPE_SKIPPING` rule | compatible: a block without the filter is scanned | | R |
| An existing tag gains another rule | breaking: historical coverage is not established | `stored-data`, `old-queries` | R |
| An existing tag loses its rule | breaking | `old-queries`, and for a measure `stored-data` | R |
| `type`, `analyzer`, `no_sort`, `tags` or the ID of a rule in use | breaking | `stored-data`, `old-queries` | C |
| A rule or binding changes, but no subject's effective rule set or transition behavior changes anywhere in the evaluated timeline | compatible | | C |

An index change that makes queries miss existing rows is **breaking**: it changes query correctness
for stored data, even though the registry accepts it and new writes are unaffected.

Why gaining or losing a rule matters:

- **Measure.** The value of an indexed tag is stored in the index and *not* in the column. After a rule is
  added, the value is read only from the index, where older rows have none. After it is removed, the
  value is read from the column, where rows written meanwhile have none, and a filter on the tag fails
  with `mandatory index rule`.
- **Stream.** Values are in both places, but a filter on a tag with an inverted rule selects rows
  through the index, which does not hold the older rows. Ordering by the rule misses them too.
- **Trace.** Each rule has its own secondary index, filled as spans are written. A query ordered by a
  new rule does not find older traces.
- **All three.** After a rule is removed, a query ordered by it fails.

An index definition is not evidence that older segments are covered. V1 neither inspects index
coverage nor assumes backfill exists. A future engine capability may justify a different rule only
after tests establish complete coverage or a safe fallback for historical reads and ordering.

The ID of a rule is part of its index keys. The registry fills in a missing ID, so an ID absent from
the file is not a difference. An ID in the file that differs from the server's is.

### 3.4 Groups

| Change | Result | Effects | Basis |
|---|---|---|---|
| `catalog` | breaking: stored data no longer matches the group's catalog | `stored-data` | C |
| `segment_interval.unit` | breaking: existing segments are named by the unit | `stored-data` | D |
| `segment_interval.num` | compatible: existing segments keep their span | | R |
| Lower `shard_num` | breaking: a reopened segment skips the shards above the new number (`loadShards`) | `stored-data` | C |
| Longer `ttl` | compatible | | C |
| Shorter `ttl` | breaking: stored data is deleted earlier | `stored-data` | C |
| Location or removal of a stage with `cloud_storage` | breaking | `rejected` | V |
| Enable or change a pipeline with a sampler | breaking: it drops stored traces | `stored-data` | C |
| Raise `shard_num`; `replicas`; other changes to stages | breaking until tested ([§9](#9-evidence-required-before-release)) | | |

The documentation already states that the unit of `segment_interval` cannot be changed; the tool
classifies such a change as breaking so a pipeline catches it before deploying.

### 3.5 TopN aggregations

| Change | Result | Effects | Basis |
|---|---|---|---|
| `counters_number`, `lru_size` | breaking, unknown certainty until tests establish a supported approximation contract | | C |
| Any other field | breaking: results stored before and after the change mean different things | `stored-data`, `old-queries` | C |

### 3.6 Whole resources

| Case | Status | Result |
|---|---|---|
| Only in the files | `created` | Validate as on create, then analyze dependencies and scheduled behavior. Creation is not automatically compatible; an invalid spec is an error |
| Only in the server | `only-in-server` | Retained. Absence alone has no effect on the verdict; indirect effects from changed dependencies do |
| `--from`/`--to`, only in `--from` | `removed` | Classify by kind and dependencies; removing a data-bearing resource is breaking, while a provably unused rule can be compatible |

A renamed resource is one `removed` or `only-in-server` and one `created`.

A server-only resource's absence from files never counts as a change or implies deletion. Its
unchanged spec still participates in dependency analysis; an indirect breaking effect does count.
Keep its status `only-in-server` and attach the effect and `caused_by` resource/path. For example,
changing a shared index rule may break an omitted stream without changing that stream's own spec.

A `removed` status is possible only in `--from`/`--to` mode, where complete snapshots are supplied.
It represents hypothetical removal between snapshots, not an action performed by applying files.
A renamed resource remains one old identity and one new identity; name similarity never proves a rename.

## 4. Command

| Flag | Meaning |
|---|---|
| `-f, --file` | Desired schema, compared with the server at `-a, --addr` |
| `--from`, `--to` | Two sets of files; exclusive with `-f` |
| `-o, --output` | `text` (default), `json` or `yaml` |
| `--target-version` | Required server implementation version; must match a published, tested ruleset |
| `--at` | Optional RFC3339 evaluation time for offline comparisons; live mode always captures now |

The server is read through the same HTTP list endpoints, address, credentials and TLS flags as
`bydbctl stream list`. The command only sends `GET` requests. The CLI never starts a shadow server or applies input files.

### 4.1 Input files

The files hold no kind: `bydbctl` takes it from the command (`stream create`, `measure create`).
Guessing it is not safe, as a measure without fields looks like a stream. So the kind is the name of
the directory:

```text
schema/
  group/sw_metric.yaml
  measure/service_cpm.yaml
  indexRule/entity_id.yaml
  indexRuleBinding/service_cpm.yaml
```

The names are `group`, `stream`, `measure`, `trace`, `property`, `indexRule`, `indexRuleBinding` and
`topn`, the same as the `bydbctl` commands, so `bydbctl measure create -f schema/measure/` works on the
same tree. Each file keeps the existing per-resource schema YAML unchanged. A YAML file outside such a
directory, an unknown field, or the same resource twice is an error. This directory-per-kind layout is
the format for the first version; the `schema/<kind>.jsonl` files of a
[data export](../../0.12.0/data-export-import/README.md) can be supported later.

### 4.2 Scope

In server mode, compare only groups mentioned by a group file or another resource's `metadata.group`.
Collect all eight kinds in those groups, including resources omitted from files. In offline mode,
scope is the union of groups mentioned in either input; each directory is a complete snapshot for
those groups. Missing kinds mean empty sets, not permission to skip dependency analysis.

Construct `before` from the live scope or the `--from` snapshot. In server mode construct `after` by
copying `before` and replacing each supplied resource by its full desired spec. Do not merge omitted
fields within a supplied resource. In offline mode `after` is the complete `--to` snapshot.
Resolve subjects, rules, bindings, entity/tag references and TopN sources against these states.
Missing input context and initially dangling references are errors. A represented removal that
invalidates a previously resolved dependency is a breaking change, not missing input context.
Likewise, an update refused by the validator is breaking with `rejected`; invalid create specs are
input errors. Validate cross-resource constraints as well as per-resource rules, retaining the
distinction between a complete but unsafe proposal and an incomplete comparison.
A resource's effects take precedence over its status.

Exclude from semantic comparison: `updated_at`, `created_at`, `metadata.create_revision`,
`metadata.mod_revision`, `metadata.id` (except index IDs as in §3.3), internal groups selected by
`common.IsInternalGroup`, and the generated `_top_n_result` measure. Retain collection revisions
separately for provenance. Generated-resource exclusions must not hide changes to their user-owned
source resources.

### 4.2.1 Collection and target assumptions

Collect every page of every required list response. Reject unknown fields and unknown enum values
before normalization; do not inherit the importer's unknown-field ignore behavior. Fail on partial
responses, denied lists, missing dependency context or decoding errors. Descriptor coverage tests protect
only fields known to the compiled CLI and are not a mixed-version compatibility check.

Use a supported atomic registry snapshot if one is available. With the current per-kind list APIs,
perform two complete collections and compare resource identities, revisions and content, including
additions and removals. Fail if they differ; the caller can retry. Matching collections are only a
stability check, not an atomic snapshot or proof that replicas agree. Record the consistency mode as
`double-read` in that case. Live comparison assumes schema installation is not concurrent with
collection; data writes may continue. A deployment controller must serialize schema installers and
recheck the source state before applying anything.

`--target-version` selects the implementation-specific ruleset in both modes. This is a caller
assertion about the target deployment, recorded as `version_source: declared`; a public API version
alone is not proof of the implementation version or every node's version. Unknown target versions
fail. V1 requires a homogeneous deployment matching the declared target; mixed-version upgrades
are outside its compatibility guarantee. No discovery endpoint or server API is added here.
Rules marked compatible must have evidence for supported standalone and distributed operation;
otherwise the conservative unknown-safety result applies.

### 4.3 Output

Text, JSON and YAML carry the same findings. Resource status describes a direct spec change:
`created`, `changed`, `removed`, `only-in-server`, or `unchanged`. Include an unchanged resource when
it has an indirect effect; set `affected: true` and attribute the effect to its cause. Ordinary
unchanged resources may be omitted. A retained resource is not necessarily unaffected.

The report has these stable fields:

| Field | Meaning |
|---|---|
| `report_version`, `ruleset_version` | Output format version and exact compatibility rule revision |
| `result` | `unchanged`, `compatible`, `breaking`, or `error` |
| `evaluated_at` | Captured UTC instant used for every time-dependent rule |
| `target_version`, `version_source` | Declared implementation version and how it was supplied |
| `mode`, `scope` | `server-overlay` or `snapshot`, and sorted compared group names |
| `collection_consistency` | `offline`, `double-read`, or a supported atomic snapshot mechanism |
| `source_fingerprint`, `desired_fingerprint` | Versioned canonical fingerprints for rechecking the inputs |
| `assumptions` | Client retry/projection contract, homogeneous target, scope completeness and collection assumptions |
| `summary` | Direct-status counts plus a separate `affected` count for resources with indirect effects |
| `resources` | Resource identities, statuses, results and findings |
| `errors` | Stable error codes and context when comparison could not complete |

Every finding includes `path`, `op`, old/new values where applicable, `result`, `certainty`, stable
`rule`, `effects`, `basis` and `reason`. An indirect finding uses `op: effect` and `caused_by` with
the initiating resource identity and path. Scheduled findings additionally carry `effective_at` and
`phase`. Keep evaluation time separate from the earliest time of a future effect.

For example, the following is a JSON finding on an existing stream after creating a binding
whose activation is in the future (the surrounding report and other resources are omitted):

```json
{
  "kind": "stream",
  "group": "sw",
  "name": "requests",
  "status": "only-in-server",
  "affected": true,
  "result": "breaking",
  "changes": [
    {
      "path": "tagFamilies[default].tags[host]",
      "op": "effect",
      "result": "breaking",
      "certainty": "known",
      "rule": "existing-tag-gains-inverted-index",
      "effects": ["old-queries"],
      "basis": ["R"],
      "reason": "The new binding activates an index that does not cover historical rows.",
      "effective_at": "2027-01-02T00:00:00Z",
      "phase": "at",
      "caused_by": {
        "kind": "indexRuleBinding",
        "group": "sw",
        "name": "requests_host",
        "path": "beginAt"
      }
    }
  ]
}
```

The created binding also reports the breaking consequence. Count each resource once in its direct
status, and each indirectly affected resource once in `affected`; these counts are not disjoint.
Sort resources by kind/group/name and findings by path, transition time/phase and rule ID.
Sort set-valued output deterministically without sorting positional schema lists.

Canonical fingerprints include comparison mode, scope, declared target and canonical resource
content; the source fingerprint also includes collection revisions. They exclude response timestamps
and formatting differences. Keep fingerprint format versioned. Fingerprints identify inputs, not
approval or physical coverage. Reuse requires identical inputs and a fresh time-aware comparison.

For errors, emit `result: error` with no usable compatibility verdict; any partial findings are
diagnostic only. A well-formed but unproven change is instead a breaking finding with unknown
certainty. Error and finding IDs are public CI contracts and must not be silently repurposed.

### 4.4 Exit codes

`pkg/transfer/exitcode` already defines 1 to 8 for `bydbctl`. Two codes are added:

| Code | Meaning |
|---|---|
| `0` | No semantic difference or newly introduced effect; server-only presence alone does not count |
| `1` | Usage error or invalid schema file |
| `2` | Server unreachable or credentials refused |
| `3` | Incomplete/inconsistent collection, unsupported target, unknown server schema, or other comparison failure |
| `9` | Differences, all compatible |
| `10` | At least one current or scheduled breaking finding, including unknown safety |

So a failed comparison can never be taken for a compatible one. A run whose only finding is a
server-only resource with no induced effect exits `0`. Exit 9 is intentionally nonzero; CI must
explicitly allow 0 and 9. V1 has no option to collapse compatible differences into 0. Errors take
precedence over 10 and 9; do not return a partial compatibility verdict after collection fails.

## 5. Limits

- **Historical schema versions are unavailable.** Remove-then-readd with a new type can look like a
  plain append on the second deployment. The first removal is breaking; later snapshots cannot prove
  that a name was never used before. The contract assumes no incompatible reuse of historical names.
- **Physical state is not inspected.** An empty group does not make a structural break compatible.
  Current metadata does not prove index backfill, retained-data expiry or migration completion.
- **Client behavior matters.** Revision-gated clients must reload/retry after `STATUS_EXPIRED_SCHEMA`
  and other documented propagation responses. Fixed-width wildcard consumers need application tests.
- **Collection is not installation.** Matching collections do not establish an atomic multi-resource
  snapshot. Concurrent schema writers and later source drift invalidate the comparison's assumptions.
  Application order and intermediate states need a separate installation procedure.
- **The verdict concerns introduced changes.** It is not a health audit of existing schemas. Unchanged
  baseline schedules are not new differences, while changed schedules are checked without a horizon.
- **Topology and version are bounded by evidence.** Standalone observations alone cannot establish
  distributed safety. Mixed implementation versions are outside v1, even if they expose the same API.

## 6. Code layout

```mermaid
flowchart LR
    F["Schema files"] --> L["Loader<br/>bydbctl"]
    S["Server<br/>HTTP list"] --> L
    L --> E["Effective states and dependencies"]
    E --> T["Compare current state and scheduled transitions"]
    T --> C["Classify<br/>pkg/schemadiff"]
    V["api/validate"] --> C
    C --> R["Report"]
    R --> O["text, JSON, YAML,<br/>exit code"]
    C -.->|"DiffFields"| I["pkg/transfer/importer"]
```

`pkg/schemadiff` has no I/O, so an application that installs its schema from code can use it:

```go
// Compare reports direct and induced changes under explicit target and time assumptions.
func Compare(from, to *Schemas, opts Options) (*Report, error)
```

- `Schemas`, `ResourceKey` and the reusable structural comparison move out of the importer without a
  dependency cycle. Importer-specific classes and policies remain in the importer. Preserve its
  existing `DiffFields` ignore behavior through an adapter; schema diff must explicitly retain index
  IDs and reject unknown schema information before invoking shared mechanics.
- Tags, fields, families and stages are compared by name, and their order separately. `DiffFields`
  compares lists by position, so it would show a moved tag as one removed and one added.
- `Options` requires mode, target version and evaluation time. The package validates both schema sets,
  builds the effective post-installation state, resolves dependencies and evaluates timelines before
  aggregating rule results. It never performs I/O, reads the clock or mutates caller-owned schemas.
- Per-kind field rules handle local changes; cross-resource rules handle bindings, shared rules and
  TopN dependencies. Every rule returns result, certainty, effects, evidence and reason. A local
  compatible result cannot override an induced breaking result.
- The tested target-to-ruleset mapping is versioned with the package. User documentation is generated
  or checked against the same stable rule IDs. Unknown-safety rules remain explicit until evidence
  supports changing them.
- Normalize once per input, index resource references, and group transition boundaries by affected
  subject. Bound file/response sizes and resource counts in the loader; limit breaches are errors,
  never truncation. The implementation documents and tests those limits.

## 7. Pull requests

1. Extract shared structures/comparison mechanics with importer regression tests and no behavior change.
2. Implement the pure comparison package for all eight kinds, effective states, dependency resolution,
   target rulesets and scheduled transitions. Partial kind support is an internal milestone only;
   incomplete analysis never produces a deployment-safe CLI result.
3. Expose `schema diff --from --to` with complete-snapshot semantics, strict loading, deterministic
   reports, exit codes and documented assumptions. Ship only with all dependency kinds supported.
4. Add `schema diff -f`, complete scoped collection, stability checks, provenance and read-only HTTP
   tests. Publish the tested target versions and runtime regression evidence with the user rules.

## 8. Test plan

- **Rules.** One case per row of [§3](#3-rules), plus combinations: a new tag with its new rule and
  binding, a tag appended and another removed.
- **No silent gaps.** A test walks the protobuf descriptors of every kind and fails if a field has
  neither a rule nor a place in the ignore list. A field added to the schema later cannot be missed.
- **The rules match the server.** For each **R** and **C** rule, an integration test next to
  `test/cases/schema/tag_family_move.go` writes rows, applies the change, writes again with the old
  layout, then queries both. A rule the test contradicts is corrected.
- **Observed cases become regression tests.** Every compatibility case observed while preparing this
  design ships as a committed test, so the behaviour it rests on cannot change unnoticed.
- **Agreement with validation.** Whatever the update validators refuse is reported as `rejected`.
- **Importer.** Its existing tests pass unchanged after the move.
- **Effective state.** A supplied rule with omitted live bindings/subjects; new bindings on old tags;
  shared-rule changes affecting retained subjects; full resource replacement versus field merging;
  offline hypothetical removals; dangling TopN/tag/binding references. Check cause attribution and counts.
- **Time.** Inject a clock. Test future activation, expiry, overlapping bindings, simultaneous boundaries
  and exact inclusivity. Adding a tag with an initially active binding and future expiry must account
  for values written before expiry. Adding a delayed binding must account for intervening unindexed
  writes. Changed intermediate timelines with identical eventual rules must not be treated as equal.
  Unchanged baseline schedules produce no new breaking difference. Future unsafe findings exit 10.
- **Historical and distributed behavior.** Query old and new cohorts with predicates, projections and
  ordering, including flush/reopen. Exercise lagging schema views, client reload/retry and actual
  binding reload timing. Do not promote a rule from unknown on standalone evidence alone.
- **Strict input and collection.** Unknown fields and numeric enum values, unsupported target versions,
  failed/denied paginated lists, duplicate resources, limits and two differing collections all fail.
  Test scope additions/removals between collections and distinguish API from implementation versions.
- **Determinism and provenance.** File traversal/map order does not change findings or fingerprints;
  positional list changes do. Test report/ruleset versions, assumptions, injected time and fingerprints.
- **Command.** All exit codes, text/JSON/YAML, and no request other than `GET`. Assert that incomplete
  work produces `result: error`, never a compatibility result. Validate examples against the report schema.

## 9. Evidence required before release

1. **Distributed placement.** Raising shard count, changing sharding keys, replicas or stages needs
   distributed write/read/reopen evidence. These remain breaking with unknown certainty where safety
   is not established; maintainer approval alone does not replace a reproducible test.
2. **Binding timing.** Confirm resolver boundary precision and data-node reload/cache behavior on every
   supported target. Until proven, schedule-sensitive cases remain conservatively blocking.
3. **Approximate results.** Define and test which TopN accuracy changes preserve the supported result
   contract before classifying them as compatible.
4. **Supported versions and collection.** Publish the tested implementation-version/ruleset mapping and
   the exact list API collection behavior. Do not label a double-read snapshot atomic or claim to
   discover every node's version from the public API version.
