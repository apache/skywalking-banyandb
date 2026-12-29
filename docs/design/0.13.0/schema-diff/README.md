# Schema diff: compare a schema with a running server

Status: **design** — not implemented. Targets 0.13.0.
Tracking issue: [apache/skywalking#14496](https://github.com/apache/skywalking/issues/14496).
Code references are to `main` at `07dc3507`.

## 1. Summary

`bydbctl schema diff` reports what would change if a set of schema files were applied, and whether
each change is compatible or breaking. It changes nothing.

```shell
bydbctl schema diff -f ./schema/              # files against the server
bydbctl schema diff --from ./old --to ./new   # files against files, no server needed
```

A change is **compatible** only if all of these hold:

1. The registry accepts it.
2. Data that is already stored stays readable and keeps its meaning.
3. The previous version of the application, still running, can go on writing and querying.

Anything else is **breaking**, and so is a change no rule covers. A pipeline that deploys on
"compatible" must never do so because the tool did not know better.

Out of scope: applying the changes, generating a migration, comparing two live servers.

## 2. What exists today

| Piece | Where | Use here |
|---|---|---|
| Update validation | `StreamUpdate`, `MeasureUpdate`, `TraceUpdate`, `GroupUpdate` in `api/validate/validate.go` | Called as is; a refusal is a breaking change |
| Documented update rules | `docs/interacting/bydbctl/schema/*.md` | The contract for tags and fields: append only, fixed order, no change to existing ones |
| Field-level diff | `DiffFields` in `pkg/transfer/importer/schemadiff.go` | Moved to the new package and shared ([§6](#6-code-layout)) |
| Ignored server fields | `DiffFields`; `CheckerMap` in `banyand/metadata/schema/checker.go` | Same list as `DiffFields` |

The documented contract for tags and fields — append only, fixed order, no change to existing ones —
is stricter than what the registry mechanically enforces on an update. This command checks the full
contract for callers, without changing what the registry itself accepts.

The importer's `DiffSchemas` answers another question: may these rows be written to that target? Its
classes (`identity`, `topology`, `shape`, `behavior`) select an import policy. They do not say
whether a change is safe: adding and removing a tag are both `shape`. So the importer keeps its
classes, and only the comparison below them is shared.

## 3. Rules

Each breaking change carries one or more effects:

| Effect | Meaning |
|---|---|
| `rejected` | The registry refuses the update |
| `stored-data` | Stored values become unreadable, are deleted earlier, or change meaning |
| `old-queries` | Queries of the previous application version fail or miss rows |
| `old-writes` | Writes of the previous application version are refused, or stored wrongly |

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
| `sharding_key` of a measure | breaking: new points of a series can go to another shard ([§9](#9-open-questions)) | `stored-data` | C |
| `trace_id_tag_name`, `span_id_tag_name` or `timestamp_tag_name` | breaking | `stored-data`, `old-writes` | C |

`interval` is compared as text by the validation, so `60s` and `1m` differ here too.

### 3.3 Index rules and bindings

Comparing rules and bindings one by one gives wrong answers: a new rule has no effect until a
binding names it, and removing a rule matters only if it was in use. The command therefore resolves,
on both sides, which rule covers each tag of each subject at the time of the run, including
`begin_at` and `expire_at`, and compares the result.

The run instant is the present by default. A binding whose `begin_at` is still in the future, or whose
`expire_at` has already passed, is treated as not in effect, so adding, changing or removing such a
binding is compatible until it would become active. A later `--at <time>` flag could compare at a
chosen instant; the first version compares at now.

When a change is compatible now only because a binding is not yet in effect (its `begin_at` is in the
future) or will leave effect later (its `expire_at` is in the future), the report keeps it compatible
but attaches a note giving the date of that transition and what the tag's effective rule becomes then,
so the user is warned before it rather than after. Every future transition is noted, however far off;
a later `--within <duration>` flag could limit how far ahead the report looks. The note does not change
the exit code.

| Change of a tag's effective rule | Result | Effects | Basis |
|---|---|---|---|
| Any, for a tag that is new in this change | compatible | | C |
| An existing stream tag gains a `TYPE_SKIPPING` rule | compatible: a block without the filter is scanned | | R |
| An existing tag gains another rule | breaking until older data expires | `stored-data`, `old-queries` | R |
| An existing tag loses its rule | breaking | `old-queries`, and for a measure `stored-data` | R |
| `type`, `analyzer`, `no_sort`, `tags` or the ID of a rule in use | breaking | `stored-data`, `old-queries` | C |
| A rule or binding changes, but no tag's effective rule does | compatible | | C |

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
| Raise `shard_num`; `replicas`; other changes to stages | breaking until decided ([§9](#9-open-questions)) | | |

The documentation already states that the unit of `segment_interval` cannot be changed; the tool
classifies such a change as breaking so a pipeline catches it before deploying.

### 3.5 TopN aggregations

| Change | Result | Effects | Basis |
|---|---|---|---|
| `counters_number`, `lru_size` | compatible: they only tune accuracy and memory | | C |
| Any other field | breaking: results stored before and after the change mean different things | `stored-data`, `old-queries` | C |

### 3.6 Whole resources

| Case | Status | Result |
|---|---|---|
| Only in the files | `created` | compatible. It is validated as the registry does on create; an invalid one is an error |
| Only in the server | `only-in-server` | Reported, no effect on the verdict, because applying files deletes nothing |
| `--from`/`--to`, only in `--from` | `removed` | breaking: `stored-data`, `old-queries`, `old-writes` |

A renamed resource is one `removed` or `only-in-server` and one `created`.

A server-only resource never counts as a difference for the verdict or the exit code, and in `-f`
mode it is never reported as `removed`, so the tool never implies the server would delete it. A
`removed` status is possible only in `--from`/`--to` mode, where both sides are files the caller
supplied.

## 4. Command

| Flag | Meaning |
|---|---|
| `-f, --file` | Desired schema, compared with the server at `-a, --addr` |
| `--from`, `--to` | Two sets of files; exclusive with `-f` |
| `-o, --output` | `text` (default), `json` or `yaml` |

The server is read through the same HTTP list endpoints, address, credentials and TLS flags as
`bydbctl stream list`. The command only sends `GET` requests.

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

Only groups the files mention, by a group file or by the `group` of another resource, are compared, since
a server can be shared by several applications. A resource whose group is in neither the files nor the
server is an error.

Left out on both sides: `updated_at`, `created_at`, `metadata.create_revision`,
`metadata.mod_revision`, `metadata.id` (except as in [§3.3](#33-index-rules-and-bindings)), the
groups of `common.IsInternalGroup`, and the `_top_n_result` measure the server adds to each measure group.

### 4.3 Output

```text
measure sw_metric/service_cpm: changed, BREAKING
  + tagFamilies[default].tags[region]  TAG_TYPE_STRING
      compatible: appended to the end of the family
  - tagFamilies[default].tags[host]  TAG_TYPE_STRING
      BREAKING (stored-data, old-queries, old-writes): stored values can no longer be read,
      and queries that name the tag fail
group sw_metric: only in server: measure old_metric

1 changed, 0 created, 1 only in server. Result: BREAKING
```

The JSON and YAML forms hold the same data. Rule names are stable, so a pipeline can match on them:

```json
{
  "result": "breaking",
  "summary": { "changed": 1, "created": 0, "only_in_server": 1 },
  "resources": [
    {
      "kind": "measure", "group": "sw_metric", "name": "service_cpm",
      "status": "changed", "result": "breaking",
      "changes": [
        {
          "path": "tagFamilies[default].tags[region]",
          "op": "add", "new": "TAG_TYPE_STRING",
          "result": "compatible", "rule": "tag-appended", "effects": [],
          "reason": "appended to the end of the family"
        },
        {
          "path": "tagFamilies[default].tags[host]",
          "op": "remove", "old": "TAG_TYPE_STRING",
          "result": "breaking", "rule": "tag-removed",
          "effects": ["stored-data", "old-queries", "old-writes"],
          "reason": "stored values can no longer be read, and queries that name the tag fail"
        }
      ]
    },
    {
      "kind": "measure", "group": "sw_metric", "name": "old_metric",
      "status": "only-in-server", "result": "compatible"
    }
  ]
}
```

### 4.4 Exit codes

`pkg/transfer/exitcode` already defines 1 to 8 for `bydbctl`. Two codes are added:

| Code | Meaning |
|---|---|
| `0` | No difference; a resource only in the server is not one |
| `1` | Usage error or invalid schema file |
| `2` | Server unreachable or credentials refused |
| `3` | Failure while running |
| `9` | Differences, all compatible |
| `10` | At least one breaking difference |

So a failed comparison can never be taken for a compatible one. A run whose only finding is a
server-only resource exits `0`.

## 5. Limits

- **Only the present schema is known.** The server does not keep earlier versions. If a field is
  removed in one deployment and added with another type in a later one, the second looks like a plain
  append, while older parts still hold the old type, so that data can no longer be read correctly. A
  snapshot cannot detect the two-step case, so the first step is reported as breaking and the
  documentation will say never to reuse a removed field name with a different type.
- **Any update can stop revision-gated writers.** A client that sends `metadata.mod_revision` gets
  `STATUS_EXPIRED_SCHEMA` after an update until it reloads the schema. That is the documented behavior
  of the gate, so it is noted in the documentation and not reported per change.
- **The result is a snapshot.** The schema can change between the comparison and the deployment.
- **It does not know what is stored.** A breaking change to an empty group is still breaking.

## 6. Code layout

```mermaid
flowchart LR
    F["Schema files"] --> L["Loader<br/>bydbctl"]
    S["Server<br/>HTTP list"] --> L
    L --> C["Compare<br/>pkg/schemadiff"]
    V["api/validate"] --> C
    C --> R["Report"]
    R --> O["text, JSON, YAML,<br/>exit code"]
    C -.->|"DiffFields"| I["pkg/transfer/importer"]
```

`pkg/schemadiff` has no I/O, so an application that installs its schema from code can use it:

```go
// Compare reports what changes from one schema set to another.
func Compare(from, to *Schemas, opts Options) (*Report, error)
```

- `Schemas`, `ResourceKey` and `DiffFields` move there from the importer, which then uses them from the
  new package. The importer's behavior does not change.
- Tags, fields, families and stages are compared by name, and their order separately. `DiffFields`
  compares lists by position, so it would show a moved tag as one removed and one added.
- The rules are one table per kind, from a field path to a function that returns the result, effects
  and reason. The table in the user documentation is written from the same rule names.

## 7. Pull requests

Each one is useful on its own:

1. Move the shared parts to `pkg/schemadiff`, without a behavior change.
2. `schema diff --from --to` for groups, streams and measures, with the output formats and exit codes.
3. Traces, properties, index rules, bindings and TopN aggregations. Until then, files of these kinds
   are an error, not skipped.
4. `schema diff -f` against a server, and the user documentation with the rules.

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
- **Command.** Exit codes, both output formats, input errors, and no request other than `GET`.

## 9. Open questions

1. **Where rows are stored in a cluster.** On a standalone server, raising `shard_num` or adding a
   `sharding_key` kept all older rows readable, and a point written again still replaced the older one.
   In a cluster the two copies can be on different data nodes, which was not tested. Are these changes
   safe there? The same question is open for `replicas` and for stages. All are breaking until a
   maintainer or a test says otherwise.
2. **Exit code of compatible changes.** `9` tells compatible-only differences apart from no
   difference, as the issue asks, but a CI step has to allow it. Is an option to collapse it to `0`
   wanted?
