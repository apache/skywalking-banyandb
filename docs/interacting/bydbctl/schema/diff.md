# Compare schema compatibility

`bydbctl schema diff` compares schema files with a running server or another set of
files. It reports changes and compatibility without applying anything.

The initial ruleset supports the implementation at **commit `07dc3507` only**.
`--target-version` is a caller assertion that every target node matches that
implementation; it does not discover server versions. Other versions, including
unverified release numbers, fail comparison. Extend the tested ruleset before
using this command to gate another implementation version.

## Inputs

Use one directory per resource kind, with one resource per YAML or JSON file:

```text
schema/
  group/sw.yaml
  stream/requests.yaml
  indexRule/host.yaml
  indexRuleBinding/requests_host.yaml
```

Supported directory names are `group`, `stream`, `measure`, `trace`, `property`,
`indexRule`, `indexRuleBinding` and `topn`. Resource files retain their existing
bydbctl schema format. Unknown fields, unknown enum values, duplicate resources,
duplicate YAML keys, multiple documents, symlinks and files outside kind
directories are rejected. Exported schema JSONL files are not this input format.

Each input directory is limited to 10,000 resources and 64 MiB of file content;
each file is limited to 4 MiB. Live collection is limited to 10,000 resources and
64 MiB per pass. Limit violations fail rather than truncate the comparison.

## Compare with a server

```shell
bydbctl schema diff -f ./schema --target-version 07dc3507 \
  --addr http://localhost:17913 -o json
```

Scope comes from groups mentioned by the files, not `--group`. The command reads
all applicable schema kinds within that scope using HTTP GET. It performs two
collections and fails if their content or revisions differ. Matching collections
are a stability check, not an atomic snapshot or proof that replicas agree.
Serialize schema installers during collection and recheck immediately before
applying a deployment.

Desired resources replace their live counterparts in full. Omitted live resources
remain present and are reported as `only-in-server`; omission never implies
deletion. Retained subjects can still receive a breaking finding caused by a
changed shared rule. The report identifies the cause and affected resource.

The normal address, credentials and TLS settings apply. Live mode reads an
existing config file if available but never creates one. The command sends no
schema updates and follows no HTTP redirects.

## Compare complete snapshots offline

```shell
bydbctl schema diff --from ./old-schema --to ./new-schema \
  --target-version 07dc3507 --at 2026-12-31T00:00:00Z -o yaml
```

Both directories must describe complete snapshots for the union of their groups,
including required dependencies. A resource present only in `--from` represents a
hypothetical removal. Offline mode makes no network requests and does not read or
create the config file. `--at` is offline-only; without it evaluation uses now.

## Compatibility rules and evidence

The comparison separates registry acceptance, historical-data meaning, and
supported old-client behavior. Clients must handle schema refresh/retry responses
and use named projections; fixed-width wildcard consumers require application
tests. It does not verify the intermediate steps of a schema installation.

| Finding | Initial classification |
|---|---|
| Independent valid resource creation | Compatible after dependency and schedule checks |
| Append a stream tag within an existing family | Compatible; verified with old writes on standalone and distributed servers |
| Insert/reorder positional tags or fields | Breaking: changes the documented positional contract |
| Remove/retype existing columns | Breaking |
| Update refused by registry validation | Breaking, with `rejected` effect |
| Add inverted index to an existing stream tag | Breaking: runtime tests demonstrate missing historical filter matches |
| Changed index schedules or other unproven index behavior | Breaking with `certainty: unknown` |
| Measure/trace additions, new families, topology, retention and TopN changes without sufficient regression evidence | Breaking with `certainty: unknown` |
| Rule/binding change with identical effective behavior throughout the timeline | Compatible |
| Server-only resource with no induced effect | Does not affect the verdict |
| Incomplete inputs, collection failure or unsupported target | Error; no usable compatibility verdict |

An append combined with another unsafe change is still breaking. Unknown safety
is distinguished from a demonstrated break but blocks automation in both cases.
The broader candidate rules and evidence requirements are in the
[design](../../../design/0.13.0/schema-diff/README.md).

Future binding activation and expiry are checked without a look-ahead horizon.
A newly introduced unsafe transition blocks deployment now, even if it takes
effect later. The analysis includes writes between transitions and reports the
boundary and whether the effect occurs at or immediately after it. An unchanged
baseline schedule is not a new schema difference.

The tool cannot establish physical index coverage, infer that retention has
eliminated affected rows, or reconstruct earlier schema versions. Do not reuse a
historical column name with an incompatible type based on a snapshot-only result.

## Output and CI

`-o text`, `-o json` and `-o yaml` include statuses, findings, stable rule IDs,
certainty, effects, evidence and causes. Reports also include evaluation time,
ruleset version, declared target, scope, assumptions and input fingerprints.
Fingerprints identify inputs; they do not certify coverage or authorize deployment.

| Exit code | Meaning |
|---|---|
| 0 | No semantic difference or introduced effect |
| 1 | Invalid arguments or schema files |
| 2 | Server unreachable or credentials refused |
| 3 | Incomplete comparison, unsupported target or other runtime failure |
| 9 | Differences, all compatible under the stated assumptions |
| 10 | Known or unproven breaking change, current or scheduled |

CI must explicitly accept both 0 and 9. JSON/YAML output remains on stdout;
the exit summary is on stderr. A report with `result: error` is not a compatibility
decision, even if some earlier work succeeded.
