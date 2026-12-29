# CI scheduling

`ci.yml` always reports the required `Continuous Integration` check, including
for documentation and Canopy-only PRs. `ci_changes.py` compares the PR head with
its merge base, then selects checks conservatively. Unknown paths and shared
build/dependency inputs enable all checks; deletions and both sides of renames
are included. Ordinary documentation/UI edits skip backend jobs. Runtime-only
changes skip the cross-platform build-system matrix. Shared backend changes
still exercise the specialized FODC and trace E2E suites.

Generation runs once and supplies artifacts to the source checks, build/MCP
tests, lint, dependency-license verification, vulnerability scan, and tests.
Those jobs run independently. The build-system matrix needs no generated files
and starts as soon as change selection finishes. Native and canonical dependency
license generation still run on every backend change and must agree with each
other and with committed license outputs.

All existing integration suites run on PRs in UTC (six jobs instead of twelve).
`nightly-integration.yml` runs the same suites in `America/Los_Angeles` at 21:30
UTC and supports manual dispatch. Timezone-specific regressions may therefore be
found after merge. The repeated flake sweep runs at 01:50 UTC daily instead of
every four hours, reducing background runner demand; manual dispatch remains available.
Existing slow/stress coverage is unchanged. Pushes to main run source/build
checks, including the build-system matrix, without duplicating the PR test
suites. Previously the PR-only gate also skipped that matrix on main.

The final required check runs even when dependencies fail or are skipped. It
rejects failed/cancelled jobs and unexpectedly skipped selected jobs, while
allowing intentional skips. Keep its dependency list and required-job selection
in sync when adding jobs.
No other workflow may report a check named `Continuous Integration`: GitHub would
accept it as the required one, and a PR could merge while its tests still run.

`.asf.yaml` retains required CI and one approving review, but sets
`required_status_checks.strict: false`. This avoids an update-and-retest cycle
solely because main advanced. It also means intervening main changes need not
have been tested together with the PR before merging. Apache exposes this as a
[project-controlled setting](https://github.com/apache/infrastructure-asfyaml#branch-protection).

Validate workflow syntax with `actionlint`. Validate change selection with:

```sh
python3 -B -m unittest discover -s scripts/ci -p 'test_ci_changes.py' -v
```
