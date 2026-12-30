#!/usr/bin/env python3
# Licensed to Apache Software Foundation (ASF) under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Apache Software Foundation (ASF) licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

"""Select CI jobs conservatively from a PR's merge-base diff."""

import argparse
from pathlib import PurePosixPath
import subprocess


CHECKS = (
    "backend",
    "build_system",
    "fodc_e2e",
    "trace_e2e",
    "integration",
    "integration_query",
    "integration_transfer",
)
RUNTIME_DIRS = ("api/", "banyand/", "bydbctl/", "fodc/", "mcp/", "pkg/", "test/")
# The server integration suites do not import these components.
NO_INTEGRATION = ("bydbctl/", "mcp/", "fodc/", "test/fodc/")
# Backup and data transfer are not used by the query engine.
TRANSFER_ONLY = ("banyand/backup/", "banyand/transfer/", "pkg/transfer/")
# The query engine is not used by the backup and data transfer suites.
QUERY_ONLY = ("banyand/dquery/", "banyand/query/", "pkg/bydbql/", "pkg/query/")


def shared_input(path):
    """Identify build and dependency inputs even inside otherwise skipped trees."""
    name = PurePosixPath(path).name
    return (
        path.startswith(("scripts/", ".github/", "dist/"))
        or name in ("Makefile", "go.mod", "go.sum", ".gitattributes")
        or (name.startswith("package") and name.endswith(".json"))
        or name.startswith((".licenserc", "LICENSE", "NOTICE"))
        or "licenses" in PurePosixPath(path).parts
    )


def classify(paths):
    """Return job selections; unknown paths run every check rather than skip it."""
    selected = dict.fromkeys(CHECKS, False)
    for path in paths:
        # Keep the dedicated Canopy workflow out of backend CI. Other workflow
        # changes exercise the entire graph, including this classifier's tests.
        if path == ".github/workflows/canopy.yml":
            continue
        if shared_input(path):
            selected.update(dict.fromkeys(CHECKS, True))
            continue
        if path.startswith(("docs/", "canopy/")) or path.endswith(".md"):
            continue
        selected["backend"] = True
        if not path.startswith(RUNTIME_DIRS):
            selected["build_system"] = True
        # Shared Go code and test infrastructure can affect both end-to-end
        # suites. Only omit directories belonging to unrelated components.
        if not path.startswith(("bydbctl/", "mcp/", "test/cases/tracepipeline/", "test/e2e/tracepipeline/")):
            selected["fodc_e2e"] = True
        if not path.startswith(("bydbctl/", "mcp/", "fodc/", "test/fodc/")):
            selected["trace_e2e"] = True
        if not path.startswith(NO_INTEGRATION):
            selected["integration"] = True
            if not path.startswith(TRANSFER_ONLY):
                selected["integration_query"] = True
            if not path.startswith(QUERY_ONLY):
                selected["integration_transfer"] = True
    return selected


def changed_paths(base, head, cwd=None):
    """Include deletions and both sides of renames, with no filename quoting."""
    merge_base = subprocess.check_output(
        ["git", "merge-base", base, head], cwd=cwd, text=True
    ).strip()
    # Disabling rename detection exposes a rename as delete + add. This matters
    # when a file moves from a backend path into a documentation-only path.
    output = subprocess.check_output(
        ["git", "diff", "--name-only", "--no-renames", "-z", merge_base, head, "--"],
        cwd=cwd,
    )
    return [path.decode("utf-8", errors="surrogateescape") for path in output.split(b"\0") if path]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", nargs="?")
    parser.add_argument("head", nargs="?")
    parser.add_argument("--all", action="store_true", help="Run every check for non-PR events")
    args = parser.parse_args()
    if args.all:
        if args.base or args.head:
            parser.error("--all cannot be combined with base/head")
        selected = dict.fromkeys(CHECKS, True)
    else:
        if not args.base or not args.head:
            parser.error("provide base and head, or --all")
        # Git failures deliberately fail the detector job instead of silently
        # reporting an empty diff and allowing an untested PR to merge.
        selected = classify(changed_paths(args.base, args.head))
    for check, enabled in selected.items():
        print(f"{check}={str(enabled).lower()}")


if __name__ == "__main__":
    main()
