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
import functools
import json
from pathlib import Path, PurePosixPath
import re
import subprocess


ROOT = Path(__file__).resolve().parents[2]
MODULE = "github.com/apache/skywalking-banyandb/"
FLAGS = ("backend", "build_system", "fodc_e2e", "trace_e2e", "integration_transfer")
# Test selections are "all", "none" or the list of what to run.
SELECTIONS = ("test_banyand", "test_pkg", "test_bydbctl", "test_fodc", "standalone", "distributed", "e2e")
CHECKS = FLAGS + SELECTIONS
RUNTIME_DIRS = ("api/", "banyand/", "bydbctl/", "fodc/", "mcp/", "pkg/", "test/")
# Go files here are selected by who imports them.
GO_DIRS = RUNTIME_DIRS + ("plugins/",)
# Other files here only reach the Go packages under the same prefix.
COMPONENTS = ("bydbctl/", "fodc/", "test/cases/tracepipeline/", "test/e2e/tracepipeline/")
# The query engine is not used by the backup and data transfer suites.
QUERY_ONLY = ("banyand/dquery/", "banyand/query/", "pkg/bydbql/", "pkg/query/")
# A change that reaches this binary reaches nearly every suite, so everything runs.
SERVER = "banyand/cmd/server"
TRANSFER_CASES = ("Transfer CSV", "Transfer Native", "Transfer Resume CSV", "Transfer Resume Native")
# The e2e.yml cases that run a binary other than the server.
E2E_BINARIES = {
    "banyand/cmd/backup": ("Native Logs Producers",),
    "banyand/cmd/lifecycle": (
        "Native Logs Producers", "Lifecycle File Discovery", "Lifecycle DNS Discovery", *TRANSFER_CASES),
    "bydbctl/cmd/cli": ("RBAC", "RBAC Cluster", *TRANSFER_CASES),
    "test/e2e-v2/cases/transfer/common/checker": TRANSFER_CASES,
}
# The cases that e2e.yml runs. The Transfer cases build bydbctl and the export checker on the host,
# which needs the generated code of the build artifacts.
E2E_CASES = (
    {"name": "Storage", "config": "test/e2e-v2/cases/storage/banyandb/e2e.yaml"},
    {"name": "Trace Profiling", "config": "test/e2e-v2/cases/profiling/trace/banyandb/e2e.yaml"},
    {"name": "Event", "config": "test/e2e-v2/cases/event/banyandb/e2e.yaml"},
    {"name": "Log", "config": "test/e2e-v2/cases/log/banyandb/e2e.yaml"},
    {"name": "Zipkin", "config": "test/e2e-v2/cases/zipkin/banyandb/e2e.yaml"},
    {"name": "AI Agent", "config": "test/e2e-v2/cases/ai-agent/banyandb/e2e.yaml"},
    {"name": "Cluster", "config": "test/e2e-v2/cases/cluster/e2e.yaml"},
    {"name": "RBAC", "config": "test/e2e-v2/cases/rbac/e2e.yaml"},
    {"name": "RBAC Cluster", "config": "test/e2e-v2/cases/rbac-cluster/e2e.yaml"},
    {"name": "Rover eBPF - Istio mesh, Kind", "config": "test/e2e-v2/cases/rover/process/istio/banyandb/e2e-banyandb.yaml"},
    {"name": "Native Logs", "config": "test/e2e-v2/cases/nativelog/e2e.yaml"},
    {"name": "Native Logs Producers", "config": "test/e2e-v2/cases/nativelog-producers/e2e.yaml"},
    {"name": "Lifecycle File Discovery", "config": "test/e2e-v2/cases/lifecycle/file-discovery/e2e.yaml"},
    {"name": "Lifecycle DNS Discovery", "config": "test/e2e-v2/cases/lifecycle/dns-discovery/e2e.yaml"},
    {"name": "Transfer CSV", "config": "test/e2e-v2/cases/transfer/csv/e2e.yaml", "download-artifacts": "true"},
    {"name": "Transfer Native", "config": "test/e2e-v2/cases/transfer/native/e2e.yaml", "download-artifacts": "true"},
    {"name": "Transfer Resume CSV", "config": "test/e2e-v2/cases/transfer/resume-csv/e2e.yaml", "download-artifacts": "true"},
    {"name": "Transfer Resume Native", "config": "test/e2e-v2/cases/transfer/resume-native/e2e.yaml",
     "download-artifacts": "true"},
)
FODC_BINARIES = ("fodc/agent/cmd/agent", "fodc/proxy/cmd/proxy")
# The images that test-images.yml builds, and the binaries that they hold.
IMAGES = {
    "banyand": ("banyand/cmd/",),
    "bydbctl": ("bydbctl/cmd/",),
    "fodc/agent": ("fodc/agent/cmd/",),
    "fodc/proxy": ("fodc/proxy/cmd/",),
    "plugins": ("banyand/cmd/server", "banyand/cmd/lifecycle", "plugins/"),
    "mcp": (),
    "canopy": (),
}
# The workflows that build everything they test, and the paths that they test. A
# shared input does not select them.
PATH_CHECKS = {
    "fodc_dashboard": (
        "fodc/", "banyand/observability/", "banyand/queue/", "test/e2e-v2/cases/fodc/", "docs/operation/grafana-fodc-",
        ".github/workflows/test-fodc-dashboard-e2e.yml"),
    "plugin_sidecar": (
        "plugins/", "pkg/pipeline/sdk/", "banyand/trace/", "banyand/Dockerfile", "scripts/build/docker.mk",
        "test/plugin-sidecar/", ".github/workflows/test-plugin-sidecar-e2e.yml"),
}
# No other check reads these, so a push to a pull request builds the images for them.
IMAGE_BUILD_FILES = ("scripts/build/docker.mk", "scripts/build/dockerfiles/", ".github/workflows/test-images.yml")
# The suites that each integration workflow runs.
INTEGRATION_SUITES = {
    "standalone": ("test/integration/standalone/",),
    "distributed": ("test/integration/distributed/", "test/integration/handoff"),
}
# A longer package list would not fit the timeout of the single job that runs it.
MAX_PACKAGES = 8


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


@functools.lru_cache
def import_graph(root):
    """Map each package to the packages that its code and its tests import.

    The imports are read from the sources, ignoring build tags, so that the graph
    needs no Go toolchain or generated code and can only be too large.
    """
    code, tests = {}, {}
    files = subprocess.check_output(["git", "ls-files", "-z", "--", "*.go"], cwd=root, text=True)
    for name in filter(None, files.split("\0")):
        source = Path(root, name)
        if not source.is_file():
            continue
        package = str(PurePosixPath(name).parent)
        graph = tests if name.endswith("_test.go") else code
        code.setdefault(package, set())
        graph.setdefault(package, set()).update(
            re.findall(f'"{re.escape(MODULE)}([^"\\s]+)"', source.read_text(errors="replace")))
    return code, tests


def affected(root, changed_code, changed_tests):
    """Return the packages whose build and whose tests the changed packages reach."""
    code, tests = import_graph(root)
    built = set(changed_code)
    while True:
        importers = {package for package, imports in code.items() if imports & built} - built
        if not importers:
            break
        built |= importers
    tested = {package for package, imports in tests.items() if package in built or imports & built}
    return built, tested | (set(changed_tests) & set(tests))


def everything():
    return {**dict.fromkeys(FLAGS, True), **dict.fromkeys(SELECTIONS, "all")}


def packages(tested, *prefixes):
    found = sorted(package for package in tested if package.startswith(prefixes))
    if len(found) > MAX_PACKAGES:
        return "all"
    return " ".join("./" + package for package in found) or "none"


def classify(paths, root=ROOT):
    """Return job selections; unknown paths run every check rather than skip it."""
    selected = {**dict.fromkeys(FLAGS, False), **dict.fromkeys(SELECTIONS, "none")}
    changed_code, changed_tests, cases = set(), set(), set()
    for path in paths:
        # Keep the dedicated Canopy workflow out of backend CI. Other workflow
        # changes exercise the entire graph, including this classifier's tests.
        if path == ".github/workflows/canopy.yml":
            continue
        if shared_input(path):
            if not path.startswith(("canopy/", "mcp/")):
                return everything()
            # Only the version, license and build checks read these.
            selected.update(backend=True, build_system=True)
            continue
        if path.startswith(("docs/", "canopy/")) or path.endswith(".md"):
            continue
        selected["backend"] = True
        if not path.startswith(RUNTIME_DIRS):
            selected["build_system"] = True
        if not path.startswith(QUERY_ONLY):
            selected["integration_transfer"] = True
        directory = PurePosixPath(path).parent
        # Go ignores "_" directories: tests and scripts build them by path.
        if path.endswith(".go") and path.startswith(GO_DIRS) and not any(p.startswith("_") for p in directory.parts):
            if str(directory) not in import_graph(root)[0]:
                return everything()
            (changed_tests if path.endswith("_test.go") else changed_code).add(str(directory))
        elif path.startswith("mcp/"):
            continue  # The build job always runs the MCP tests.
        elif path.startswith("test/e2e-v2/cases/transfer/"):
            cases.update(TRANSFER_CASES)
        elif path.startswith(("test/fodc/", "test/e2e-v2/cases/fodc")):
            selected["fodc_e2e"] = True
        elif path.startswith(COMPONENTS):
            prefix = next(c for c in COMPONENTS if path.startswith(c))
            found = {package for package in import_graph(root)[0] if (package + "/").startswith(prefix)}
            if not found:
                return everything()
            changed_code |= found
        else:
            return everything()

    built, tested = affected(root, changed_code, changed_tests) if changed_code or changed_tests else (set(), set())
    if SERVER in built:
        return {**everything(), **{f: selected[f] for f in ("build_system", "integration_transfer")}}
    for binary, names in E2E_BINARIES.items():
        if binary in built:
            cases.update(names)
    selected["e2e"] = json.dumps(sorted(cases)) if cases else "none"
    selected["fodc_e2e"] |= any(binary in built for binary in FODC_BINARIES)
    selected["trace_e2e"] = any(package.startswith("test/e2e/tracepipeline") for package in tested)
    selected["test_banyand"] = packages(tested, "banyand/")
    selected["test_pkg"] = packages(tested, "pkg/", "plugins/")
    for component in ("bydbctl", "fodc"):
        if any(package.startswith(component + "/") for package in tested):
            selected[f"test_{component}"] = "all"
    for mode, suites in INTEGRATION_SUITES.items():
        selected[mode] = packages(tested, *suites)
    return selected


def images(paths, root=ROOT):
    """Return the images that a pull request can break; unknown paths select every image."""
    selected, changed_code = set(), set()
    for path in paths:
        if path.startswith(".github/"):
            if path.startswith(".github/actions/") or path == ".github/workflows/test-images.yml":
                return list(IMAGES)
            continue
        # canopy.yml builds the Canopy image for a change under canopy/.
        if path.startswith(("docs/", "canopy/", "scripts/ci/")) or path.endswith((".md", "_test.go")):
            continue
        component = next((name for name in ("bydbctl", "fodc/agent", "fodc/proxy", "mcp") if path.startswith(name + "/")), None)
        directory = PurePosixPath(path).parent
        if path.endswith(".go") and path.startswith(GO_DIRS):
            if str(directory) in import_graph(root)[0]:
                changed_code.add(str(directory))
            elif not path.startswith("test/"):
                return list(IMAGES)
        elif component:
            selected.add(component)
        elif path.startswith("test/docker/"):
            selected.add("banyand")
        elif path == "banyand/Dockerfile":
            selected |= {"banyand", "plugins"}
        elif not path.startswith("test/") or shared_input(path):
            return list(IMAGES)
    built = affected(root, changed_code, set())[0] if changed_code else set()
    for image, binaries in IMAGES.items():
        if any((package + "/").startswith(binary.rstrip("/") + "/") for package in built for binary in binaries):
            selected.add(image)
    return [image for image in IMAGES if image in selected]


def image_build_files(paths):
    """Return the changed files that say how to build an image."""
    return [path for path in paths if path.startswith(IMAGE_BUILD_FILES)
            or PurePosixPath(path).name in ("Dockerfile", ".dockerignore")]


def e2e_matrix(selection):
    """Return the job matrix of e2e.yml for an "e2e" selection."""
    names = [case["name"] for case in E2E_CASES] if selection == "all" else [] if selection == "none" else json.loads(selection)
    return json.dumps([case for case in E2E_CASES if case["name"] in names])


def outputs(paths):
    """Return what ci.yml reads; paths is None to select everything."""
    if paths is None:
        # publish-docker.yml builds the images on main.
        selected = {**everything(), **dict.fromkeys(PATH_CHECKS, True), "images": " ".join(IMAGES), "images_on_push": "none"}
    else:
        selected = {
            **classify(paths),
            **{check: any(path.startswith(prefixes) for path in paths) for check, prefixes in PATH_CHECKS.items()},
            "images": " ".join(images(paths)) or "none",
            "images_on_push": " ".join(images(image_build_files(paths))) or "none",
        }
    return {**selected, "e2e_matrix": e2e_matrix(selected["e2e"])}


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
        selected = outputs(None)
    else:
        if not args.base or not args.head:
            parser.error("provide base and head, or --all")
        # Git failures deliberately fail the detector job instead of silently
        # reporting an empty diff and allowing an untested PR to merge.
        selected = outputs(changed_paths(args.base, args.head))
    for check, enabled in selected.items():
        print(f"{check}={str(enabled).lower() if isinstance(enabled, bool) else enabled}")


if __name__ == "__main__":
    main()
