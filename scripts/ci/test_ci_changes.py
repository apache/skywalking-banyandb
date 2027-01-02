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

"""Regression tests for CI selection and Git diff handling."""

import json
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import subprocess
import sys
import tempfile
import textwrap
import unittest

from ci_changes import (
    CHECKS, E2E_BINARIES, E2E_CASES, FLAGS, IMAGES, PATH_CHECKS, SELECTIONS, SERVER, TRANSFER_CASES, changed_paths, classify, everything, images,
    import_graph, outputs)


ROOT = Path(__file__).resolve().parents[2]
NOTHING = {**dict.fromkeys(FLAGS, False), **dict.fromkeys(SELECTIONS, "none")}


def suites(mode, *names):
    return " ".join(f"./test/integration/{mode}/{name}" for name in names)


def e2e(*names):
    return json.dumps(sorted(names))


def go_file(directory):
    """Return a real source file of the package, as a changed path."""
    return next(
        f"{directory}/{f.name}" for f in sorted((ROOT / directory).glob("*.go")) if not f.name.endswith("_test.go"))


class ClassifyTests(unittest.TestCase):
    def assert_selects(self, paths, **expected):
        self.assertEqual(classify(paths), {**NOTHING, "backend": True, "integration_transfer": True, **expected})

    def test_documentation_and_ui_only(self):
        self.assertEqual(classify([
            "README.md", "docs/guide/config.yaml", "canopy/web/src/main.ts",
            ".github/workflows/canopy.yml",
        ]), NOTHING)

    def test_empty_diff(self):
        self.assertEqual(classify([]), NOTHING)

    def test_shared_inputs_run_everything(self):
        for path in (
            "go.mod", "go.sum", "scripts/build/version.mk", "Makefile",
            ".github/workflows/ci.yml", ".github/actions/setup-build-env/action.yml",
            "dist/LICENSE", ".gitattributes",
        ):
            with self.subTest(path=path):
                self.assertEqual(classify([path]), everything())

    def test_unknown_paths_run_everything(self):
        for path in (
            "new-subsystem/source.rs", "new-config.toml", "build.sh", "banyand/Dockerfile",
            "api/proto/banyandb/common/v1/common.proto", "test/cases/measure/data/want/all.yaml",
            "banyand/no-such-package/a.go", "test/plugins/_latencystatussampler/main.go",
        ):
            with self.subTest(path=path):
                self.assertEqual(classify([path]), everything())

    def test_server_code_runs_everything(self):
        for directory in (
            "banyand/measure", "pkg/pipeline/sdk", "banyand/backup/snapshot", "banyand/transfer/export", "pkg/transfer",
        ):
            with self.subTest(directory=directory):
                self.assertEqual(classify([go_file(directory)]), {**everything(), "build_system": False})

    def test_query_engine_skips_transfer_suites(self):
        self.assertEqual(classify([go_file("pkg/query")]),
                         {**everything(), "build_system": False, "integration_transfer": False})

    def test_canopy_and_mcp_run_no_tests(self):
        for path in (
            "canopy/package.json", "canopy/package-lock.json", "canopy/Makefile", "canopy/licenses/dependency.txt",
            "canopy/LICENSE", "canopy/.licenserc.yaml", "mcp/package.json", "mcp/.licenserc.yaml",
        ):
            with self.subTest(path=path):
                self.assertEqual(classify([path]), {**NOTHING, "backend": True, "build_system": True})
        for path in ("mcp/src/server.ts", go_file("mcp/tools/bydbql-parse")):
            with self.subTest(path=path):
                self.assert_selects([path])

    def test_bydbctl(self):
        self.assert_selects([go_file("bydbctl/internal/cmd")], test_bydbctl="all",
                            distributed=suites("distributed", "data_collect"),
                            e2e=e2e("RBAC", "RBAC Cluster", *TRANSFER_CASES))

    def test_fodc(self):
        for path in (go_file("fodc/proxy/internal/api"), go_file("fodc/agent/internal/cmd")):
            with self.subTest(path=path):
                self.assert_selects([path], test_fodc="all", fodc_e2e=True)
        self.assert_selects(["test/fodc/check.sh"], fodc_e2e=True)

    def test_backup(self):
        names = ("backup/azure", "backup/local", "backup/s3")
        self.assert_selects(
            [go_file("banyand/backup")], test_banyand="./banyand/backup", e2e=e2e("Native Logs Producers"),
            standalone=suites("standalone", *names), distributed=suites("distributed", *names))

    def test_lifecycle(self):
        self.assert_selects(
            [go_file("banyand/backup/lifecycle")], test_banyand="./banyand/backup/lifecycle",
            distributed=suites("distributed", "data_import", "lifecycle", "stage_aggregation"),
            e2e=e2e("Lifecycle DNS Discovery", "Lifecycle File Discovery", "Native Logs Producers", *TRANSFER_CASES))

    def test_data_transfer(self):
        selected = classify([go_file("pkg/transfer/importer")])
        self.assertEqual(selected["distributed"],
                         suites("distributed", "active_series", "data_collect", "data_export", "data_import"))
        self.assertEqual(selected["standalone"],
                         suites("standalone", "active_series", "bnc_container", "data_export", "data_import"))
        self.assertEqual(selected["e2e"], e2e("RBAC", "RBAC Cluster", *TRANSFER_CASES))
        self.assert_selects(["test/e2e-v2/cases/transfer/common/scripts/export.sh"], e2e=e2e(*TRANSFER_CASES))

    def test_plugins_and_trace_pipeline(self):
        selected = classify([go_file("plugins/skywalking/internal/tracesampler")])
        self.assertIn("./plugins/skywalking/sw-trace-sampler", selected["test_pkg"].split())
        self.assertEqual((selected["distributed"], selected["e2e"], selected["trace_e2e"]), ("none", "none", False))
        self.assert_selects(["test/cases/tracepipeline/data/input/t_drop_1.ql"], trace_e2e=True)

    def test_test_only_change_runs_its_package(self):
        self.assert_selects(["test/integration/distributed/lifecycle/suite_test.go"],
                            distributed=suites("distributed", "lifecycle"))

    def test_mixed_changes_accumulate(self):
        self.assertEqual(classify(["README.md", go_file("pkg/query"), "go.mod"]), everything())
        selected = classify([go_file("fodc/proxy/internal/api"), go_file("banyand/backup")])
        self.assertEqual((selected["test_fodc"], selected["test_banyand"], selected["fodc_e2e"]),
                         ("all", "./banyand/backup", True))
        self.assertTrue(classify([go_file("pkg/query"), go_file("banyand/backup")])["integration_transfer"])


class IntegrationLaneTests(unittest.TestCase):
    def test_every_suite_runs_in_exactly_one_lane(self):
        root = Path(__file__).resolve().parents[2]
        for mode in ("distributed", "standalone"):
            with self.subTest(mode=mode):
                workflow = (root / f".github/workflows/test-integration-{mode}.yml").read_text()
                lanes = json.loads(re.search(r"default: '(\[\"Query.*\])'", workflow)[1])
                pkgs = dict(re.findall(r"matrix\.lane == '([^']+)' && '(\./[^']+)'", workflow))
                # A lane may add suites only when no skip-packages are given, which is the full run checked here.
                for lane, base, extra in re.findall(
                        r"matrix\.lane == '([^']+)' && format\('(\./[^']+)\{0\}', inputs\.skip-packages == '' && '([^']+)'", workflow):
                    pkgs[lane] = base + extra
                skip_lane, skips = re.search(
                    r"matrix\.lane == '([^']+)' && format\('--skip-package=([^']+)\{0\}'", workflow).groups()
                # The catch-all lane takes the whole tree, so that a new suite runs.
                self.assertEqual(set(lanes), {*pkgs, skip_lane})
                self.assertNotIn(skip_lane, pkgs)
                pkgs[skip_lane] = re.search(rf"\|\| '(\./test/integration/{mode}/\.\.\.)'", workflow)[1]
                for directory in {f.parent for f in (root / "test/integration" / mode).rglob("*_test.go")}:
                    package = "./" + directory.relative_to(root).as_posix()
                    selected = [
                        lane for lane in lanes
                        # ginkgo's --skip-package drops every path that contains an entry.
                        if not (lane == skip_lane and any(skip in package for skip in skips.split(",")))
                        and any(
                            package == arg.removesuffix("/...")
                            or (arg.endswith("/...") and package.startswith(arg.removesuffix("...")))
                            for arg in pkgs[lane].split())
                    ]
                    self.assertEqual(len(selected), 1, f"{package} is selected by {selected}")


class FlakyLaneTests(unittest.TestCase):
    def test_every_integration_suite_runs_in_exactly_one_lane(self):
        root = Path(__file__).resolve().parents[2]
        workflow = (root / ".github/workflows/flaky-test.yml").read_text()
        lanes = re.findall(r"- lane: (\S+)\n\s+pkg: (.+)\n(?:\s+extra-options: --skip-package=(\S+)\n)?", workflow)
        for directory in {f.parent for f in (root / "test/integration").rglob("*_test.go")}:
            package = "./" + directory.relative_to(root).as_posix()
            selected = [
                lane for lane, args, skips in lanes
                if not (skips and any(skip in package for skip in skips.split(",")))
                and any(
                    package == arg.removesuffix("/...")
                    or (arg.endswith("/...") and package.startswith(arg.removesuffix("...")))
                    for arg in args.split())
            ]
            self.assertEqual(len(selected), 1, f"{package} is selected by {selected}")


class CouplingGuardTests(unittest.TestCase):
    """Fail when the repository gains a dependency that the selection cannot see."""

    def test_e2e_tables_name_real_cases(self):
        names = {case["name"] for case in E2E_CASES}
        self.assertLessEqual({name for cases in E2E_BINARIES.values() for name in cases}, names)

    def test_e2e_cases_that_run_a_binary_are_listed(self):
        # The healthchecks of the shared compose files run "bydbctl health" in every case; the RBAC cases cover it.
        binaries = {"backup": "banyand/cmd/backup", "lifecycle": "banyand/cmd/lifecycle", "bydbctl": "bydbctl/cmd/cli"}
        for case in E2E_CASES:
            directory = (ROOT / case["config"]).parent
            shared = [directory.parent / "common"] if "transfer" in directory.parts else []
            text = "".join(
                f.read_text(errors="replace") for d in [directory, *shared] for f in d.rglob("*")
                if f.is_file() and "tmp" not in f.relative_to(d).parts)
            for name, package in binaries.items():
                pattern = r"\bbydbctl\b" if name == "bydbctl" else rf"(?<=[\s\"'])/{name}(?=[\s\"'])"
                if re.search(pattern, text):
                    with self.subTest(case=case["name"], binary=name):
                        self.assertIn(case["name"], E2E_BINARIES[package])

    def test_every_binary_of_the_e2e_image_is_known(self):
        dockerfile = (ROOT / "test/docker/Dockerfile").read_text()
        copied = set(re.findall(r"^COPY \S+/build/bin/\S+/(\S+)-static ", dockerfile, re.M))
        self.assertEqual(copied, {"banyand-server", "bydbctl-cli", "banyand-backup", "banyand-lifecycle"})

    def server_packages(self):
        code, _ = import_graph(ROOT)
        reached, queue = {SERVER}, [SERVER]
        while queue:
            for package in code.get(queue.pop(), set()) - reached:  # Generated packages have no sources.
                reached.add(package)
                queue.append(package)
        return reached

    def test_no_code_reaches_another_package_by_path(self):
        code, _ = import_graph(ROOT)
        server = self.server_packages()
        files = subprocess.check_output(["git", "ls-files", "*.go"], cwd=ROOT, text=True).splitlines()
        for name in files:
            directory = str(PurePosixPath(name).parent)
            for relative in re.findall(r'"((?:\.\./)+[\w./-]+)"', (ROOT / name).read_text(errors="replace")):
                target = posixpath.normpath(f"{directory}/{relative}")
                # "_" directories and the server's own packages run everything already.
                if target in code and target not in server and "/_" not in target and not directory.startswith(target):
                    self.fail(f"{name} reaches {target} by path, which the import graph does not show")

    def test_sub_projects_stay_out_of_the_server(self):
        outside = ("banyand/backup/lifecycle", "banyand/cmd/", "bydbctl/", "fodc/", "mcp/", "pkg/transfer/importer",
                   "pkg/transfer/exporter", "plugins/")
        self.assertEqual(sorted(p for p in self.server_packages() if p != SERVER and (p + "/").startswith(outside)), [],
                         "the server now imports a sub-project, so its changes run everything")


class GateTests(unittest.TestCase):
    """Run the script of the "Continuous Integration" job."""

    JOBS = {"test_banyand": "test-banyand", "test_pkg": "test-pkg", "test_bydbctl": "test-bydbctl",
            "test_fodc": "test-fodc", "standalone": "test-integration-standalone",
            "distributed": "test-integration-distributed", "e2e": "e2e", "images": "test-images"}
    FLAG_JOBS = {"fodc_e2e": "test-fodc-e2e", "trace_e2e": "test-trace-pipeline-e2e",
                 "fodc_dashboard": "test-fodc-dashboard-e2e", "plugin_sidecar": "test-plugin-sidecar-e2e"}

    def result_job(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        return workflow[workflow.index("\n  result:"):]

    def gate(self, selected, skipped=()):
        script = textwrap.dedent(re.search(r"<<'PYTHON'\n(.*?)\n\s+PYTHON\n", self.result_job(), re.S)[1])
        needs = re.findall(r"^      - (\S+)$", self.result_job(), re.M)
        jobs = {job: {"result": "skipped" if job in skipped else "success"} for job in needs}
        jobs["prepare"]["outputs"] = selected
        env = {**os.environ, "NEEDS": json.dumps(jobs), "EVENT_NAME": "merge_group"}
        return subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, check=False).returncode

    def outputs(self, **changes):
        selected = {**outputs(None), "full": True, **changes}
        return {k: str(v).lower() if isinstance(v, bool) else v for k, v in selected.items()}

    def test_a_selected_job_must_not_be_skipped(self):
        self.assertEqual(self.gate(self.outputs()), 0)
        for key, job in self.JOBS.items():
            with self.subTest(job=job):
                self.assertEqual(self.gate(self.outputs(), skipped=[job]), 1)
                self.assertEqual(self.gate(self.outputs(**{key: "./some/package"}), skipped=[job]), 1)
                self.assertEqual(self.gate(self.outputs(**{key: "none"}), skipped=[job]), 0)

        for key, job in self.FLAG_JOBS.items():
            with self.subTest(job=job):
                self.assertEqual(self.gate(self.outputs(), skipped=[job]), 1)
                self.assertEqual(self.gate(self.outputs(**{key: False}), skipped=[job]), 0)

    def test_a_push_needs_only_the_light_checks(self):
        tests = {*self.JOBS.values(), *self.FLAG_JOBS.values()}
        self.assertEqual(self.gate(self.outputs(full=False, images="none"), skipped=tests), 0)
        self.assertEqual(self.gate(self.outputs(full=False, images="mcp"), skipped=tests), 1)
        for job in ("prepare", "check", "build", "lint", "licenses", "vuln-check", "build-system"):
            with self.subTest(job=job):
                self.assertEqual(self.gate(self.outputs(full=False, images="none"), skipped={*tests, job}), 1)

    def test_the_documentation_needs_only_the_selection(self):
        jobs = set(re.findall(r"^      - (\S+)$", self.result_job(), re.M)) - {"prepare"}
        self.assertEqual(self.gate(self.outputs(**outputs(["README.md"])), skipped=jobs), 0)

    def test_every_job_can_stop_the_run(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        stops = re.findall(r"^  stop-[\w-]+:\n(.*?)(?=^  [\w-]+:\n)", workflow, re.M | re.S)
        watched = []
        for job in stops:
            needs = re.search(r"needs:(.*?)    if:", job, re.S)[1]
            watched += re.findall(r"[a-z][\w-]+", needs)
            self.assertNotIn("uses:", job)
        self.assertEqual(len(watched), len(set(watched)))
        self.assertEqual(set(watched), set(re.findall(r"^      - (\S+)$", self.result_job(), re.M)) - {"prepare"})

    def test_every_output_is_passed_on(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        passed = set(re.findall(r"^      (\w+): \$\{\{ steps\.", workflow[:workflow.index("    steps:")], re.M))
        self.assertEqual(passed, {*outputs(None), "full"} - {"images_on_push"})

    def test_a_missing_output_fails(self):
        for key in (*CHECKS, *PATH_CHECKS, "images", "full"):
            with self.subTest(key=key):
                selected = self.outputs()
                del selected[key]
                self.assertEqual(self.gate(selected), 1)


class GitDiffTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.git("init", "-q")
        self.git("config", "user.name", "CI classifier test")
        self.git("config", "user.email", "ci@example.invalid")
        self.write("pkg/original.go", "original")
        self.write("pkg/deleted.go", "deleted")
        self.git("add", ".")
        self.git("commit", "-qm", "base")
        self.base = self.git("rev-parse", "HEAD")

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True).strip()

    def write(self, path, contents):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(contents)

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-qm", "change")
        return self.git("rev-parse", "HEAD")

    def test_deleted_and_renamed_paths_are_included(self):
        self.write("docs/moved.md", "original")
        (self.root / "pkg/original.go").unlink()
        (self.root / "pkg/deleted.go").unlink()
        self.write("docs/name with space\nand newline.md", "documentation")
        head = self.commit()
        self.assertEqual(set(changed_paths(self.base, head, cwd=self.root)), {
            "pkg/original.go", "pkg/deleted.go", "docs/moved.md",
            "docs/name with space\nand newline.md",
        })
        self.assertTrue(classify(changed_paths(self.base, head, cwd=self.root))["backend"])

    def test_diff_uses_merge_base_not_moving_target_branch(self):
        self.git("checkout", "-qb", "pr")
        self.write("README.md", "PR documentation")
        head = self.commit()
        self.git("checkout", "-q", "--detach", self.base)
        self.write("pkg/main-only.go", "unrelated main change")
        newer_base = self.commit()
        paths = changed_paths(newer_base, head, cwd=self.root)
        self.assertEqual(paths, ["README.md"])
        self.assertEqual(classify(paths), NOTHING)

    def test_invalid_revision_fails(self):
        with self.assertRaises(subprocess.CalledProcessError):
            changed_paths("missing-revision", self.base, cwd=self.root)

    def test_identical_revisions(self):
        self.assertEqual(changed_paths(self.base, self.base, cwd=self.root), [])


class OutputTests(unittest.TestCase):
    def test_path_checks(self):
        for path, expected in (
            (go_file("fodc/proxy/internal/api"), {"fodc_dashboard"}),
            ("docs/operation/grafana-fodc-nodes.json", {"fodc_dashboard"}),
            (go_file("banyand/trace"), {"plugin_sidecar"}),
            ("scripts/build/docker.mk", {"plugin_sidecar"}),
            (".github/workflows/test-plugin-sidecar-e2e.yml", {"plugin_sidecar"}),
            (go_file("banyand/measure"), set()),
            ("go.mod", set()),
        ):
            with self.subTest(path=path):
                selected = outputs([path])
                self.assertEqual({check for check in PATH_CHECKS if selected[check]}, expected)

    def test_path_checks_name_real_paths(self):
        for check, prefixes in PATH_CHECKS.items():
            for prefix in prefixes:
                with self.subTest(check=check, prefix=prefix):
                    self.assertTrue(subprocess.check_output(["git", "ls-files", prefix + "*"], cwd=ROOT))

    def test_a_push_builds_images_only_for_build_files(self):
        for path, expected in (
            ("mcp/Dockerfile", "mcp"), ("banyand/Dockerfile", "banyand plugins"), ("test/docker/Dockerfile", "banyand"),
            ("scripts/build/docker.mk", " ".join(IMAGES)), (".dockerignore", " ".join(IMAGES)),
            (go_file("banyand/measure"), "none"), ("go.mod", "none"), ("README.md", "none"), ("canopy/Dockerfile", "none"),
        ):
            with self.subTest(path=path):
                self.assertEqual(outputs([path])["images_on_push"], expected)

    def test_e2e_matrix(self):
        self.assertEqual(json.loads(outputs(None)["e2e_matrix"]), list(E2E_CASES))
        self.assertEqual(outputs(["README.md"])["e2e_matrix"], "[]")
        matrix = json.loads(outputs([go_file("banyand/backup")])["e2e_matrix"])
        self.assertEqual([case["name"] for case in matrix], ["Native Logs Producers"])


class ImageTests(unittest.TestCase):
    def test_changes_that_no_image_holds(self):
        self.assertEqual(images([
            "README.md", "docs/guide/config.yaml", "canopy/package.json", "scripts/ci/ci_changes.py",
            ".github/workflows/ci.yml", "banyand/measure/query_test.go", "test/integration/standalone/query/query_suite_test.go",
            "test/e2e-v2/cases/rbac/e2e.yaml", go_file("test/cases/measure"),
        ]), [])

    def test_changes_that_every_image_may_hold(self):
        for path in (
            "go.mod", "Makefile", "scripts/build/docker.mk", ".github/workflows/test-images.yml",
            ".github/actions/setup-build-env/action.yml", "banyand/Makefile", "api/proto/banyandb/v1/new.proto",
            "pkg/new/new.go", "unknown/file",
        ):
            with self.subTest(path=path):
                self.assertEqual(images([path]), list(IMAGES))

    def test_changes_that_some_images_hold(self):
        for path, expected in (
            (go_file("banyand/measure"), ["banyand", "plugins"]),
            (go_file("banyand/backup"), ["banyand"]),
            (go_file("bydbctl/internal/cmd"), ["bydbctl"]),
            ("bydbctl/Dockerfile", ["bydbctl"]),
            (go_file("fodc/proxy/cmd/proxy"), ["fodc/proxy"]),
            (go_file("plugins/skywalking/sw-trace-sampler"), ["plugins"]),
            ("mcp/package.json", ["mcp"]),
            ("banyand/Dockerfile", ["banyand", "plugins"]),
            ("test/docker/Dockerfile", ["banyand"]),
        ):
            with self.subTest(path=path):
                self.assertEqual(images([path]), expected)

    def test_every_dockerfile_of_the_images_is_known(self):
        self.assertEqual(
            {name for name in IMAGES if name != "plugins"},
            {str(PurePosixPath(f).parent) for f in subprocess.check_output(
                ["git", "ls-files", "*/Dockerfile"], cwd=ROOT, text=True).split()
             if not f.startswith("test/")})


if __name__ == "__main__":
    unittest.main()
