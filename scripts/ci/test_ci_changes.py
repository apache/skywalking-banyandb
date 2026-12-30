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
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

from ci_changes import CHECKS, changed_paths, classify


class ClassifyTests(unittest.TestCase):
    def test_documentation_and_ui_only(self):
        self.assertFalse(any(classify([
            "README.md", "docs/guide/config.yaml", "canopy/web/src/main.ts",
            ".github/workflows/canopy.yml",
        ]).values()))

    def test_empty_diff(self):
        self.assertFalse(any(classify([]).values()))

    def test_shared_inputs_run_everything(self):
        for path in (
            "go.mod", "go.sum", "scripts/build/version.mk", "Makefile",
            ".github/workflows/ci.yml", ".github/actions/setup-build-env/action.yml",
            "canopy/package.json", "canopy/package-lock.json", "canopy/Makefile",
            "mcp/.licenserc.yaml", "canopy/licenses/dependency.txt", "dist/LICENSE",
            ".gitattributes",
        ):
            with self.subTest(path=path):
                self.assertEqual(classify([path]), dict.fromkeys(CHECKS, True))

    def test_unknown_paths_run_everything(self):
        for path in ("new-subsystem/source.rs", "new-config.toml", "build.sh"):
            with self.subTest(path=path):
                self.assertTrue(all(classify([path]).values()))

    def test_shared_runtime_keeps_e2e(self):
        for path in ("pkg/query/query.go", "api/proto/schema.proto", "banyand/trace/query.go", "test/helpers.go"):
            with self.subTest(path=path):
                selected = classify([path])
                self.assertTrue(selected["backend"])
                self.assertFalse(selected["build_system"])
                self.assertTrue(selected["fodc_e2e"])
                self.assertTrue(selected["trace_e2e"])

    def test_component_only_changes(self):
        for path in ("bydbctl/main.go", "mcp/src/server.ts"):
            with self.subTest(path=path):
                self.assertEqual(classify([path]), {
                    "backend": True, "build_system": False,
                    "fodc_e2e": False, "trace_e2e": False,
                    "integration": False, "integration_query": False, "integration_transfer": False,
                })
        self.assertTrue(classify(["fodc/agent/main.go"])["fodc_e2e"])
        self.assertFalse(classify(["fodc/agent/main.go"])["trace_e2e"])
        self.assertTrue(classify(["test/e2e/tracepipeline/test.go"])["trace_e2e"])
        self.assertFalse(classify(["test/e2e/tracepipeline/test.go"])["fodc_e2e"])

    def test_integration_selection(self):
        for paths, expected in (
            (["fodc/agent/main.go", "test/fodc/agent_test.go"], (False, False, False)),
            (["pkg/transfer/segment.go", "banyand/backup/lifecycle/steps.go"], (True, False, True)),
            (["pkg/query/query.go", "pkg/bydbql/parser.go"], (True, True, False)),
            (["pkg/transfer/segment.go", "pkg/query/query.go"], (True, True, True)),
            (["banyand/measure/write.go"], (True, True, True)),
            (["api/proto/schema.proto"], (True, True, True)),
        ):
            with self.subTest(paths=paths):
                selected = classify(paths)
                self.assertEqual(
                    (selected["integration"], selected["integration_query"], selected["integration_transfer"]), expected)

    def test_mixed_changes_accumulate(self):
        self.assertEqual(classify(["README.md", "pkg/query/query.go", "go.mod"]), dict.fromkeys(CHECKS, True))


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
        self.assertFalse(any(classify(paths).values()))

    def test_invalid_revision_fails(self):
        with self.assertRaises(subprocess.CalledProcessError):
            changed_paths("missing-revision", self.base, cwd=self.root)

    def test_identical_revisions(self):
        self.assertEqual(changed_paths(self.base, self.base, cwd=self.root), [])


if __name__ == "__main__":
    unittest.main()
