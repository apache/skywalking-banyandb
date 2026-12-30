# Licensed to Apache Software Foundation (ASF) under one or more contributor
# license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership.  Apache Software Foundation (ASF) licenses this file to you
# under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Tests for release_notes.py; they need neither Git nor the network."""

import json
import subprocess
import unittest
from unittest import mock

import release_notes
from release_notes import Commit, Pull, add_entries, build, heading_for, listed_pulls, release_note, title_note


CHANGES = """# Changes by Version

## 0.13.0

### Bug Fixes

- Old fix. Fixes [apache/skywalking#14316](https://github.com/apache/skywalking/issues/14316).

### Features

- Old feature ([#7](https://github.com/apache/skywalking-banyandb/pull/7)).
### Bug Fixes

- Stray fix.

## 0.12.0

### Features

- Released.
"""


def pull(title="fix: a bug", body="", labels=(), merge_sha=None):
    return Pull(title, body, tuple(labels), merge_sha)


class ReleaseNoteTests(unittest.TestCase):
    def test_section_ends_at_the_next_heading(self):
        body = "## Summary\n- not this\r\n\r\n### Release Note\r\n\r\nFix a\r\nbug.\r\n\r\n### Tests\n- nor this"
        self.assertEqual(release_note(body), ["Fix a bug."])

    def test_list_items_and_their_continuation_lines(self):
        self.assertEqual(
            release_note("## Release notes:\n- One\n  more.\n* Two.\n\n1. Three.\n\nFour."),
            ["One more.", "Two.", "Three.", "Four."])

    def test_none(self):
        for note in ("NONE", "none.", "- `NONE`", "N/A", "```release-note\nNONE\n```"):
            with self.subTest(note=note):
                self.assertEqual(release_note(f"### Release note\n\n{note}\n"), [])

    def test_missing_or_empty_section(self):
        for body in ("", "## Summary\ntext", "### Release note\n<!-- one line,\nor NONE -->\n", "### Release note\n<!-- open"):
            with self.subTest(body=body):
                self.assertIsNone(release_note(body))

    def test_checklist_rule_and_footer_are_not_notes(self):
        self.assertEqual(release_note("### Release note\nFix it.\n- [ ] Fixes an issue."), ["Fix it."])
        self.assertEqual(release_note("### Release note\nFix it.\n\n---\nBy a tool"), ["Fix it."])
        self.assertEqual(release_note("### Release note\nNONE\n\n🤖 Generated with a tool"), [])

    def test_example_in_a_code_block_is_not_the_section(self):
        self.assertEqual(
            release_note("```\n### Release note\nExample.\n```\n### Release note\nReal."), ["Real."])

    def test_markers_in_code_do_not_cut_the_note(self):
        self.assertEqual(
            release_note("### Release note\n- Accept `<!--` in values.\n- Fix B. <!-- `hint` -->"),
            ["Accept `<!--` in values.", "Fix B."])
        self.assertEqual(
            release_note("### Release note\nFix A.\n```\n---\n<!--\n```\nFix B."), ["Fix A.", "--- &lt;!--", "Fix B."])

    def test_text_becomes_one_plain_item(self):
        self.assertEqual(
            release_note("### Release note\n- # Big <script>x</script> `a <b>` \x1b[31mred\u202e"),
            ["Big &lt;script>x&lt;/script> `a <b>` [31mred"])


class HeadingTests(unittest.TestCase):
    def test_title_type_then_label(self):
        for title, labels, heading in (
            ("feat(api): add x", ["bug"], "Features"), ("perf: x", [], "Features"), ("fix!: x", [], "Bug Fixes"),
            ("docs: x", [], "Document"), ("ci: x", ["bug"], "Chores"), ("Stop x", ["testing", "bug"], "Bug Fixes"),
            ("Add x", ["enhancement"], "Features"), ("Move x", [], "Chores"),
        ):
            with self.subTest(title=title):
                self.assertEqual(heading_for(pull(title, labels=labels)), heading)

    def test_title_note(self):
        self.assertEqual(title_note("fix(trace): don't loop"), "Don't loop")
        self.assertEqual(title_note("feat!: drop x"), "[Breaking Change] Drop x")
        self.assertEqual(title_note("Add x: y"), "Add x: y")


class ChangesTests(unittest.TestCase):
    def test_listed_pulls_ignores_issues_and_other_versions(self):
        self.assertEqual(listed_pulls(CHANGES, "0.13.0"), {7})
        self.assertEqual(listed_pulls(CHANGES, "0.12.0"), set())
        self.assertEqual(listed_pulls("## 1.0.0\n- a (#3), apache/skywalking-banyandb#4", "1.0.0"), {3, 4})

    def test_a_written_entry_lists_only_its_own_pull_request(self):
        url = "https://github.com/apache/skywalking-banyandb/pull"
        text = f"## 1.0.0\n- Fix the regression from #2 ([#1]({url}/1))"
        self.assertEqual(listed_pulls(text, "1.0.0"), {1})

    def test_adds_to_the_first_matching_heading_and_keeps_every_line(self):
        updated = add_entries(CHANGES, "0.13.0", {"Bug Fixes": ["- New fix."], "Chores": ["- New chore."]})
        expected = CHANGES.replace("14316).\n", "14316).\n- New fix.\n").replace(
            "- Stray fix.\n", "- Stray fix.\n\n### Chores\n\n- New chore.\n")
        self.assertEqual(updated, expected)

    def test_creates_the_version_section_on_top(self):
        updated = add_entries(CHANGES, "0.14.0", {"Bug Fixes": ["- B."], "Features": ["- A."]})
        section = "## 0.14.0\n\n### Features\n\n- A.\n\n### Bug Fixes\n\n- B.\n\n"
        self.assertEqual(updated, CHANGES.replace("## 0.13.0", section + "## 0.13.0", 1))

    def test_nothing_to_add_changes_nothing(self):
        self.assertEqual(add_entries(CHANGES, "0.14.0", {"Features": []}), CHANGES)


class BuildTests(unittest.TestCase):
    commits = [
        Commit("a1", "feat: note (#1)"), Commit("a2", "fix: no section (#2)"), Commit("a3", "chore: none (#3)"),
        Commit("a4", "fix: by hand (#4)"), Commit("a7", "feat: listed (#7)"), Commit("a8", "fix: shipped (#8)"),
        Commit("b9", "fix: picked (#9)"), Commit("aa", "no number"), Commit("ab", "fix: an issue (#14316)"),
    ]
    pulls = {
        1: pull("feat: note", "### Release note\n- One.\n- Two.", merge_sha="a1"),
        2: pull("fix: no section", merge_sha="a2"),
        3: pull("chore: none", "### Release note\nNONE", merge_sha="a3"),
        4: pull("fix: by hand", "### Release note\nNot again.", merge_sha="a4"),
        7: pull("feat: listed", merge_sha="a7"),
        8: pull("fix: shipped", merge_sha="a8"),
        9: pull("fix: picked", "### Release note\nPicked.", merge_sha="a9"),
    }

    def run_build(self, text):
        return build(text, "0.13.0", "v0.12.0", self.commits, self.pulls, {"a4"}, {8})

    def test_every_commit_is_added_or_reported(self):
        updated, entries, report = self.run_build(CHANGES)
        url = "https://github.com/apache/skywalking-banyandb/pull"
        self.assertEqual(entries["Features"], [f"- One. ([#1]({url}/1))", f"- Two. ([#1]({url}/1))"])
        self.assertEqual(entries["Bug Fixes"], [f"- No section ([#2]({url}/2))", f"- Picked. ([#9]({url}/9))"])
        self.assertEqual(list(report.values()), [
            ["#2 fix: no section"], ["#3 chore: none"], ["#4 fix: by hand"], ["#7 feat: listed"],
            ["#8 fix: shipped"], ["b9 fix: picked (#9)"], ["aa no number", "ab fix: an issue (#14316)"],
        ])
        self.assertTrue(set(CHANGES.splitlines()) <= set(updated.splitlines()))

    def test_second_run_changes_nothing(self):
        once, _, _ = self.run_build(CHANGES)
        twice, entries, _ = self.run_build(once)
        self.assertEqual(twice, once)
        self.assertFalse(any(entries.values()))


class FetchTests(unittest.TestCase):
    def fetch(self, answer, code=1):
        result = subprocess.CompletedProcess([], code, json.dumps(answer) if answer else "", "gh: failed")
        with mock.patch.object(release_notes.subprocess, "run", return_value=result):
            return release_notes.fetch_pulls([1, 2])

    def test_a_number_that_is_no_pull_request_is_left_out(self):
        node = {"title": "t", "body": "b", "labels": {"nodes": [{"name": "bug"}]}, "mergeCommit": {"oid": "a1"}}
        answer = {"data": {"repository": {"p1": node, "p2": None}}, "errors": [{"type": "NOT_FOUND"}]}
        self.assertEqual(self.fetch(answer), {1: Pull("t", "b", ("bug",), "a1")})

    def test_any_other_failure_stops(self):
        for answer in (None, {"message": "Bad credentials"}, {"data": {"repository": None}},
                       {"data": {"repository": {"p1": None}}, "errors": [{"type": "RATE_LIMITED"}]}):
            with self.subTest(answer=answer), self.assertRaises(SystemExit):
                self.fetch(answer)


if __name__ == "__main__":
    unittest.main()
