#!/usr/bin/env python3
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

"""Add the notes of merged pull requests to CHANGES.md before a release.

The pull requests come from the commits between the previous release tag and
the target, read from the local clone. Their descriptions are read with the
GitHub CLI, which must be logged in. See docs/release.md for how to use it.

Descriptions are untrusted: they are only ever handled as text, and every note
is reduced to one plain list item.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess
from typing import NamedTuple


ROOT = Path(__file__).resolve().parent.parent
OWNER, NAME = "apache", "skywalking-banyandb"
PULL_URL = f"https://github.com/{OWNER}/{NAME}/pull"
BATCH = 50

# The headings CHANGES.md uses, in the order a new version section gets them.
HEADINGS = ("Features", "Bug Fixes", "Document", "Chores")
TYPE_HEADINGS = {"feat": "Features", "perf": "Features", "fix": "Bug Fixes", "docs": "Document"}
LABEL_HEADINGS = {"bug": "Bug Fixes", "enhancement": "Features", "documentation": "Document"}

TITLE_TYPE = re.compile(r"^([A-Za-z]+)(?:\([^)]*\))?(!?):\s*(?=\S)")
MARKDOWN_HEADING = re.compile(r"^ {0,3}(#{1,6})\s+(.*?)[\s#:]*$")
FENCE = re.compile(r"^\s*(?:```|~~~)")
RULE = re.compile(r"^\s*([-*_])(?:\s*\1){2,}\s*$")
TASK = re.compile(r"^\s*[-*+]\s+\[[ xX]\]")
BULLET = re.compile(r"^\s*(?:[-*+]|\d+[.)])\s+")
BLOCK_MARKERS = re.compile(r"^(?:(?:#+|>+|[-*+]|\d+[.)])\s+)+")
FOOTER = re.compile(r"^\W*(?:Generated with|Co-authored-by:|Signed-off-by:)", re.IGNORECASE)
# A pull request of this repository, but not an issue such as apache/skywalking#14296.
LISTED = re.compile(rf"{NAME}(?:/pull/|#)(\d+)|(?<![\w/])#(\d+)")
# The end of an entry this script wrote. Its text may mention other pull requests.
WRITTEN = re.compile(rf"\(\[#(\d+)\]\({re.escape(PULL_URL)}/\1\)\)$")
# Code comes first, so a comment marker quoted in it does not start a comment.
CODE_OR_COMMENT = re.compile(
    r"(^ *(```|~~~).*?^ *\2|`+[^`\n]+`+)|<!--.*?(?:-->|\Z)", re.DOTALL | re.MULTILINE)


class Commit(NamedTuple):
    sha: str
    subject: str


class Pull(NamedTuple):
    title: str
    body: str
    labels: tuple[str, ...]
    merge_sha: str | None


def one_line(text: str) -> str:
    """Drop control characters and line breaks, so the text is safe to print."""
    return " ".join("".join(char if char.isprintable() else " " for char in text).split())


def plain_item(text: str) -> str:
    """Reduce text to the content of one list item, with HTML outside code escaped."""
    parts = re.split(r"(`+[^`]+`+)", BLOCK_MARKERS.sub("", one_line(text)))
    parts[::2] = [re.sub(r"<(?=[A-Za-z/!?])", "&lt;", part) for part in parts[::2]]
    return "".join(parts)


def release_note(body: str) -> list[str] | None:
    """Return the notes of a description: [] for NONE, None when there is no note."""
    lines = CODE_OR_COMMENT.sub(lambda match: match[1] or "", body).splitlines()
    items: list[str] = []
    level, fenced, joining = 0, False, False
    for line in lines:
        if FENCE.match(line):
            fenced, joining = not fenced, False
            continue
        heading = None if fenced else MARKDOWN_HEADING.match(line)
        if not level:
            if heading and heading[2].casefold() in ("release note", "release notes"):
                level = len(heading[1])
            continue
        if heading:
            if len(heading[1]) <= level:
                break
            joining = False
        elif not fenced and (RULE.match(line) or TASK.match(line)):
            break
        elif not line.strip() or FOOTER.match(line):
            joining = False
        elif joining and not BULLET.match(line):
            items[-1] += " " + line
        else:
            items.append(line)
            joining = True
    items = [item for item in map(plain_item, items) if item]
    if not items:
        return None
    return [item for item in items if item.strip("`*_. ").casefold() not in ("none", "n/a")]


def heading_for(pull: Pull) -> str:
    """Pick the heading from the conventional title type, then from the labels."""
    if match := TITLE_TYPE.match(pull.title):
        return TYPE_HEADINGS.get(match[1].casefold(), "Chores")
    return next((LABEL_HEADINGS[label] for label in pull.labels if label in LABEL_HEADINGS), "Chores")


def title_note(title: str) -> str:
    """Turn a pull request title into a note, for descriptions without one."""
    match = TITLE_TYPE.match(title)
    text = title[match.end():] if match else title
    breaking = "[Breaking Change] " if match and match[2] else ""
    return breaking + plain_item(text[:1].upper() + text[1:])


def pull_number(subject: str) -> int | None:
    """Return the number GitHub puts at the end of a squashed commit's subject."""
    match = re.search(r"\(#(\d+)\)\s*$", subject)
    return int(match[1]) if match else None


def section_bounds(lines: list[str], version: str) -> tuple[int, int] | None:
    """Return the range of lines below the version's heading."""
    heading = f"## {version}"
    start = next((i for i, line in enumerate(lines) if line.rstrip() == heading), None)
    if start is None:
        return None
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    return start + 1, end


def listed_pulls(text: str, version: str) -> set[int]:
    """Return the pull requests the version's section already mentions."""
    lines = text.split("\n")
    bounds = section_bounds(lines, version)
    numbers: set[int] = set()
    for line in lines[slice(*bounds)] if bounds else []:
        if written := WRITTEN.search(line):
            numbers.add(int(written[1]))
        else:
            numbers.update(int(match[1] or match[2]) for match in LISTED.finditer(line))
    return numbers


def add_entries(text: str, version: str, entries: dict[str, list[str]]) -> str:
    """Append entries under the version's headings, creating what is missing."""
    if not any(entries.values()):
        return text
    lines = text.split("\n")
    if section_bounds(lines, version) is None:
        first = next((i for i, line in enumerate(lines) if line.startswith("## ")), len(lines))
        lines[first:first] = [f"## {version}", ""]
    start, end = section_bounds(lines, version)
    section = lines[start:end]
    while section and not section[-1].strip():
        section.pop()
    for heading in HEADINGS:
        added = entries.get(heading)
        if not added:
            continue
        at = next((i for i, line in enumerate(section) if line.rstrip() == f"### {heading}"), None)
        if at is None:
            section += ["", f"### {heading}", "", *added]
            continue
        stop = next((i for i in range(at + 1, len(section)) if section[i].startswith("### ")), len(section))
        while not section[stop - 1].strip():
            stop -= 1
        section[stop:stop] = added if stop > at + 1 else ["", *added]
    return "\n".join(lines[:start] + section + [""] + lines[end:])


def build(
    text: str, version: str, since: str, commits: list[Commit], pulls: dict[int, Pull],
    edited: set[str], released: set[int],
) -> tuple[str, dict[str, list[str]], dict[str, list[str]]]:
    """Return the new file, the added entries by heading and the report by topic.

    edited holds the commits that changed CHANGES.md themselves, released the
    pull requests the previous release already contains as cherry-picks.
    """
    entries: dict[str, list[str]] = {heading: [] for heading in HEADINGS}
    report: dict[str, list[str]] = {topic: [] for topic in (
        "No Release note section, title used", "Left out, the note is NONE",
        "Skipped, the pull request edited CHANGES.md", f"Skipped, already listed under {version}",
        f"Skipped, already in {since}", "Cherry-picked commits", "Commits without a pull request",
    )}
    no_note, none, by_hand, listed, shipped, picked, no_pull = report.values()

    by_number: dict[int, list[Commit]] = {}
    for commit in commits:
        number = pull_number(commit.subject)
        if number not in pulls:
            no_pull.append(f"{commit.sha[:9]} {one_line(commit.subject)}")
            continue
        by_number.setdefault(number, []).append(commit)
        if commit.sha != pulls[number].merge_sha:
            picked.append(f"{commit.sha[:9]} {one_line(commit.subject)}")

    already = listed_pulls(text, version)
    for number, own in by_number.items():
        pull = pulls[number]
        line = f"#{number} {one_line(pull.title)}"
        if number in already:
            listed.append(line)
        elif any(commit.sha in edited for commit in own):
            by_hand.append(line)
        elif number in released:
            shipped.append(line)
        else:
            notes = release_note(pull.body)
            if notes is None:
                no_note.append(line)
                notes = [title_note(pull.title)]
            elif not notes:
                none.append(line)
            entries[heading_for(pull)] += [f"- {note} ([#{number}]({PULL_URL}/{number}))" for note in notes]
    return add_entries(text, version, entries), entries, report


def git(*args: str) -> str:
    result = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=False)
    if result.returncode:
        raise SystemExit(f"error: git {args[0]} failed: {result.stderr.strip()}")
    return result.stdout


def resolve(ref: str) -> str:
    return git("rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").strip()


def fetch_pulls(numbers: list[int]) -> dict[int, Pull]:
    """Read pull requests with the GitHub CLI; numbers that are not one are left out."""
    pulls: dict[int, Pull] = {}
    for at in range(0, len(numbers), BATCH):
        fields = " ".join(
            f"p{number}: pullRequest(number: {number}) "
            "{ title body labels(first: 20) { nodes { name } } mergeCommit { oid } }"
            for number in numbers[at:at + BATCH]
        )
        query = f'{{ repository(owner: "{OWNER}", name: "{NAME}") {{ {fields} }} }}'
        try:
            result = subprocess.run(
                ["gh", "api", "graphql", "-f", f"query={query}"], capture_output=True, text=True, check=False)
        except FileNotFoundError:
            raise SystemExit("error: the GitHub CLI (gh) is not installed") from None
        # gh also fails when one number is an issue, but then still prints the rest.
        try:
            answer = json.loads(result.stdout)
        except json.JSONDecodeError:
            answer = {}
        repository = (answer.get("data") or {}).get("repository")
        errors = answer.get("errors") or []
        if repository is None or any(error.get("type") != "NOT_FOUND" for error in errors):
            raise SystemExit(f"error: reading pull requests failed: {result.stderr.strip()}")
        for key, pull in repository.items():
            if pull:
                pulls[int(key[1:])] = Pull(
                    pull["title"], pull["body"], tuple(node["name"] for node in pull["labels"]["nodes"]),
                    (pull["mergeCommit"] or {}).get("oid"))
    return pulls


def main() -> None:
    parser = argparse.ArgumentParser(description="Add the notes of merged pull requests to CHANGES.md.")
    parser.add_argument("--version", required=True, help="version to release, for example 0.13.0")
    parser.add_argument("--since", required=True, help="tag of the previous release, for example v0.12.0")
    parser.add_argument("--target", default="HEAD", help="commit to release (default: HEAD)")
    parser.add_argument("--dry-run", action="store_true", help="print the notes and leave the file alone")
    args = parser.parse_args()
    if not re.fullmatch(r"\d+\.\d+\.\d+", args.version):
        parser.error("--version must look like 0.13.0")

    since, target = resolve(args.since), resolve(args.target)
    log = git("log", "--reverse", "--format=%H %s", f"{since}..{target}").splitlines()
    commits = [Commit(*line.split(" ", 1)) for line in log]
    edited = set(git("log", "--format=%H", f"{since}..{target}", "--", "CHANGES.md").split())
    # A release branch can hold cherry-picks of pull requests that are also in this range.
    released = set(map(pull_number, git("log", "--format=%s", f"{target}..{since}").splitlines())) - {None}
    numbers = sorted({pull_number(commit.subject) for commit in commits} - {None})
    pulls = fetch_pulls(numbers)

    path = ROOT / "CHANGES.md"
    text = path.read_text(encoding="utf-8")
    updated, entries, report = build(text, args.version, args.since, commits, pulls, edited, released)
    if not args.dry_run and updated != text:
        path.write_text(updated, encoding="utf-8")

    print(f"{len(commits)} commits in {args.since}..{args.target}, {len(pulls)} pull requests")
    print(f"\n{'Would add' if args.dry_run else 'Added'} {sum(map(len, entries.values()))} entries "
          f"under ## {args.version}")
    for heading, added in entries.items():
        if added:
            print(f"\n### {heading}\n", *added, sep="\n")
    for topic, items in report.items():
        print(f"\n{topic}: {len(items)}", *(f"  {item}" for item in items), sep="\n")


if __name__ == "__main__":
    main()
