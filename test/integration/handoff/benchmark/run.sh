#!/usr/bin/env bash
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
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Builds the servers of two commits and compares their trace handoff. See README.md.
# Usage: run.sh <base commit> <PR commit> [benchmark flags]

set -euo pipefail

if [[ $# -lt 2 ]]; then
  echo "usage: $0 <base commit> <PR commit> [benchmark flags]" >&2
  exit 2
fi

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
cd "$ROOT_DIR"
BASE_REF=$(git rev-parse --verify "$1^{commit}")
PR_REF=$(git rev-parse --verify "$2^{commit}")
shift 2

OUT_DIR=${OUT_DIR:-$ROOT_DIR/build/handoff-benchmark}
mkdir -p "$OUT_DIR"

build_server() {
  local ref=$1 binary="$OUT_DIR/server-$1" tree
  if [[ -x "$binary" ]]; then
    return
  fi
  tree=$(mktemp -d)
  git worktree add --quiet --detach "$tree" "$ref"
  # The protobuf code is not in the repository.
  make -C "$tree/api" generate
  (cd "$tree" && go build -o "$binary" ./banyand/cmd/server)
  git worktree remove --force "$tree"
}

build_server "$BASE_REF"
build_server "$PR_REF"
# The benchmark uses the protobuf code of this checkout.
make -C "$ROOT_DIR/api" generate
go build -o "$OUT_DIR/benchmark" ./test/integration/handoff/benchmark

"$OUT_DIR/benchmark" -out "$OUT_DIR" \
  -base-bin "$OUT_DIR/server-$BASE_REF" -base-ref "${BASE_REF:0:8}" \
  -pr-bin "$OUT_DIR/server-$PR_REF" -pr-ref "${PR_REF:0:8}" "$@"
echo "The results are in $OUT_DIR/report.md and $OUT_DIR/report.json"
