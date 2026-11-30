#!/bin/sh
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
set -eu

root=/asz/data
fixture="$root/_fixture"
clock="$fixture/epoch"
busybox="$fixture/busybox"

if [ "${1:-}" = init ]; then
  # OAP is healthy before this service starts. Round upward so every record is
  # strictly newer than the schemas, even when creation has subsecond precision.
  epoch=$(date -u +%s)
  epoch=$((epoch + 1))
  mkdir -p "$fixture"
  printf '%s\n' "$epoch" > "$clock"
  cp /bin/busybox "$busybox"
  chown -R 65532:65532 "$root"
  printf 'fixture epoch: %s\n' "$epoch"
  exit 0
fi

if [ "${1:-}" = scenario ] && [ "${2:-}" = build ]; then
  # Repeated fixture sessions end at +11.1s, +23.2s and +35.3s. Other
  # conversations begin beyond the first session's +12.1s query window. The
  # three-round session always ends latest, at +58.5s, within OAP's 60s skew
  # allowance. Its three builds share a base so checkpoint timing stays stable.
  case "$3" in
    /asz/fixture.yaml) offset=0 ;;
    /asz/workspace-changes.yaml) offset=13 ;;
    /asz/provider-bodies.yaml) offset=14 ;;
    /asz/mcp-calls.yaml) offset=15 ;;
    /asz/prompt-snapshot-withheld.yaml) offset=16 ;;
    /asz/lost-file.yaml) offset=17 ;;
    /asz/three-rounds.yaml) offset=36 ;;
    *) printf 'no fixture clock for %s\n' "$3" >&2; exit 1 ;;
  esac
  IFS= read -r epoch < "$clock"
  at=$("$busybox" date -u -d "@$((epoch + offset))" +%Y-%m-%dT%H:%M:%SZ)
  printf 'fixture clock: %s at %s\n' "$3" "$at" >&2
  exec /usr/local/bin/asz "$@" --at "$at"
fi

exec /usr/local/bin/asz "$@"
