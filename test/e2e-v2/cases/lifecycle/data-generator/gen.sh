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

set -euo pipefail

# determine script directory and relevant paths
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$DIR/../../../../.." && pwd)"
ENV_FILE="$DIR/../../../script/env"
COMPOSE_FILE="$DIR/docker-compose.yml"
if [[ -e "$DIR/tmp" ]]; then
  echo "fixture output already exists at $DIR/tmp; generate into a clean checkout" >&2
  exit 1
fi
LIFECYCLE_FIXTURE_TOOLS="$(mktemp -d)"
trap 'rm -rf "$LIFECYCLE_FIXTURE_TOOLS"' EXIT

# The same historical source preparation is used by the transfer fixtures.
(
  cd "$REPO_DIR"
  go build -o "$LIFECYCLE_FIXTURE_TOOLS/bydbctl" ./bydbctl/cmd/cli
  go build -o "$LIFECYCLE_FIXTURE_TOOLS/export-checker" ./test/e2e-v2/cases/transfer/common/checker
)

# load environment
export $(grep -v '^#' "$ENV_FILE" | xargs)
export LIFECYCLE_FIXTURE_MINUS_DAYS="${LIFECYCLE_FIXTURE_MINUS_DAYS:-3}"

# Register the historical fixture lifetimes before OAP reads aliases while
# processing the mocker's spans, as well as before the final cold-data queries.
docker compose -f "$COMPOSE_FILE" up -d --wait --wait-timeout 600 banyandb oap
CONTAINER_ID=$(docker compose -f "$COMPOSE_FILE" ps -q banyandb)
docker compose -f "$COMPOSE_FILE" stop oap
fixture_created_at=$(date -u -d "$LIFECYCLE_FIXTURE_MINUS_DAYS days ago" '+%Y-%m-%dT00:00:00Z')
"$LIFECYCLE_FIXTURE_TOOLS/bydbctl" data export --schema-only --format csv --nodes 127.0.0.1:17912 \
  --selector catalog=stream --selector catalog=measure --selector catalog=trace --selector catalog=property \
  --output "$LIFECYCLE_FIXTURE_TOOLS/schema"
"$LIFECYCLE_FIXTURE_TOOLS/export-checker" fixture-lifetimes 127.0.0.1:17912 "$LIFECYCLE_FIXTURE_TOOLS/schema" "$fixture_created_at"
docker compose -f "$COMPOSE_FILE" up -d --wait --wait-timeout 600 oap
docker compose -f "$COMPOSE_FILE" up -d trace-mocker

echo "⌛ monitoring segment files..."
found=false
for i in {1..60}; do
  if docker exec "$CONTAINER_ID" sh -c '[ -n "$(ls /tmp/measure/data/sw_metricsDay/seg* 2>/dev/null)" ]'; then
    echo "✅ found segment files"
    sleep 180
    # Stop the writers and establish lifetimes that include the mocker's historical rows
    # before copying both the data and the persisted schema into the cold-node fixture.
    fixture_project=$(docker inspect "$CONTAINER_ID" --format '{{ index .Config.Labels "com.docker.compose.project" }}')
    PATH="$LIFECYCLE_FIXTURE_TOOLS:$PATH" E2E_COMPOSE_PROJECT="$fixture_project" \
      bash "$REPO_DIR/test/e2e-v2/cases/transfer/common/scripts/quiesce.sh" 127.0.0.1:17912
    docker stop "$CONTAINER_ID"
    # copy out data
    docker cp "$CONTAINER_ID":/tmp "$DIR/tmp"
    docker cp "$CONTAINER_ID":/tmp/measure/data/sw_metadata "$DIR/tmp"
    # File discovery has three metadata nodes; each needs its own writable copy.
    for stage in hot warm cold; do
      cp -a "$DIR/tmp/schema-property" "$DIR/tmp/schema-property-$stage"
    done
    found=true
    break
  else
    echo "⏳ didn't find segment files (retry $i/60)"
    sleep 10
  fi
done

if $found; then
  echo "✅ segment files copied to $DIR"
else
  echo "❌ segment files not found"
  exit 1
fi

docker compose -f "$COMPOSE_FILE" down -v

# Render the kind config for the dns-discovery variant. kind only accepts an
# absolute hostPath and the e2e runner does not expand variables in kind.yaml,
# so bake in the absolute path of the data generated above.
KIND_DIR="$DIR/../dns-discovery"
sed "s|__LIFECYCLE_DATA_DIR__|$DIR/tmp|" "$KIND_DIR/kind.yaml.tpl" > "$KIND_DIR/kind.yaml"
echo "✅ rendered $KIND_DIR/kind.yaml"
