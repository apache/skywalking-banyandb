#!/usr/bin/env bash

# Licensed to Apache Software Foundation (ASF) under one or more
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

set -euo pipefail

bin_dir=${1:?Usage: install-kind.sh BIN_DIR}
kind_version=v0.23.0
# Published kind-linux-amd64.sha256sum for v0.23.0.
kind_sha256=1d86e3069ffbe3da9f1a918618aecbc778e00c75f838882d0dfa2d363bc4a68c
download_dir=$(mktemp -d)
trap 'rm -rf "$download_dir"' EXIT

for attempt in 1 2 3 4; do
  # A fresh URL avoids reusing a cached, expired release-asset redirect.
  download_url="https://github.com/kubernetes-sigs/kind/releases/download/${kind_version}/kind-linux-amd64?attempt=$(date +%s%N)-${attempt}"
  if curl --fail --silent --show-error --location --connect-timeout 15 --max-time 120 \
      --output "${download_dir}/kind" "$download_url" &&
      echo "${kind_sha256}  ${download_dir}/kind" | sha256sum --check --status; then
    mkdir -p "$bin_dir"
    install -m 0755 "${download_dir}/kind" "${bin_dir}/kind"
    "${bin_dir}/kind" version
    exit 0
  fi
  echo "Kind download or checksum verification failed (attempt ${attempt}/4)." >&2
  if [ "$attempt" -lt 4 ]; then
    sleep "$((attempt * 2))"
  fi
done

echo "Unable to install Kind ${kind_version} after 4 attempts." >&2
exit 1
