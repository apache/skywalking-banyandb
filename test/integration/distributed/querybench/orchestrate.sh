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
#
# Inner orchestrator. Runs inside the resource-limited Docker container that
# run-docker.sh starts. Builds the test binary once, then invokes it as a
# fresh process for each (mode, scenario, cardinality) combo so heap and
# CPU profiles describe exactly that combo. After the matrix completes,
# invokes the binary one more time in merge mode to produce the unified
# report.

set -euo pipefail

cd /work

REPORT_DIR="${DQB_REPORT_DIR:-/work/.omx/bench-reports/distributed-query}"
mkdir -p "${REPORT_DIR}"
exec > >(tee -a "${REPORT_DIR}/run.log") 2>&1
SHARD_DIR="${REPORT_DIR}/shards"
PROFILE_DIR="${REPORT_DIR}/profiles"
# Keep compilation and cluster storage on the mounted workspace as well.
export TMPDIR="${REPORT_DIR}/tmp"
mkdir -p "${TMPDIR}"
BINARY="${TMPDIR}/dqb.test"

ENGINE="${DQB_ENGINE:-measure}"
MATRIX="${DQB_MATRIX:-A}"
SOAK="${DQB_SOAK:-0}"
CARDINALITIES="${DQB_CARDINALITIES:-1024,10000,100000,1000000,2000000}"
if [[ "${ENGINE}" == "trace" ]]; then
  CARDINALITIES="${DQB_CARDINALITIES:-1000,10000,100000,1000000,2000000}"
  SCENARIOS="${DQB_SCENARIOS:-trace_by_id,trace_tag_filter}"
else
  SCENARIOS="${DQB_SCENARIOS:-scan_all,top_with_filter}"
fi
MODES="${DQB_MODES:-vec}"
# Catalog B scenarios run their named RPC variants within each isolated combo.
if [[ ",${SCENARIOS}," == *",qlb_t01,"* || ",${SCENARIOS}," == *",qlb_t02,"* || ",${SCENARIOS}," == *",qlb_t03,"* ]]; then
  if [[ "${ENGINE}" != "measure" || "${DQB_QUERY_WORKERS:-4}" != "1" || "${DQB_QUERY_ITERATIONS:-50}" != "1000" ]]; then
    echo "Catalog B scenarios require measure, DQB_QUERY_WORKERS=1 and DQB_QUERY_ITERATIONS=1000" >&2
    exit 2
  fi
fi
if [[ ",${SCENARIOS}," == *",qlb_t05,"* ]]; then
  if [[ "${ENGINE}" != "measure" || "${CARDINALITIES}" != "1024" || "${DQB_QUERY_WORKERS:-4}" != "8" || "${DQB_QUERY_ITERATIONS:-50}" != "1000" || "${DQB_WARMUP_ITERATIONS:-3}" != "20" ]]; then
    echo "T05 requires measure, cardinality 1024, DQB_QUERY_WORKERS=8, DQB_QUERY_ITERATIONS=1000 and DQB_WARMUP_ITERATIONS=20" >&2
    exit 2
  fi
fi
if [[ ( ",${SCENARIOS}," == *",qlb_t07,"* || ",${SCENARIOS}," == *",qlb_t08,"* || ",${SCENARIOS}," == *",qlb_t10,"* || ",${SCENARIOS}," == *",qlb_t12,"* ) && ( "${ENGINE}" != "measure" || "${DQB_QUERY_WORKERS:-4}" != "1" ) ]]; then
  echo "T07/T08/T10/T12 require measure and DQB_QUERY_WORKERS=1" >&2
  exit 2
fi
if [[ ",${SCENARIOS}," == *",qlb_t14,"* && ( "${ENGINE}" != "measure" || "${DQB_QUERY_WORKERS:-4}" != "1" ) ]]; then
  echo "T14 requires measure and DQB_QUERY_WORKERS=1" >&2
  exit 2
fi

echo "[orchestrate] report_dir=${REPORT_DIR}"
echo "[orchestrate] engine=${ENGINE}"
echo "[orchestrate] matrix=${MATRIX}"
echo "[orchestrate] cardinalities=${CARDINALITIES}"
echo "[orchestrate] scenarios=${SCENARIOS}"

# Pin the write-time base across every (mode, scenario, cardinality) combo so
# row and vec see byte-identical DataPoint timestamps. Without this, each
# process picks its own time.Now() and the correctness gate hashes diverge
# even when the logical query results match.
export DQB_BASE_NANOS=${DQB_BASE_NANOS:-$(date -u +%s%N)}
echo "[orchestrate] base_nanos=${DQB_BASE_NANOS}"

mkdir -p "${SHARD_DIR}"
# Clear stale shards and profiles so the merged report reflects only this run.
rm -f "${SHARD_DIR}"/*.json
rm -rf "${PROFILE_DIR}"

if [[ -n "${DQB_TEST_BINARY:-}" ]]; then
  BINARY="${DQB_TEST_BINARY}"
  if [[ ! -f "${BINARY}" || ! -x "${BINARY}" ]]; then
    echo "DQB_TEST_BINARY must name an executable test binary" >&2
    exit 2
  fi
  echo "[orchestrate] reusing test binary ${BINARY}"
else
  echo "[orchestrate] building test binary..."
  go test -tags=querymetrics -c -o "${BINARY}" ./test/integration/distributed/querybench
fi

# DQB_SOAK=1: run the in-process sustained soak (Instrument 2) instead of the
# matrix benchmark. The soak test hard-fails unless DQB_IN_CONTAINER=1 (already
# set by run-docker.sh). It emits its own JSON artifact; CI gates on the exit
# status of this run independently from the benchmark summary.json.
# DQB_CONV=1: the whole-trace baseline of a conversation workload.
if [[ "${DQB_CONV:-0}" == "1" ]]; then
  if [[ "${ENGINE}" != "trace" ]]; then
    echo "DQB_CONV=1 requires DQB_ENGINE=trace" >&2
    exit 2
  fi
  echo "[orchestrate] === conversation baseline ==="
  DQB_REPORT_DIR="${REPORT_DIR}" "${BINARY}" -test.run '^TestTraceConversationBaseline$' -test.v -test.timeout "${DQB_STREAM_TEST_TIMEOUT:-6h}"
  echo "[orchestrate] conversation baseline done"
  exit 0
fi

# DQB_STREAM_COMPARE=1: unary against streamed queries of DQB_ENGINE (measure by default, trace, or stream).
if [[ "${DQB_STREAM_COMPARE:-0}" == "1" ]]; then
  case "${ENGINE}" in
    measure) COMPARE_TEST=TestMeasureStreamCompare ;;
    stream)  COMPARE_TEST=TestStreamStreamCompare ;;
    *)       COMPARE_TEST=TestTraceStreamCompare ;;
  esac
  echo "[orchestrate] === comparing unary with streamed ${ENGINE} queries ==="
  DQB_REPORT_DIR="${REPORT_DIR}" "${BINARY}" -test.run "^${COMPARE_TEST}\$" -test.v -test.timeout "${DQB_STREAM_TEST_TIMEOUT:-6h}"
  echo "[orchestrate] stream comparison done"
  exit 0
fi

# DQB_STREAM_LARGE=1: the memory gate of the streamed trace, measure or stream query.
if [[ "${DQB_STREAM_LARGE:-0}" == "1" ]]; then
  case "${ENGINE}" in
    measure) LARGE_TEST=TestMeasureStreamLarge ;;
    stream)  LARGE_TEST=TestStreamStreamLarge ;;
    *)       LARGE_TEST=TestTraceStreamLarge ;;
  esac
  echo "[orchestrate] === large streamed scan: ${LARGE_TEST} ==="
  DQB_REPORT_DIR="${REPORT_DIR}" "${BINARY}" -test.run "^${LARGE_TEST}$" -test.v -test.timeout "${DQB_STREAM_TEST_TIMEOUT:-6h}"
  echo "[orchestrate] large scan done"
  exit 0
fi

if [[ "${SOAK}" == "1" ]]; then
  SOAK_TEST=TestTraceVecSoak
  if [[ "${ENGINE}" == "measure" ]]; then
    SOAK_TEST=TestMeasureVecSoak
  fi
  echo "[orchestrate] === soak mode: running ${SOAK_TEST} ==="
  DQB_ENGINE="${ENGINE}" \
    DQB_SOAK=1 \
    SOAK_HEAP_GROWTH_MAX_PCT="${SOAK_HEAP_GROWTH_MAX_PCT:-10}" \
    DQB_QUERY_MEMORY_MIB="${DQB_QUERY_MEMORY_MIB:-256}" \
    DQB_REPORT_DIR="${REPORT_DIR}" \
    "${BINARY}" -test.run "${SOAK_TEST}" -test.v -test.timeout "${DQB_SOAK_TEST_TIMEOUT:-60m}"
  echo "[orchestrate] soak done"
  exit 0
fi

# DQB_WRITE_SOAK=1: run the long-lived write soak instead of the matrix
# benchmark. DQB_WRITE_SOAK_ENGINE selects the trace (default), stream or measure soak.
# It writes write-soak-<label>.json under the report dir.
if [[ "${DQB_WRITE_SOAK:-0}" == "1" ]]; then
  WRITE_SOAK_ENGINE="${DQB_WRITE_SOAK_ENGINE:-trace}"
  case "${WRITE_SOAK_ENGINE}" in
    trace) WRITE_SOAK_TEST=TestTraceWriteSoak ;;
    stream) WRITE_SOAK_TEST=TestStreamWriteSoak ;;
    measure) WRITE_SOAK_TEST=TestMeasureWriteSoak ;;
    *) echo "[orchestrate] unsupported DQB_WRITE_SOAK_ENGINE=${WRITE_SOAK_ENGINE}" >&2; exit 1 ;;
  esac
  echo "[orchestrate] === write soak mode: running ${WRITE_SOAK_TEST} ==="
  DQB_ENGINE=trace \
    DQB_WRITE_SOAK_ENGINE="${WRITE_SOAK_ENGINE}" \
    DQB_REPORT_DIR="${REPORT_DIR}" \
    "${BINARY}" -test.run "${WRITE_SOAK_TEST}" -test.v -test.timeout "${DQB_SOAK_TEST_TIMEOUT:-60m}"
  echo "[orchestrate] write soak done"
  exit 0
fi

IFS=',' read -ra CARD_ARR <<< "${CARDINALITIES}"
IFS=',' read -ra SCEN_ARR <<< "${SCENARIOS}"
IFS=',' read -ra MODE_ARR <<< "${MODES}"

run_variant() {
  local card=$1
  local spans_per_trace=$2
  local span_dist=$3
  local selectivity=$4
  local trace_id_batch=$5
  local shard_num=$6
  local data_nodes=$7
  local span_bytes=$8
  for mode in "${MODE_ARR[@]}"; do
    for scenario in "${SCEN_ARR[@]}"; do
      local query_iterations="${DQB_QUERY_ITERATIONS:-50}"
      local warmup_iterations="${DQB_WARMUP_ITERATIONS:-3}"
      if [[ "${scenario}" == "qlb_t12" ]]; then
        case "${card}" in
          1024) query_iterations=100; warmup_iterations=5 ;;
          16384) query_iterations=20; warmup_iterations=3 ;;
          *) echo "T12 successful queries require cardinality 1024,16384" >&2; exit 2 ;;
        esac
      elif [[ "${scenario}" == "qlb_t17" ]]; then
        case "${card}" in
          1024) query_iterations=100; warmup_iterations=5 ;;
          32768) query_iterations=20; warmup_iterations=3 ;;
          *) echo "T17 successful queries require 1024 or 32768 rows" >&2; exit 2 ;;
        esac
      elif [[ "${scenario}" == "qlb_t16" ]]; then
        case "${card}" in
          1024) query_iterations=100; warmup_iterations=5 ;;
          32768) query_iterations=20; warmup_iterations=3 ;;
          *) echo "T16 successful queries require 1024 or 32768 rows" >&2; exit 2 ;;
        esac
      elif [[ "${scenario}" == "qlb_t15" ]]; then
        case "${card}" in
          1024) query_iterations=100; warmup_iterations=5 ;;
          8192) query_iterations=20; warmup_iterations=3 ;;
          *) echo "T15 successful queries require 1024 or 8192 rows" >&2; exit 2 ;;
        esac
      elif [[ "${scenario}" == "qlb_t07" || "${scenario}" == "qlb_t08" || "${scenario}" == "qlb_t10" || "${scenario}" == "qlb_t14" ]]; then
        case "${card}" in
          1024) query_iterations=100; warmup_iterations=5 ;;
          32768) query_iterations=20; warmup_iterations=3 ;;
          *) echo "T07/T08/T10/T14 successful queries require cardinality 1024,32768" >&2; exit 2 ;;
        esac
      fi
      echo "[orchestrate] === engine=${ENGINE} cardinality=${card} mode=${mode} scenario=${scenario} s=${spans_per_trace} dist=${span_dist} sel=${selectivity} k=${trace_id_batch} shard=${shard_num} nodes=${data_nodes} bytes=${span_bytes} ==="
      DQB_ENGINE="${ENGINE}" \
        DQB_MATRIX="${MATRIX}" \
        DQB_MODE="${mode}" \
        DQB_SCENARIO="${scenario}" \
        DQB_CARDINALITY="${card}" \
        DQB_SPANS_PER_TRACE="${spans_per_trace}" \
        DQB_SPAN_DIST="${span_dist}" \
        DQB_FILTER_SELECTIVITY="${selectivity}" \
        DQB_TRACE_ID_BATCH="${trace_id_batch}" \
        DQB_SHARD_NUM="${shard_num}" \
        DQB_DATA_NODES="${data_nodes}" \
        DQB_SPAN_BYTES="${span_bytes}" \
        DQB_QUERY_MEMORY_MIB="${DQB_QUERY_MEMORY_MIB:-256}" \
        DQB_QUERY_ITERATIONS="${query_iterations}" \
        DQB_WARMUP_ITERATIONS="${warmup_iterations}" \
        "${BINARY}" -test.run TestDistributedQueryBench -test.v
    done
  done
}

run_matrix_a() {
  for card in "${CARD_ARR[@]}"; do
    run_variant "${card}" "${DQB_SPANS_PER_TRACE:-20}" "${DQB_SPAN_DIST:-uniform}" "${DQB_FILTER_SELECTIVITY:-0.01}" "${DQB_TRACE_ID_BATCH:-1}" "${DQB_SHARD_NUM:-2}" "${DQB_DATA_NODES:-2}" "${DQB_SPAN_BYTES:-1024}"
  done
}

run_matrix_b() {
  local card="${DQB_MATRIX_B_CARDINALITY:-1000000}"
  run_variant "${card}" "5" "uniform" "0.01" "1" "2" "2" "${DQB_SPAN_BYTES:-1024}"
  run_variant "${card}" "20" "uniform" "0.01" "1" "2" "2" "${DQB_SPAN_BYTES:-1024}"
  run_variant "${card}" "100" "uniform" "0.01" "1" "2" "2" "${DQB_SPAN_BYTES:-1024}"
  run_variant "${card}" "20" "heavytail" "0.01" "1" "2" "2" "${DQB_SPAN_BYTES:-1024}"
  for selectivity in 0.001 0.01 0.1; do
    run_variant "${card}" "20" "uniform" "${selectivity}" "1" "2" "2" "${DQB_SPAN_BYTES:-1024}"
  done
  for trace_id_batch in 1 10 100; do
    run_variant "${card}" "20" "uniform" "0.01" "${trace_id_batch}" "2" "2" "${DQB_SPAN_BYTES:-1024}"
  done
  run_variant "${card}" "20" "uniform" "0.01" "1" "6" "2" "${DQB_SPAN_BYTES:-1024}"
  run_variant "${card}" "20" "uniform" "0.01" "1" "2" "4" "${DQB_SPAN_BYTES:-1024}"
}

if [[ "${ENGINE}" == "trace" ]]; then
  case "${MATRIX}" in
    A)
      run_matrix_a
      ;;
    B)
      run_matrix_b
      ;;
    both)
      run_matrix_a
      run_matrix_b
      ;;
    *)
      echo "unknown DQB_MATRIX=${MATRIX}" >&2
      exit 2
      ;;
  esac
else
  for card in "${CARD_ARR[@]}"; do
    run_variant "${card}" "${DQB_SPANS_PER_TRACE:-20}" "${DQB_SPAN_DIST:-uniform}" "${DQB_FILTER_SELECTIVITY:-0.01}" "${DQB_TRACE_ID_BATCH:-1}" "${DQB_SHARD_NUM:-2}" "${DQB_DATA_NODES:-2}" "${DQB_SPAN_BYTES:-1024}"
  done
fi

echo "[orchestrate] === merging shards ==="
DQB_ENGINE="${ENGINE}" DQB_MERGE=1 "${BINARY}" -test.run TestDistributedQueryBench -test.v

echo "[orchestrate] done"
