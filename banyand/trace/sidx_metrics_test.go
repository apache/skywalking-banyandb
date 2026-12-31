// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package trace

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const sidxMetricPrefix = "banyandb_trace_sidx_"

// TestSidxMetricsFollowTheTableLifecycle opens a real tsTable whose metrics come from a Prometheus
// registry, writes through the sidx it creates, and checks the series appear under the trace sidx
// scope with seg, shard and index labels, stay apart from the tst scope, and go away on Close.
func TestSidxMetricsFollowTheTableLifecycle(t *testing.T) {
	r := newPromRegistry()
	pos := common.Position{Database: "g", Segment: "seg-1", Shard: "0"}
	m := (&supplier{omr: r}).newMetrics(pos).(*metrics)

	tmpPath, deferFn := test.Space(require.New(t))
	defer deferFn()
	tabDir := filepath.Join(tmpPath, "tab")
	fileSystem := fs.NewLocalFileSystem()
	fileSystem.MkdirPanicIfExist(tabDir, 0o755)
	tst, err := newTSTable(fileSystem, tabDir, pos, logger.GetLogger("test"), timestamp.TimeRange{},
		option{mergePolicy: newDefaultMergePolicy(), protector: protector.Nop{}}, m)
	require.NoError(t, err)
	closed := false
	defer func() {
		if !closed {
			_ = tst.Close()
		}
	}()

	instance := tst.mustGetOrCreateSidx("trace_id")
	require.Equal(t, map[string]float64{"seg-1/0": 0}, r.series(t, sidxMetricPrefix+"mem_parts"), "a healthy idle sidx exports its series at zero")

	mp, convErr := instance.ConvertToMemPart([]sidx.WriteRequest{
		{SeriesID: 1, Key: 1, Data: []byte("a"), Tags: []sidx.Tag{{Name: "t", Value: []byte("v"), ValueType: pbv1.ValueTypeStr}}},
		{SeriesID: 1, Key: 2, Data: []byte("b"), Tags: []sidx.Tag{{Name: "t", Value: []byte("v"), ValueType: pbv1.ValueTypeStr}}},
	}, 1, nil, nil)
	require.NoError(t, convErr)
	instance.IntroduceMemPart(1, mp)
	require.Equal(t, map[string]float64{"seg-1/0": 2}, r.series(t, sidxMetricPrefix+"elements_written_total"))
	require.Equal(t, map[string]float64{"seg-1/0": 1}, r.series(t, sidxMetricPrefix+"mem_parts"))
	require.Equal(t, map[string]float64{"seg-1/0": 2}, r.series(t, sidxMetricPrefix+"mem_elements"))
	// The tsTable's own part gauges are a different scope and are untouched by sidx events.
	require.Empty(t, r.series(t, "banyandb_trace_tst_sidx_mem_parts"))

	require.NoError(t, tst.Close())
	closed = true
	require.Empty(t, r.series(t, sidxMetricPrefix+"mem_parts"), "closing the table removes its sidx series")
	require.Empty(t, r.series(t, sidxMetricPrefix+"elements_written_total"))
}

// TestSidxMetricsAreAbsentWithoutAMetricsRegistry keeps tables built without metrics (tools, tests) working.
func TestSidxMetricsAreAbsentWithoutAMetricsRegistry(t *testing.T) {
	tmpPath, deferFn := test.Space(require.New(t))
	defer deferFn()
	tabDir := filepath.Join(tmpPath, "tab")
	fileSystem := fs.NewLocalFileSystem()
	fileSystem.MkdirPanicIfExist(tabDir, 0o755)
	tst, err := newTSTable(fileSystem, tabDir, common.Position{}, logger.GetLogger("test"), timestamp.TimeRange{},
		option{mergePolicy: newDefaultMergePolicy(), protector: protector.Nop{}}, nil)
	require.NoError(t, err)
	require.NotNil(t, tst.mustGetOrCreateSidx("trace_id"))
	require.NoError(t, tst.Close())
}
