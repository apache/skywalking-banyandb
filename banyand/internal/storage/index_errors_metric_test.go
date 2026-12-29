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

package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/observability/services"
	idxmetrics "github.com/apache/skywalking-banyandb/pkg/index/metrics"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
)

// errorsTotal returns the series index error count, and whether it is exported.
func errorsTotal(t *testing.T, reg *prometheus.Registry) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == "banyandb_test_inverted_index_total_errors" && len(family.GetMetric()) > 0 {
			return family.GetMetric()[0].GetGauge().GetValue(), true
		}
	}
	return 0, false
}

func TestSeriesIndexErrorsMetric(t *testing.T) {
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: "error"}))
	dir, fn := setUp(require.New(t))
	defer fn()
	reg := prometheus.NewRegistry()
	factory := services.NewFactory(prom.NewProvider(meter.NewHierarchicalScope("banyandb", "_").SubScope("test"), reg), nil, nil)
	// The index binds its metric labels when it opens, as a segment does.
	ctx := common.SetPosition(context.Background(), func(p common.Position) common.Position {
		p.Segment = "20261227"
		return p
	})
	si, err := newSeriesIndex(ctx, dir, 1, 0, idxmetrics.NewMetrics(factory, "seg"), &testRootLease{})
	require.NoError(t, err)
	defer func() { require.ErrorIs(t, si.Close(), native.ErrPersistenceFailed) }()

	value, exported := errorsTotal(t, reg)
	require.True(t, exported, "a healthy index must export the series at 0")
	require.Zero(t, value)

	indexPath := filepath.Join(dir, seriesIndexDirName)
	require.NoError(t, os.RemoveAll(indexPath))
	require.NoError(t, os.WriteFile(indexPath, []byte("not a directory"), 0o600))
	require.NoError(t, si.Insert(buildOneSeriesDoc(t, "before-the-fault")))
	require.Eventually(t, func() bool {
		value, _ = errorsTotal(t, reg)
		return value == 1
	}, 10*time.Second, 20*time.Millisecond, "a failed background persist must be counted without waiting for Close")

	require.ErrorIs(t, si.Insert(buildOneSeriesDoc(t, "after-the-fault")), native.ErrPersistenceFailed)
	value, _ = errorsTotal(t, reg)
	require.Equal(t, 2.0, value, "a refused write must be counted")
}

func TestSeriesIndexFailedOpenLeavesNoSeries(t *testing.T) {
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: "error"}))
	dir, fn := setUp(require.New(t))
	defer fn()
	reg := prometheus.NewRegistry()
	factory := services.NewFactory(prom.NewProvider(meter.NewHierarchicalScope("banyandb", "_").SubScope("test"), reg), nil, nil)
	metrics := idxmetrics.NewMetrics(factory, "seg")
	ctx := common.SetPosition(context.Background(), func(p common.Position) common.Position {
		p.Segment = "20261227"
		return p
	})
	revoked := &testRootLease{}
	require.NoError(t, revoked.Revoke())
	_, err := newSeriesIndex(ctx, dir, 1, 0, metrics, revoked)
	require.Error(t, err)
	_, exported := errorsTotal(t, reg)
	require.False(t, exported, "an index that never opened must not look healthy")

	si, err := newSeriesIndex(ctx, dir, 1, 0, metrics, &testRootLease{})
	require.NoError(t, err)
	_, exported = errorsTotal(t, reg)
	require.True(t, exported)
	require.NoError(t, si.Close())
	_, exported = errorsTotal(t, reg)
	require.False(t, exported, "a failed open must not keep the series after the last index closes")
}
