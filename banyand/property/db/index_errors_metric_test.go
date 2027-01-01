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

package db

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
)

type promRegistry struct {
	observability.MetricsRegistry
	reg *prometheus.Registry
}

func (r promRegistry) With(scope meter.Scope) observability.Factory {
	return services.NewFactory(prom.NewProvider(scope, r.reg), nil, nil)
}

// The schema registry opens the property store in this mode: nobody waits for
// durability, so the metric is the only trace of a failed background persist.
func TestAsyncPropertyIndexErrorsMetric(t *testing.T) {
	ctx := context.Background()
	location := t.TempDir()
	reg := prometheus.NewRegistry()
	opened, err := OpenDB(ctx, Config{
		Location: location, MetricsScopeName: "property_index_errors",
		Repair: RepairConfig{Location: filepath.Join(location, "repair")},
		Index:  IndexConfig{BatchWaitSec: 1},
	}, promRegistry{MetricsRegistry: observability.BypassRegistry, reg: reg}, fs.NewLocalFileSystem())
	require.NoError(t, err)
	db := opened.(*database)
	defer func() { _ = opened.Close() }()
	shard, err := db.loadShard(ctx, testPropertyGroup, 0)
	require.NoError(t, err)
	errorsTotal := func() float64 {
		families, gatherErr := reg.Gather()
		require.NoError(t, gatherErr)
		for _, family := range families {
			if family.GetName() == "banyandb_property_index_errors_inverted_index_total_errors" {
				return family.GetMetric()[0].GetGauge().GetValue()
			}
		}
		return -1
	}
	require.Zero(t, errorsTotal(), "a healthy index exports the series at 0")

	require.NoError(t, os.RemoveAll(shard.location))
	require.NoError(t, os.MkdirAll(filepath.Dir(shard.location), 0o700))
	require.NoError(t, os.WriteFile(shard.location, []byte("not a directory"), 0o600))
	first, second := generateProperty("first", time.Now().UnixNano(), 1), generateProperty("second", time.Now().UnixNano(), 1)
	require.NoError(t, opened.Update(ctx, 0, GetPropertyID(first), first))
	require.Eventually(t, func() bool { return errorsTotal() == 1 }, 10*time.Second, 20*time.Millisecond)
	require.ErrorIs(t, opened.Update(ctx, 0, GetPropertyID(second), second), native.ErrPersistenceFailed)
	require.Equal(t, 2.0, errorsTotal())
}
