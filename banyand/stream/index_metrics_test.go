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

package stream

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/pkg/index"
	idxmetrics "github.com/apache/skywalking-banyandb/pkg/index/metrics"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
)

func gaugeOrCounter(t *testing.T, reg *prometheus.Registry, name string) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name && len(family.GetMetric()) > 0 {
			metric := family.GetMetric()[0]
			if metric.GetGauge() != nil {
				return metric.GetGauge().GetValue(), true
			}
			return metric.GetCounter().GetValue(), true
		}
	}
	return 0, false
}

// TestElementIndexMetricsAreUpdatedByTheIndexItself opens two shards under one
// label set with the production Prometheus provider and checks that their shares
// add up, that nothing is collected on a timer, and that the series go when the
// last shard closes.
func TestElementIndexMetricsAreUpdatedByTheIndexItself(t *testing.T) {
	reg := prometheus.NewRegistry()
	factory := services.NewFactory(prom.NewProvider(meter.NewHierarchicalScope("banyandb", "_").SubScope("test"), reg), nil, nil)
	metrics := idxmetrics.NewMetrics(factory, "seg")
	labels := []string{"20261227"}
	open := func() *elementIndex {
		root := t.TempDir()
		ei, err := newElementIndex(context.Background(), root, 0, metrics, labels, newTestRootLease(t, root))
		require.NoError(t, err)
		return ei
	}
	first, second := open(), open()
	const (
		docs   = "banyandb_test_inverted_index_total_doc_count"
		errs   = "banyandb_test_inverted_index_total_errors"
		failed = "banyandb_test_native_merge_failed_total"
	)
	for _, name := range []string{docs, errs, failed, "banyandb_test_inverted_index_cur_on_disk_bytes", "banyandb_test_native_open_views"} {
		value, ok := gaugeOrCounter(t, reg, name)
		require.True(t, ok, "%s is exported as soon as the index is open", name)
		require.Zero(t, value, name)
	}

	write := func(ei *elementIndex, id uint64) {
		require.NoError(t, ei.Write(index.Documents{{
			DocID: id, Timestamp: 100,
			Fields: []index.Field{index.NewStringField(index.FieldKey{IndexRuleID: 1, SeriesID: 2}, "v")},
		}}))
	}
	write(first, 1)
	write(first, 2)
	write(second, 3)
	value, _ := gaugeOrCounter(t, reg, docs)
	require.Equal(t, 3.0, value, "the shards of a segment add up instead of overwriting each other")

	require.NoError(t, second.Close())
	value, _ = gaugeOrCounter(t, reg, docs)
	require.Equal(t, 2.0, value, "a closed shard takes only its own share back")
	require.NoError(t, first.Close())
	_, ok := gaugeOrCounter(t, reg, docs)
	require.False(t, ok, "the last shard out removes the series")
}

func TestElementIndexFailedOpenLeavesNoSeries(t *testing.T) {
	reg := prometheus.NewRegistry()
	factory := services.NewFactory(prom.NewProvider(meter.NewHierarchicalScope("banyandb", "_").SubScope("test"), reg), nil, nil)
	metrics := idxmetrics.NewMetrics(factory, "seg")
	labels := []string{"20261227"}
	const name = "banyandb_test_inverted_index_total_errors"
	root := t.TempDir()
	lease := newTestRootLease(t, root)
	location := filepath.Join(root, elementIndexFilename)
	require.NoError(t, os.WriteFile(location, []byte("not a directory"), 0o600))
	_, err := newElementIndex(context.Background(), root, 0, metrics, labels, lease)
	require.Error(t, err)
	_, exported := gaugeOrCounter(t, reg, name)
	require.False(t, exported, "an index that never opened must not look healthy")

	require.NoError(t, os.Remove(location))
	ei, err := newElementIndex(context.Background(), root, 0, metrics, labels, lease)
	require.NoError(t, err)
	require.NoError(t, ei.Close())
	_, exported = gaugeOrCounter(t, reg, name)
	require.False(t, exported, "a failed open must not keep the series after the last index closes")
}
