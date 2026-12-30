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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/pkg/index"
	idxmetrics "github.com/apache/skywalking-banyandb/pkg/index/metrics"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
)

func TestElementIndexErrorsMetric(t *testing.T) {
	const name = "banyandb_test_inverted_index_total_errors"
	reg := prometheus.NewRegistry()
	factory := services.NewFactory(prom.NewProvider(meter.NewHierarchicalScope("banyandb", "_").SubScope("test"), reg), nil, nil)
	metrics := idxmetrics.NewMetrics(factory, "seg")
	// The shards of a segment report under the same label values.
	labels := []string{"20261227"}
	openShard := func() *elementIndex {
		root := t.TempDir()
		ei, err := newElementIndex(context.Background(), root, 1, metrics, labels, newTestRootLease(t, root))
		require.NoError(t, err)
		return ei
	}
	broken, healthy := openShard(), openShard()
	defer func() {
		require.NoError(t, healthy.Close())
		require.ErrorIs(t, broken.Close(), native.ErrPersistenceFailed)
	}()
	errorsTotal := func() float64 {
		families, err := reg.Gather()
		require.NoError(t, err)
		for _, family := range families {
			if family.GetName() == name {
				return family.GetMetric()[0].GetGauge().GetValue()
			}
		}
		return -1
	}
	require.Zero(t, errorsTotal(), "a healthy index exports the series at 0")

	require.NoError(t, os.RemoveAll(broken.location))
	require.NoError(t, os.WriteFile(broken.location, nil, 0o600))
	doc := func(id uint64) index.Documents {
		return index.Documents{{DocID: id, Timestamp: 100, Fields: []index.Field{index.NewStringField(index.FieldKey{IndexRuleID: 1, SeriesID: 2}, "v")}}}
	}
	require.NoError(t, broken.Write(doc(1)))
	require.Eventually(t, func() bool { return errorsTotal() == 1 }, 5*time.Second, 20*time.Millisecond,
		"a healthy shard must not hide the failed persist of another shard")
	require.ErrorIs(t, broken.Write(doc(2)), native.ErrPersistenceFailed)
	require.Equal(t, 2.0, errorsTotal())
	require.Equal(t, 2.0, errorsTotal(), "a failure is reported once")
}
