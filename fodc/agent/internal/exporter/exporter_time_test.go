// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package exporter

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/fodc/agent/internal/flightrecorder"
	"github.com/apache/skywalking-banyandb/fodc/agent/internal/metrics"
)

func TestCollectKeepsTheTimeOfAStaleValue(t *testing.T) {
	fr := flightrecorder.NewFlightRecorder(1 << 20)
	require.NoError(t, fr.Update([]metrics.RawMetric{{Name: "fresh"}, {Name: "stale"}}))
	ds := fr.GetDatasources()[0]
	require.NoError(t, ds.UpdateBatch([]metrics.RawMetric{{Name: "fresh", Value: 10}, {Name: "stale", Value: 10}}, 10))
	require.NoError(t, ds.UpdateBatch([]metrics.RawMetric{{Name: "fresh", Value: 20}}, 20))

	ch := make(chan prometheus.Metric, 2)
	NewDatasourceCollector(fr).Collect(ch)
	close(ch)
	got := map[float64]int64{}
	for metric := range ch {
		var out dto.Metric
		require.NoError(t, metric.Write(&out))
		got[out.GetGauge().GetValue()] = out.GetTimestampMs()
	}
	require.Equal(t, map[float64]int64{10: 10_000, 20: 20_000}, got)
}
