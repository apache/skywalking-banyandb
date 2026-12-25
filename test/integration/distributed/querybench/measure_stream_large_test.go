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

package querybench

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
)

// measureLargeEntities is how many series the scan merges, as many as the comparison has from 100,000 data points. A data node
// keeps a block of every series it merges, so the memory follows this number and not the number of data points.
const measureLargeEntities = 1000

// TestMeasureStreamLarge is the memory gate of the streamed measure query, with the gates of TestTraceStreamLarge.
func TestMeasureStreamLarge(t *testing.T) {
	runStreamLargeReport(t, engineMeasure, runMeasureStreamLarge)
}

func runMeasureStreamLarge(t *testing.T, dir, api string, repeat int, report *streamLargeReport) streamLargeSample {
	logDir := filepath.Join(dir, "logs", fmt.Sprintf("large-measure-%s-%d", api, repeat))
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := startStreamCompareCluster(t, logDir, measureCompareModel)
	defer cluster.stop()
	base := time.Unix(0, report.BaseNanos)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()
	written := time.Now()
	pointsEach := report.Spans / measureLargeEntities
	client := measurev1.NewMeasureServiceClient(cluster.conn)
	if err := cluster.writeSlices(ctx, measureLargeEntities, pointsEach, func(ctx context.Context, first, end int) error {
		return writeEntityRange(ctx, client, first, end, pointsEach, base)
	}); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s/%d: wrote %d data points in %s", api, repeat, report.Spans, time.Since(written).Round(time.Second))
	full := measureCompareCases(measureLargeEntities, pointsEach, base, nil)[1]
	scan := func(mode string) func() (streamCompareCall, error) {
		return func() (streamCompareCall, error) {
			got, call, err := callMeasure(ctx, client, full.query, mode)
			call.got.spans, call.match = got.rows, got == full.want
			return call, err
		}
	}
	return cluster.largeSample(ctx, t, api, repeat, scan(modeStreaming), scan(modeUnary))
}
