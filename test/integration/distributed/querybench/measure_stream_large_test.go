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

	"github.com/onsi/gomega"
	"golang.org/x/sync/errgroup"

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	testmeasure "github.com/apache/skywalking-banyandb/pkg/test/measure"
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
	cluster := startStreamCompareCluster(t, logDir, compareModel{
		preload: testmeasure.PreloadSchema, kind: schema.KindMeasure, scan: "measureInternalQueryProcessor).Rev",
	})
	defer cluster.stop()
	base := time.Unix(0, report.BaseNanos)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()
	written := time.Now()
	pointsEach := report.Spans / measureLargeEntities
	if err := cluster.writeMeasureSlices(ctx, pointsEach, base); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s/%d: wrote %d data points in %s", api, repeat, report.Spans, time.Since(written).Round(time.Second))
	full := measureCompareCases(measureLargeEntities, pointsEach, base, nil)[1]
	client := measurev1.NewMeasureServiceClient(cluster.conn)
	scan := func(mode string) func() (streamCompareCall, error) {
		return func() (streamCompareCall, error) {
			got, call, err := callMeasure(ctx, client, full.query, mode)
			call.got.spans, call.match = got.rows, got == full.want
			return call, err
		}
	}
	return cluster.largeSample(ctx, t, api, repeat, scan(modeStreaming), scan(modeUnary))
}

// writeMeasureSlices writes the data points in slices and waits after every slice until the servers have stored it.
func (c *streamCompareCluster) writeMeasureSlices(ctx context.Context, pointsEach int, base time.Time) error {
	client := measurev1.NewMeasureServiceClient(c.conn)
	step := max(1, streamLargeSlice/pointsEach)
	for start := 0; start < measureLargeEntities; start += step {
		end := min(start+step, measureLargeEntities)
		perWriter := (end - start + defaultWriters - 1) / defaultWriters
		write := func() error {
			group, groupCtx := errgroup.WithContext(ctx)
			for first := start; first < end; first += perWriter {
				group.Go(func() error {
					return writeEntityRange(groupCtx, client, first, min(first+perWriter, end), pointsEach, base)
				})
			}
			return group.Wait()
		}
		if start == 0 {
			// The schema reaches the liaison a moment after it is healthy.
			gomega.Eventually(write, time.Minute, time.Second).Should(gomega.Succeed())
		} else if err := write(); err != nil {
			return fmt.Errorf("cannot write the entities %d to %d: %w", start, end, err)
		}
		if err := c.waitQuiet(3); err != nil {
			return err
		}
	}
	return nil
}
