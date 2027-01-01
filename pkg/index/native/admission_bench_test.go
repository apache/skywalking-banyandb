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

package native

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// BenchmarkSeriesAdmission writes series documents as 15 concurrent write batches do: small batches of new series, as when
// many series are created at once, and batches of series that all exist.
func BenchmarkSeriesAdmission(b *testing.B) {
	const writers = 15
	for _, bench := range []struct {
		name            string
		batches, series int
		existing        bool
		mode            BatchMode
	}{
		{name: "new series, insert if absent", batches: 6000, series: 30, mode: BatchInsertIfAbsent},
		{name: "existing series, upsert", batches: 1500, series: 300, existing: true, mode: BatchUpsert},
		{name: "existing series, insert if absent", batches: 1500, series: 300, existing: true, mode: BatchInsertIfAbsent},
	} {
		b.Run(bench.name, func(b *testing.B) {
			for range b.N {
				owner, err := NewOwner(OwnerOptions{
					Path: b.TempDir(), Lease: testLease{}, PersistInterval: time.Second,
					PresenceCacheBytes: 32 << 20, IdentifierDocValues: true,
				})
				require.NoError(b, err)
				document := func(n int) Document {
					return Document{Identifier: fmt.Appendf(nil, "endpoint_resp_time/service-%05d.team-%03d.1/GET:/api/v1/orders/op%d", n%10000, n%400, n/10000)}
				}
				const known = 10000
				for start := 0; start < known; start += 1000 {
					batch := Batch{Mode: BatchInsertIfAbsent}
					for n := start; n < start+1000; n++ {
						batch.Documents = append(batch.Documents, document(n))
					}
					require.NoError(b, owner.Batch(context.Background(), batch))
				}
				var next atomic.Int64
				var mu sync.Mutex
				var took []time.Duration
				var wg sync.WaitGroup
				start := time.Now()
				for range writers {
					wg.Go(func() {
						for {
							number := int(next.Add(1)) - 1
							if number >= bench.batches {
								return
							}
							batch := Batch{Mode: bench.mode}
							for n := range bench.series {
								if bench.existing {
									batch.Documents = append(batch.Documents, document((number*bench.series+n*7)%known))
								} else {
									batch.Documents = append(batch.Documents, document(known+number*bench.series+n))
								}
							}
							began := time.Now()
							batchErr := owner.Batch(context.Background(), batch)
							elapsed := time.Since(began)
							mu.Lock()
							if batchErr != nil {
								b.Error(batchErr)
							}
							took = append(took, elapsed)
							mu.Unlock()
						}
					})
				}
				wg.Wait()
				total := time.Since(start)
				slices.Sort(took)
				b.ReportMetric(total.Seconds(), "total-s")
				b.ReportMetric(float64(took[len(took)/2].Microseconds())/1000, "median-ms")
				b.ReportMetric(float64(took[len(took)*99/100].Microseconds())/1000, "p99-ms")
				b.ReportMetric(float64(took[len(took)-1].Microseconds())/1000, "max-ms")
				require.NoError(b, owner.Close())
			}
		})
	}
}
