// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package trace

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pkgbytes "github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

const (
	pooledIDEntries = 1 << 20
	pooledBytes     = 8 << 20
	// sliceHeaderBytes is what an entry of an array of byte slices takes.
	sliceHeaderBytes = 24
)

// peakLease remembers the most it held.
type peakLease struct {
	countingLease
	peak uint64
}

func (l *peakLease) Charge(bytes uint64) error {
	err := l.countingLease.Charge(bytes)
	l.peak = max(l.peak, l.used)
	return err
}

func (l *peakLease) Owner() any { return l }

// unreservedReader records the reads into a buffer that is larger than everything the lease holds.
type unreservedReader struct {
	fs.Reader
	lease      *countingLease
	unreserved *[]string
	reads      *int
	name       string
}

func (r unreservedReader) Read(offset int64, buffer []byte) (int, error) {
	*r.reads++
	if uint64(cap(buffer)) > r.lease.Used() {
		*r.unreserved = append(*r.unreserved, fmt.Sprintf("%s: a buffer of %d bytes with %d reserved", r.name, cap(buffer), r.lease.Used()))
	}
	return r.Reader.Read(offset, buffer)
}

// seedPools leaves in the pools a block is read through what an earlier, larger query may have left there, and returns the
// array of span IDs among it.
func seedPools() [][]byte {
	// Two collections empty the buffer pools.
	runtime.GC()
	runtime.GC()
	for pooled := spanIDBytesPool.Get(); pooled != nil; pooled = spanIDBytesPool.Get() {
		spanIDBytesPool.Discard(pooled)
	}
	backing := make([][]byte, pooledIDEntries)
	backing[0] = []byte("not used yet")
	oversized := backing[:0]
	spanIDBytesPool.Put(&oversized)
	bigValuePool.Release(&pkgbytes.Buffer{Buf: make([]byte, 0, pooledBytes)})
	return backing
}

// Whatever a block is decoded through from a pool is memory the decode holds, however small the block is. So every buffer
// the storage reads into, and any array of span IDs a decode takes, is reserved or is not taken, whatever the block looks
// like and whether it has a requested span.
func TestQualificationReservesEverythingADecodeBorrows(t *testing.T) {
	random := rand.New(rand.NewSource(14662)) //nolint:gosec // a reproducible sequence
	for _, rows := range []int{1, 10, 1000} {
		for _, distinct := range []bool{false, true} {
			for _, requested := range []string{"span-0000", "missing"} {
				t.Run(fmt.Sprintf("rows=%d/distinct=%t/%s", rows, distinct, requested), func(t *testing.T) {
					defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
					lease := &peakLease{countingLease: countingLease{limit: 1 << 30}}
					var unreserved []string
					var reads int
					open := qualificationView(t, func(at time.Time) *partWrapper {
						data := &traces{}
						for row := range rows {
							// Distinct values are stored plain, equal ones as a dictionary.
							value := []byte("value")
							if distinct {
								value = []byte(fmt.Sprintf("value-%04d-%d", row, random.Int63()))
							}
							appendSpan(data, "big", fmt.Sprintf("span-%04d", row), at, strTagColumn(value),
								&tagValue{tag: "duration", valueType: pbv1.ValueTypeInt64, value: convert.Int64ToBytes(int64(row))})
						}
						wrapper := viewOf(data)
						watch := func(reader fs.Reader, name string) fs.Reader {
							return unreservedReader{Reader: reader, lease: &lease.countingLease, unreserved: &unreserved, reads: &reads, name: name}
						}
						wrapper.p.spans = watch(wrapper.p.spans, "spans")
						for _, column := range []string{"strTag", "duration"} {
							wrapper.p.tagMetadata[column] = watch(wrapper.p.tagMetadata[column], column+" metadata")
							wrapper.p.tags[column] = watch(wrapper.p.tags[column], column+" values")
						}
						return wrapper
					})
					ctx := query.WithBudgetLease(context.Background(), lease)
					source, release := open(ctx)
					defer release()
					next := qualification(t, source, []string{requested}, []string{"strTag", "duration", "absent"})

					defer debug.SetGCPercent(debug.SetGCPercent(-1))
					var pooled [][]byte
					decodes := countDecodes(t, func() { pooled = seedPools() })
					_, found, err := next(ctx)
					require.NoError(t, err)
					require.Equal(t, requested != "missing", found)
					require.Equal(t, 1, *decodes)
					require.Positive(t, reads)
					require.Empty(t, unreserved)
					// A decode clears the entries it used, so a cleared entry tells that the pooled array was part of it.
					if pooled[0] == nil {
						require.GreaterOrEqual(t, lease.peak, uint64(pooledIDEntries*sliceHeaderBytes), "the pooled span-ID array is not reserved")
					}
				})
			}
		}
	}
}
