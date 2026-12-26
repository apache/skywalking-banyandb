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

package stream

import (
	"context"
	"errors"

	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

const timestampPayloadCacheBytes = 8 << 20

// Entries are ordered least to most recently used. Both bytes and entry count
// are fixed bounds, independent of the number of merge heads or returned rows.
type timestampPayloadCache struct {
	entries [8]timestampCachedPayload
	bytes   uint64
	size    int
}

type timestampCachedPayload struct {
	head *blockCursor
	held heldCursor
}

func (v *orderedTSVecScan) evictTimestampPayload(exclude *blockCursor) bool {
	for i := 0; i < v.payloadCache.size; i++ {
		if v.payloadCache.entries[i].head != exclude {
			v.removeTimestampPayload(i)
			return true
		}
	}
	return false
}

func (v *orderedTSVecScan) removeTimestampPayload(i int) {
	cache := &v.payloadCache
	entry := cache.entries[i]
	cache.bytes -= entry.head.bm.uncompressedSizeBytes
	releaseHeldBlock(entry.held, v.lease, v.mem)
	copy(cache.entries[i:], cache.entries[i+1:cache.size])
	cache.size--
	cache.entries[cache.size] = timestampCachedPayload{}
	if v.payloadHead == entry.head {
		v.payloadHead, v.payload = nil, heldCursor{}
	}
}

func (v *orderedTSVecScan) retryTimestampReservation(exclude *blockCursor, reserve func() error) error {
	for {
		err := reserve()
		if err == nil || (!errors.Is(err, protector.ErrQueryResourceExhausted) && !errors.Is(err, vectorized.ErrMemoryBudgetExceeded)) {
			return err
		}
		if !v.evictTimestampPayload(exclude) {
			return err
		}
	}
}

func (v *orderedTSVecScan) timestampPayload(ctx context.Context, source *blockCursor) (heldCursor, bool, error) {
	cache := &v.payloadCache
	for i := 0; i < cache.size; i++ {
		entry := cache.entries[i]
		if entry.head == source {
			copy(cache.entries[i:], cache.entries[i+1:cache.size])
			cache.entries[cache.size-1] = entry
			v.payloadHead, v.payload = source, entry.held
			return entry.held, true, nil
		}
	}
	size := source.bm.uncompressedSizeBytes
	for cache.size > 0 && (cache.size == len(cache.entries) || cache.bytes+size > timestampPayloadCacheBytes) {
		v.removeTimestampPayload(0)
	}
	bs := blockScanResult{p: source.p, bm: source.bm, qo: v.ts.qo}
	bs.qo.elementFilter = source.elementFilter
	var loaded heldCursor
	err := v.retryTimestampReservation(nil, func() error {
		var loadErr error
		loaded, loadErr = loadHeldBlock(ctx, &bs, v.sm.indexSchema.Load().(indexSchema), v.tmpBlock, v.lease, v.mem, &v.budgetEngaged, true)
		return loadErr
	})
	if err != nil || loaded.bc == nil || size > timestampPayloadCacheBytes {
		return loaded, false, err
	}
	cache.entries[cache.size] = timestampCachedPayload{head: source, held: loaded}
	cache.size++
	cache.bytes += size
	v.payloadHead, v.payload = source, loaded
	return loaded, true, nil
}
