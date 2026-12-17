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

package query

import "context"

// This file is the policy for how much a streamed query holds at once.
//
// A streamed query works in batches: the traces of a window and the metadata of their blocks, a group of decoded traces, the
// rows of a chunk, and the chunks the liaison receives ahead. Each of them is sized in bytes, anew for every batch, as the
// smallest of
//
//   - a bound of its own, below. A batch does not get better by being larger than that, so an idle node does not fill up.
//   - a quarter of what the query may still take, which is its lease less what it holds. The lease comes from the memory
//     protector. As no batch takes more than a quarter of the rest, they fit the lease together.
//   - a quarter of the query's part of the memory the node has left, so batches shrink under memory pressure, also that of
//     other work, and grow again when it is over.
//
// The chunks the liaison receives ahead are optional, so they follow their own rule: together with everything else they stay
// within half of the lease, and one of them within the same quarter of the memory the node has left (see MayReceiveAhead).
//
// A batch has at least one whole trace. A trace that does not fit fails the query with RESOURCE_EXHAUSTED. What a batch holds
// is charged to the lease until it is given up.
const (
	// TraceWindowBytes bounds the block metadata of the traces that are looked up together.
	TraceWindowBytes uint64 = 2 << 20
	// ScatteredTraceWindowBytes bounds it when each primary block has only a few of the traces, so that more traces share
	// the read of one.
	ScatteredTraceWindowBytes uint64 = 8 << 20
	// DecodeGroupBytes bounds the traces that are decoded together.
	DecodeGroupBytes uint64 = 512 << 10
	// ScanChunkRowBytes bounds the decoded rows that wait for their chunk to fill up on a data node.
	ScanChunkRowBytes uint64 = 4 << 20

	// DecodedSpanBytes and DecodedTagBytes estimate the headers and objects a decoded trace needs for each span, and for each
	// tag value, on top of their content.
	DecodedSpanBytes = 48
	DecodedTagBytes  = 96

	// batchShare is the part of what is left that one batch may take.
	batchShare = 4
	// receiveShare is how often the chunk of a node fits in a batch: its body, the decoded rows and one more received ahead.
	receiveShare = 4
	// minReceiveBytes keeps chunks from becoming a message for each row when a node sends small traces.
	minReceiveBytes = 4 << 10
)

// BatchBytes returns how many bytes the next batch may hold, at most bound and at least one. Without a lease it is bound.
func BatchBytes(ctx context.Context, bound uint64) uint64 {
	lease, ok := BudgetLeaseFromContext(ctx)
	if !ok {
		return bound
	}
	free := leaseFree(lease)
	if node, limited := lease.(interface{ Headroom() uint64 }); limited {
		free = min(free, node.Headroom())
	}
	return max(min(bound, free/batchShare), 1)
}

// ReceiveChunkBytes returns the chunk size to ask each of the nodes of a scan for. The chunks of all nodes are in memory at
// the same time. bound is the size asked for with enough memory.
func ReceiveChunkBytes(ctx context.Context, bound uint64, nodes int) uint64 {
	if _, ok := BudgetLeaseFromContext(ctx); !ok || bound == 0 || nodes == 0 {
		return bound
	}
	parts := receiveShare * uint64(nodes)
	return min(bound, max(BatchBytes(ctx, bound*parts)/parts, minReceiveBytes))
}

// MayReceiveAhead reports whether a chunk of size bytes may be received before its consumer asks for it. It may not under
// memory pressure, or when the query would hold more than half of its lease.
func MayReceiveAhead(ctx context.Context, size uint64) bool {
	lease, ok := BudgetLeaseFromContext(ctx)
	if !ok {
		return true
	}
	if node, limited := lease.(interface{ Headroom() uint64 }); limited && size > node.Headroom()/batchShare {
		return false
	}
	return lease.Used()+size <= lease.Limit()/2
}

// ReceivedAheadFits reports whether a query holds at most half of its lease, with what it has received ahead. Receivers that
// share a lease check it again after they charged, because each may have passed MayReceiveAhead before the others charged.
func ReceivedAheadFits(ctx context.Context) bool {
	lease, ok := BudgetLeaseFromContext(ctx)
	return !ok || lease.Used() <= lease.Limit()/2
}

// ChargeAvailable charges bytes as far as the lease has room for them and returns what it charged. It is for the part of a
// batch that only falls short when one trace alone takes the rest of the lease. It leaves a share of the rest, so what the
// query has to charge next does not fail for it.
func ChargeAvailable(ctx context.Context, bytes uint64) uint64 {
	lease, ok := BudgetLeaseFromContext(ctx)
	if !ok {
		return 0
	}
	free := leaseFree(lease)
	if bytes = min(bytes, free-free/batchShare); Charge(ctx, bytes) != nil {
		return 0
	}
	return bytes
}

func leaseFree(lease BudgetLease) uint64 {
	if limit, used := lease.Limit(), lease.Used(); limit > used {
		return limit - used
	}
	return 0
}
