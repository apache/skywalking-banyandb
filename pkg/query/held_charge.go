// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for additional
// information regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package query

import "context"

// HeldCharge is memory already charged to a query for one piece of data, kept by the owner of that data. It moves with
// the data from a producer to a consumer, so the data stays accounted for while it waits in between. A nil HeldCharge
// holds nothing. It is not safe for concurrent use: only the current owner may call its methods.
type HeldCharge struct {
	lease BudgetLease
	size  uint64
}

// HoldCharge takes ownership of size bytes that the caller charged to the active query lease.
// It returns nil outside admitted query contexts, where nothing is charged.
func HoldCharge(ctx context.Context, size uint64) *HeldCharge {
	lease, ok := BudgetLeaseFromContext(ctx)
	if !ok || size == 0 {
		return nil
	}
	return &HeldCharge{lease: lease, size: size}
}

// Move hands the charge to a new owner. The receiver holds nothing afterwards, so its Release does nothing.
func (c *HeldCharge) Move() *HeldCharge {
	if c == nil || c.size == 0 {
		return nil
	}
	moved := &HeldCharge{lease: c.lease, size: c.size}
	c.size = 0
	return moved
}

// Join returns one charge for what this and the other charge hold. Both must belong to the same lease.
// The other holds nothing afterwards.
func (c *HeldCharge) Join(other *HeldCharge) *HeldCharge {
	moved := other.Move()
	if c == nil {
		return moved
	}
	if moved != nil {
		c.size += moved.size
	}
	return c
}

// Size returns the bytes that are still held.
func (c *HeldCharge) Size() uint64 {
	if c == nil {
		return 0
	}
	return c.size
}

// Release refunds what is still held.
func (c *HeldCharge) Release() {
	if c == nil || c.size == 0 {
		return
	}
	c.lease.Refund(c.size)
	c.size = 0
}

// Draw charges size bytes to the active query lease like Charge, but takes them from the held charge as far as it
// goes. The caller owns the bytes and refunds them with Refund. On an error nothing has changed.
func (c *HeldCharge) Draw(ctx context.Context, size uint64) error {
	var drawn uint64
	if c != nil && c.size > 0 {
		// Bytes of another lease cannot pay for this one.
		if lease, ok := BudgetLeaseFromContext(ctx); ok && lease == c.lease {
			drawn = min(size, c.size)
		}
	}
	if err := Charge(ctx, size-drawn); err != nil {
		return err
	}
	if drawn > 0 {
		c.size -= drawn
	}
	return nil
}
