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

package data

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// activeRecordStateBytes is the budget charged for one slot of active-record storage. It deliberately exceeds the real
// per-entry cost of the table (key, value, control byte and load-factor slack) so a reservation always covers it.
const activeRecordStateBytes = 128

// FragmentValidatorConfig configures a FragmentValidator.
type FragmentValidatorConfig struct {
	// MaxActiveRecords is the number of records that may be unfinished at once. It must be positive.
	MaxActiveRecords int
	// MaxDataBytes is the largest accepted data length of one fragment. It must be positive.
	MaxDataBytes int
}

type activeRecord struct {
	next uint64
	kind RecordKind
}

// FragmentValidator checks one incoming stream of fragments. Its state is the highest started record ID plus at
// most MaxActiveRecords unfinished records; finished IDs are not retained, because a record ID must be larger than
// every ID started before it. The first error poisons the validator and releases its state. It is not safe for
// concurrent use.
//
// Rule: every byte of retained storage is reserved before it is allocated and stays reserved until the storage itself
// is released. The table grows only through reserveSlot (charge first, then insert) and is dropped only through
// resetStorage (replace the table, then refund everything); completing a record never refunds on its own.
type FragmentValidator struct {
	err       error
	lease     query.BudgetLease
	active    map[uint64]activeRecord
	highest   uint64
	maxActive int
	maxData   int
	charged   uint64
	slots     int
}

// NewFragmentValidator returns a validator whose active-record state is charged to the query lease in ctx, if any.
func NewFragmentValidator(ctx context.Context, cfg FragmentValidatorConfig) (*FragmentValidator, error) {
	if cfg.MaxActiveRecords <= 0 || cfg.MaxDataBytes <= 0 {
		return nil, errors.New("active record and data limits must be positive")
	}
	v := &FragmentValidator{
		active:    make(map[uint64]activeRecord),
		maxActive: cfg.MaxActiveRecords,
		maxData:   cfg.MaxDataBytes,
	}
	if lease, ok := query.BudgetLeaseFromContext(ctx); ok {
		v.lease = lease
	}
	return v, nil
}

// ActiveRecords returns the number of unfinished records.
func (v *FragmentValidator) ActiveRecords() int { return len(v.active) }

// Accept validates one fragment and reports whether it completed its record.
func (v *FragmentValidator) Accept(ctx context.Context, f RecordFragment) (bool, error) {
	if v.err != nil {
		return false, v.err
	}
	if err := ctx.Err(); err != nil {
		return false, v.fail(err)
	}
	done, err := v.accept(f)
	if err != nil {
		return false, v.fail(err)
	}
	return done, nil
}

func (v *FragmentValidator) fail(err error) error {
	v.err = err
	v.Close()
	return err
}

func (v *FragmentValidator) accept(f RecordFragment) (bool, error) {
	if f.RecordID == 0 {
		return false, fmt.Errorf("%w: zero record id", ErrInvalidFragment)
	}
	if !f.Kind.Valid() {
		return false, ErrFragmentUnknownKind
	}
	if len(f.Data) > v.maxData {
		return false, fmt.Errorf("%w: %d data bytes exceed the %d limit", ErrInvalidFragment, len(f.Data), v.maxData)
	}
	if uint64(len(f.Data)) > math.MaxUint64-f.ByteOffset {
		return false, ErrFragmentOverflow
	}
	if !f.IsLast && len(f.Data) == 0 {
		return false, fmt.Errorf("%w: empty nonfinal fragment", ErrInvalidFragment)
	}
	if !f.IsLast && f.TotalBytes != 0 {
		return false, fmt.Errorf("%w: total_bytes on a nonfinal fragment", ErrInvalidFragment)
	}
	rec, started := v.active[f.RecordID]
	if !started {
		if f.RecordID <= v.highest {
			return false, fmt.Errorf("%w: %d", ErrRecordIDReused, f.RecordID)
		}
		if f.ByteOffset != 0 {
			return false, fmt.Errorf("%w: record %d starts at offset %d", ErrFragmentGap, f.RecordID, f.ByteOffset)
		}
		if len(v.active) >= v.maxActive {
			return false, fmt.Errorf("%w: %d", ErrActiveRecordLimit, v.maxActive)
		}
		if err := v.reserveSlot(); err != nil {
			return false, err
		}
		v.highest = f.RecordID
		rec = activeRecord{kind: f.Kind}
	}
	if rec.kind != f.Kind {
		return false, fmt.Errorf("%w: record %d", ErrFragmentKindChanged, f.RecordID)
	}
	switch {
	case f.ByteOffset > rec.next:
		return false, fmt.Errorf("%w: record %d expected %d, got %d", ErrFragmentGap, f.RecordID, rec.next, f.ByteOffset)
	case f.ByteOffset < rec.next:
		return false, fmt.Errorf("%w: record %d expected %d, got %d", ErrFragmentOverlap, f.RecordID, rec.next, f.ByteOffset)
	}
	end := f.ByteOffset + uint64(len(f.Data))
	if f.IsLast {
		if f.TotalBytes != end {
			return false, fmt.Errorf("%w: record %d total %d, want %d", ErrFragmentTotalMismatch, f.RecordID, f.TotalBytes, end)
		}
		delete(v.active, f.RecordID)
		if len(v.active) == 0 {
			// delete keeps the grown table; drop it once no record is active so storage and reservation end together.
			v.resetStorage()
		}
		return true, nil
	}
	rec.next = end
	v.active[f.RecordID] = rec
	return false, nil
}

// reserveSlot makes sure the table has a reserved slot for one more active record, charging before the table can grow.
func (v *FragmentValidator) reserveSlot() error {
	if v.lease == nil || len(v.active) < v.slots {
		return nil
	}
	next := min(max(2*v.slots, 1), v.maxActive)
	extra := uint64(next-v.slots) * activeRecordStateBytes
	if err := v.lease.Charge(extra); err != nil {
		return fmt.Errorf("reserve record state: %w", err)
	}
	v.charged += extra
	v.slots = next
	return nil
}

// resetStorage replaces the table and only then returns its whole reservation.
func (v *FragmentValidator) resetStorage() {
	v.active = make(map[uint64]activeRecord)
	if v.lease != nil {
		v.lease.Refund(v.charged)
	}
	v.charged = 0
	v.slots = 0
}

// Finish reports ErrUnfinishedRecord if any record is still active at the end of the stream.
func (v *FragmentValidator) Finish() error {
	if v.err != nil {
		return v.err
	}
	if len(v.active) > 0 {
		return v.fail(fmt.Errorf("%w: %d record(s)", ErrUnfinishedRecord, len(v.active)))
	}
	return nil
}

// Close drops all active state and returns its reservation. It is idempotent.
func (v *FragmentValidator) Close() {
	v.resetStorage()
}

// SegmentSink consumes decoded record bytes incrementally; it must not need the whole record.
type SegmentSink interface {
	// WriteSegment receives the next bytes of a record. p is valid only during the call.
	WriteSegment(ctx context.Context, recordID uint64, kind RecordKind, offset uint64, p []byte) error
	// EndRecord reports that the record is complete with total encoded bytes.
	EndRecord(ctx context.Context, recordID uint64, kind RecordKind, total uint64) error
}

// FragmentReceiver decodes envelopes, validates the stream and forwards byte segments to a sink without
// reassembling records.
type FragmentReceiver struct {
	validator *FragmentValidator
	sink      SegmentSink
}

// NewFragmentReceiver returns a receiver for one incoming stream.
func NewFragmentReceiver(ctx context.Context, cfg FragmentValidatorConfig, sink SegmentSink) (*FragmentReceiver, error) {
	validator, err := NewFragmentValidator(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &FragmentReceiver{validator: validator, sink: sink}, nil
}

// Receive handles one encoded envelope. The envelope bytes need not outlive the call.
func (r *FragmentReceiver) Receive(ctx context.Context, envelope []byte) error {
	f, err := UnmarshalRecordFragment(envelope)
	if err != nil {
		return r.validator.fail(err)
	}
	done, err := r.validator.Accept(ctx, f)
	if err != nil {
		return err
	}
	if len(f.Data) > 0 {
		if err := r.sink.WriteSegment(ctx, f.RecordID, f.Kind, f.ByteOffset, f.Data); err != nil {
			return r.validator.fail(err)
		}
	}
	if done {
		if err := r.sink.EndRecord(ctx, f.RecordID, f.Kind, f.TotalBytes); err != nil {
			return r.validator.fail(err)
		}
	}
	return nil
}

// Finish fails if a record is unfinished at the end of the stream.
func (r *FragmentReceiver) Finish() error { return r.validator.Finish() }

// Close releases the receiver's reservations.
func (r *FragmentReceiver) Close() { r.validator.Close() }
