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
	"errors"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protowire"
)

// RecordKind selects the typed logical record or control event decoder for a fragmented record.
type RecordKind uint32

// The record kinds of the shared fragment envelope. Zero is deliberately invalid. Values are wire identifiers: never
// renumber them, only append. A kind names exactly one payload type, so a decoder never guesses it from the bytes.
// Public kinds carry public protobuf bytes; native kinds carry the data-node representation, which is never public
// protobuf. StreamProgress is never fragmented and has no kind.
const (
	// RecordKindControl is an oversized native schema or control event that has no dedicated kind.
	RecordKindControl RecordKind = 1
	// RecordKindTraceSpan is one public trace span record.
	RecordKindTraceSpan RecordKind = 2
	// RecordKindStreamElement is one public stream.v1.Element.
	RecordKindStreamElement RecordKind = 3
	// RecordKindMeasureDataPoint is one public measure.v1.DataPoint.
	RecordKindMeasureDataPoint RecordKind = 4
	// RecordKindNativeTraceSpan is one native trace span.
	RecordKindNativeTraceSpan RecordKind = 5
	// RecordKindNativeStreamElement is one native stream element.
	RecordKindNativeStreamElement RecordKind = 6
	// RecordKindNativeMeasureDataPoint is one native final measure data point.
	RecordKindNativeMeasureDataPoint RecordKind = 7
	// RecordKindNativeMeasurePartialAggregate is one native partial aggregate. It is reducer input and must never
	// reach a public client as a data point.
	RecordKindNativeMeasurePartialAggregate RecordKind = 8
	// RecordKindNativeExecutionDiagnostics is the query execution trace of a data node, not a trace model record.
	RecordKindNativeExecutionDiagnostics RecordKind = 9
	// RecordKindStreamHeader is one model.v1.StreamHeader.
	RecordKindStreamHeader RecordKind = 10
	// RecordKindBydbQLStreamHeader is one bydbql.v1.StreamQueryHeader.
	RecordKindBydbQLStreamHeader RecordKind = 11
	// RecordKindStreamTrailer is one model.v1.StreamTrailer, which model and BydbQL streams share.
	RecordKindStreamTrailer RecordKind = 12

	// recordKindEnd follows the last defined kind. Every kind must stay below 128 to encode in one byte.
	recordKindEnd RecordKind = 13
)

// Valid reports whether the kind is a known record kind.
func (k RecordKind) Valid() bool {
	return k >= RecordKindControl && k < recordKindEnd
}

// Fragment errors. Validation failures wrap one of these so callers can classify them with errors.Is.
var (
	// ErrInvalidFragment is the base error of a malformed fragment or envelope.
	ErrInvalidFragment = errors.New("invalid record fragment")
	// ErrFragmentUnknownKind reports a record kind that is not defined.
	ErrFragmentUnknownKind = fmt.Errorf("%w: unknown record kind", ErrInvalidFragment)
	// ErrFragmentOverflow reports a byte offset plus data length that overflows uint64.
	ErrFragmentOverflow = fmt.Errorf("%w: byte offset overflow", ErrInvalidFragment)
	// ErrFragmentGap reports a fragment that starts after the next expected offset.
	ErrFragmentGap = fmt.Errorf("%w: gap in byte offsets", ErrInvalidFragment)
	// ErrFragmentOverlap reports a fragment that starts before the next expected offset.
	ErrFragmentOverlap = fmt.Errorf("%w: overlapping byte offsets", ErrInvalidFragment)
	// ErrFragmentKindChanged reports a record whose kind changed between fragments.
	ErrFragmentKindChanged = fmt.Errorf("%w: record kind changed", ErrInvalidFragment)
	// ErrFragmentTotalMismatch reports a final fragment whose total_bytes is not offset plus data length.
	ErrFragmentTotalMismatch = fmt.Errorf("%w: total_bytes mismatch", ErrInvalidFragment)
	// ErrRecordIDReused reports a record ID that is not newer than every started record and is not active.
	// A duplicate final fragment and bytes after completion are reported this way too.
	ErrRecordIDReused = fmt.Errorf("%w: record id reused or already completed", ErrInvalidFragment)
	// ErrUnfinishedRecord reports a stream that ended with an unfinished record.
	ErrUnfinishedRecord = fmt.Errorf("%w: unfinished record at end of stream", ErrInvalidFragment)
	// ErrActiveRecordLimit reports that starting a record would exceed the active-record limit.
	ErrActiveRecordLimit = errors.New("active record limit reached")
	// ErrFragmentCeilingTooSmall reports a message ceiling that cannot carry a nonempty data fragment.
	ErrFragmentCeilingTooSmall = errors.New("message ceiling cannot carry a nonempty data fragment")
)

// Envelope field numbers. Every tag is one byte.
const (
	fragmentFieldRecordID   protowire.Number = 1
	fragmentFieldRecordKind protowire.Number = 2
	fragmentFieldByteOffset protowire.Number = 3
	fragmentFieldData       protowire.Number = 4
	fragmentFieldIsLast     protowire.Number = 5
	fragmentFieldTotalBytes protowire.Number = 6
)

// RecordFragment is one bounded piece of a logical record's already-encoded bytes.
// Fields use protobuf wire encoding: 1 record_id, 2 record_kind, 3 byte_offset, 4 data, 5 is_last and
// 6 total_bytes. Zero byte_offset and a false is_last are omitted; total_bytes is present exactly on the last fragment.
type RecordFragment struct {
	// Data aliases the buffer it was decoded from or will be encoded from.
	Data []byte
	// RecordID is nonzero and assigned monotonically on the sending hop when a record starts.
	RecordID uint64
	// ByteOffset is the offset of Data in the record's encoded bytes.
	ByteOffset uint64
	// TotalBytes is set on the last fragment and equals ByteOffset plus len(Data).
	TotalBytes uint64
	// Kind is fixed for the record.
	Kind RecordKind
	// IsLast ends the record. Nonterminal fragments are nonempty.
	IsLast bool
}

// EncodedSize returns the exact size of the encoded envelope, including Data.
func (f RecordFragment) EncodedSize() int {
	size := 1 + protowire.SizeVarint(f.RecordID) + 1 + protowire.SizeVarint(uint64(f.Kind))
	if f.ByteOffset != 0 {
		size += 1 + protowire.SizeVarint(f.ByteOffset)
	}
	if len(f.Data) > 0 {
		size += 1 + protowire.SizeBytes(len(f.Data))
	}
	if f.IsLast {
		size += 2 + 1 + protowire.SizeVarint(f.TotalBytes)
	}
	return size
}

// AppendEncoded appends the encoded envelope to dst.
func (f RecordFragment) AppendEncoded(dst []byte) ([]byte, error) {
	if f.RecordID == 0 {
		return dst, fmt.Errorf("%w: zero record id", ErrInvalidFragment)
	}
	if !f.Kind.Valid() {
		return dst, ErrFragmentUnknownKind
	}
	if !f.IsLast && f.TotalBytes != 0 {
		return dst, fmt.Errorf("%w: total_bytes on a nonfinal fragment", ErrInvalidFragment)
	}
	dst = protowire.AppendTag(dst, fragmentFieldRecordID, protowire.VarintType)
	dst = protowire.AppendVarint(dst, f.RecordID)
	dst = protowire.AppendTag(dst, fragmentFieldRecordKind, protowire.VarintType)
	dst = protowire.AppendVarint(dst, uint64(f.Kind))
	if f.ByteOffset != 0 {
		dst = protowire.AppendTag(dst, fragmentFieldByteOffset, protowire.VarintType)
		dst = protowire.AppendVarint(dst, f.ByteOffset)
	}
	if len(f.Data) > 0 {
		dst = protowire.AppendTag(dst, fragmentFieldData, protowire.BytesType)
		dst = protowire.AppendBytes(dst, f.Data)
	}
	if f.IsLast {
		dst = protowire.AppendTag(dst, fragmentFieldIsLast, protowire.VarintType)
		dst = protowire.AppendVarint(dst, 1)
		dst = protowire.AppendTag(dst, fragmentFieldTotalBytes, protowire.VarintType)
		dst = protowire.AppendVarint(dst, f.TotalBytes)
	}
	return dst, nil
}

// UnmarshalRecordFragment decodes one envelope strictly: duplicate or unknown fields, wrong wire types, truncated
// data, a zero id, an unknown kind, total_bytes on a nonfinal fragment, a final fragment without total_bytes and an
// empty nonfinal fragment are rejected. The returned Data aliases b.
func UnmarshalRecordFragment(b []byte) (RecordFragment, error) {
	var (
		f        RecordFragment
		seen     uint8
		hasTotal bool
	)
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return RecordFragment{}, fmt.Errorf("%w: bad tag: %w", ErrInvalidFragment, protowire.ParseError(n))
		}
		b = b[n:]
		if num < fragmentFieldRecordID || num > fragmentFieldTotalBytes {
			return RecordFragment{}, fmt.Errorf("%w: unknown field %d", ErrInvalidFragment, num)
		}
		bit := uint8(1) << num
		if seen&bit != 0 {
			return RecordFragment{}, fmt.Errorf("%w: duplicate field %d", ErrInvalidFragment, num)
		}
		seen |= bit
		wantType := protowire.VarintType
		if num == fragmentFieldData {
			wantType = protowire.BytesType
		}
		if typ != wantType {
			return RecordFragment{}, fmt.Errorf("%w: field %d has wire type %d", ErrInvalidFragment, num, typ)
		}
		if num == fragmentFieldData {
			data, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return RecordFragment{}, fmt.Errorf("%w: bad data: %w", ErrInvalidFragment, protowire.ParseError(m))
			}
			f.Data = data
			b = b[m:]
			continue
		}
		v, m := protowire.ConsumeVarint(b)
		if m < 0 {
			return RecordFragment{}, fmt.Errorf("%w: bad varint: %w", ErrInvalidFragment, protowire.ParseError(m))
		}
		b = b[m:]
		switch num { //nolint:exhaustive // field numbers are range-checked above.
		case fragmentFieldRecordID:
			f.RecordID = v
		case fragmentFieldRecordKind:
			if v > math.MaxUint32 {
				return RecordFragment{}, ErrFragmentUnknownKind
			}
			f.Kind = RecordKind(v)
		case fragmentFieldByteOffset:
			f.ByteOffset = v
		case fragmentFieldIsLast:
			if v > 1 {
				return RecordFragment{}, fmt.Errorf("%w: bad is_last value %d", ErrInvalidFragment, v)
			}
			f.IsLast = v == 1
		case fragmentFieldTotalBytes:
			f.TotalBytes = v
			hasTotal = true
		}
	}
	if f.RecordID == 0 {
		return RecordFragment{}, fmt.Errorf("%w: missing record id", ErrInvalidFragment)
	}
	if !f.Kind.Valid() {
		return RecordFragment{}, ErrFragmentUnknownKind
	}
	if hasTotal != f.IsLast {
		return RecordFragment{}, fmt.Errorf("%w: total_bytes must be present exactly on the last fragment", ErrInvalidFragment)
	}
	if !f.IsLast && len(f.Data) == 0 {
		return RecordFragment{}, fmt.Errorf("%w: empty nonfinal fragment", ErrInvalidFragment)
	}
	return f, nil
}

// MessageSizer returns the exact encoded size of the complete outgoing message that carries an envelope of the given
// encoded size. It must be monotonic and include every enclosing wrapper and length prefix.
type MessageSizer func(envelopeLen int) int

// EmbeddedMessageSizer sizes a message that holds the envelope in one length-delimited field, plus fixedOverhead
// bytes of other content.
func EmbeddedMessageSizer(field protowire.Number, fixedOverhead int) MessageSizer {
	return func(envelopeLen int) int {
		return fixedOverhead + protowire.SizeTag(field) + protowire.SizeBytes(envelopeLen)
	}
}
