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

package frame

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	baseframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/frame"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

// AppendPublicElementFromBatch writes physical row of b as a canonical public stream.v1.Element
// protobuf record (element_id, timestamp, then projected tag_families) without materializing
// stream.v1.Element or copying large tag values. Hidden columns such as RoleOrderKey and RoleSeriesID
// are omitted; missing or null projected tags are encoded as pbv1.NullTagValue to match
// stream.BuildElementFromBatchRow. Callers begin the record with data.RecordKindStreamElement and
// finish or abort it.
func AppendPublicElementFromBatch(
	ctx context.Context,
	a *data.RecordAppender,
	b *vectorized.RecordBatch,
	projectionTags []model.TagProjection,
	row int,
) error {
	if a == nil {
		return errors.New("public element: nil appender")
	}
	ts, elemID, err := publicBatchIdentity(b, row)
	if err != nil {
		return err
	}
	if err = validatePublicProjection(b, projectionTags, row); err != nil {
		return err
	}
	var rawID [8]byte
	binary.BigEndian.PutUint64(rawID[:], vstream.ColumnToElementID(elemID))
	var idBuf [16]byte
	hex.Encode(idBuf[:], rawID[:])
	t := time.Unix(0, ts)
	var enc data.StreamElementEncoder
	if err = enc.Begin(ctx, a, convert.BytesToString(idBuf[:]), true, t.Unix(), int32(t.Nanosecond())); err != nil {
		return err
	}
	for _, proj := range projectionTags {
		err = enc.AppendTagFamily(ctx, proj.Family, len(proj.Names), func(i int) (string, *modelv1.TagValue, bool, error) {
			name := proj.Names[i]
			val := batchTagValue(b, proj.Family, name, row)
			return name, val, true, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func validatePublicProjection(b *vectorized.RecordBatch, projectionTags []model.TagProjection, row int) error {
	for _, proj := range projectionTags {
		if err := validateProjectionName("tag_family", proj.Family); err != nil {
			return err
		}
		for _, name := range proj.Names {
			if err := validateProjectionName("tag", name); err != nil {
				return err
			}
			colIdx, ok := b.Schema.TagIndex(proj.Family, name)
			if !ok {
				continue
			}
			if err := validatePublicTagColumn(b.Schema.Columns[colIdx], b.Columns[colIdx], row); err != nil {
				return err
			}
		}
	}
	return nil
}

func validatePublicTagColumn(def vectorized.ColumnDef, col vectorized.Column, row int) error {
	if def.Type != vectorized.ColumnTypeTagValue {
		return fmt.Errorf("%w: tag column %q has schema type %s, not %s",
			baseframe.ErrUnsupportedColumnType, def.Name, def.Type, vectorized.ColumnTypeTagValue)
	}
	if col.Type() != vectorized.ColumnTypeTagValue {
		return fmt.Errorf("%w: tag column %q has column type %s, not %s",
			baseframe.ErrUnsupportedColumnType, def.Name, col.Type(), vectorized.ColumnTypeTagValue)
	}
	if col.IsNull(row) {
		return nil
	}
	if _, ok := col.(*vectorized.TypedColumn[*modelv1.TagValue]); !ok {
		return fmt.Errorf("%w: tag column %q has unsupported storage %T",
			baseframe.ErrUnsupportedColumnType, def.Name, col)
	}
	return nil
}

func validateProjectionName(field, s string) error {
	if len(s) >= math.MaxInt32 || uint64(protowire.SizeTag(1))+uint64(protowire.SizeVarint(uint64(len(s))))+uint64(len(s)) >= math.MaxInt32 {
		return fmt.Errorf("public element: %s of %d bytes is too large", field, len(s))
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("public element: %s contains invalid UTF-8", field)
	}
	return nil
}

func publicBatchIdentity(b *vectorized.RecordBatch, row int) (ts, elemID int64, err error) {
	if err = baseframe.ValidateRow(b, row); err != nil {
		return 0, 0, err
	}
	if ts, err = requiredInt64Role(b, row, vectorized.RoleTimestamp, "timestamp"); err != nil {
		return 0, 0, err
	}
	if elemID, err = requiredInt64Role(b, row, vectorized.RoleElementID, "element ID"); err != nil {
		return 0, 0, err
	}
	return ts, elemID, nil
}

func requiredInt64Role(b *vectorized.RecordBatch, row int, role vectorized.ColumnRole, label string) (int64, error) {
	var val int64
	var found bool
	for col, def := range b.Schema.Columns {
		if def.Role != role {
			continue
		}
		v, ok := baseframe.Int64Cell(b.Columns[col], row)
		if !ok || def.Type != vectorized.ColumnTypeInt64 || found {
			return 0, fmt.Errorf("public element: %s column %q is null, repeated or not int64", label, def.Name)
		}
		val, found = v, true
	}
	if !found {
		return 0, fmt.Errorf("public element: batch schema missing %s column", label)
	}
	return val, nil
}

func batchTagValue(b *vectorized.RecordBatch, family, name string, row int) *modelv1.TagValue {
	colIdx, ok := b.Schema.TagIndex(family, name)
	if !ok {
		return pbv1.NullTagValue
	}
	col := b.Columns[colIdx]
	if col.IsNull(row) {
		return pbv1.NullTagValue
	}
	if v := col.(*vectorized.TypedColumn[*modelv1.TagValue]).Data()[row]; v != nil {
		return v
	}
	return pbv1.NullTagValue
}
