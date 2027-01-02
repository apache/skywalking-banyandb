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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

// repro44Reader tells of every read of a column.
type repro44Reader struct {
	fs.Reader
	onRead func(column string)
	column string
}

func (r repro44Reader) Read(offset int64, buffer []byte) (int, error) {
	r.onRead(r.column)
	return r.Reader.Read(offset, buffer)
}

// A query canceled while one column is read does not go on to read the next one.
func TestQualificationStopsReadingColumnsAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var first string
	later := 0
	note := func(column string) {
		if first != "" && column != first {
			later++
		}
	}
	open := qualificationView(t, func(at time.Time) *partWrapper {
		data := &traces{}
		appendSpan(data, "big", "span-0", at, strTagColumn([]byte("v")),
			&tagValue{tag: "duration", valueType: pbv1.ValueTypeInt64, value: convert.Int64ToBytes(7)})
		wrapper := viewOf(data)
		for _, column := range []string{"strTag", "duration"} {
			wrapper.p.tagMetadata[column] = repro44Reader{Reader: wrapper.p.tagMetadata[column], column: column, onRead: note}
			wrapper.p.tags[column] = repro44Reader{Reader: wrapper.p.tags[column], column: column, onRead: func(name string) {
				note(name)
				if first == "" {
					first = name
					cancel()
				}
			}}
		}
		return wrapper
	})
	source, release := open(ctx)
	defer release()
	_, found, err := qualification(t, source, []string{"span-0"}, []string{"strTag", "duration"})(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
	require.NotEmpty(t, first)
	require.Zero(t, later, "another column was read after the cancellation")
}
