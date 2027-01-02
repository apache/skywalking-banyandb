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
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pkgbytes "github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// repro43Reader remembers the largest buffer it was asked to fill, and what the lease held then.
type repro43Reader struct {
	fs.Reader
	lease    *countingLease
	capacity int
	held     uint64
}

func (r *repro43Reader) Read(offset int64, buffer []byte) (int, error) {
	if cap(buffer) > r.capacity {
		r.capacity, r.held = cap(buffer), r.lease.Used()
	}
	return r.Reader.Read(offset, buffer)
}

// The pooled buffers a block is read into take their capacity, so that is what has to be reserved.
func TestQualificationReservesThePooledReadBuffers(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	lease := &countingLease{limit: 1 << 30}
	var metadata, spans *repro43Reader
	open := qualificationView(t, func(at time.Time) *partWrapper {
		data := &traces{}
		appendSpan(data, "big", "s", at, strTagColumn([]byte("v")))
		wrapper := viewOf(data)
		metadata = &repro43Reader{Reader: wrapper.p.tagMetadata["strTag"], lease: lease}
		spans = &repro43Reader{Reader: wrapper.p.spans, lease: lease}
		wrapper.p.tagMetadata["strTag"], wrapper.p.spans = metadata, spans
		return wrapper
	})
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	next := qualification(t, source, []string{"s"}, []string{"strTag"})

	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	// Two collections empty the buffer pools, and then the pool is given one large buffer, as an earlier query may have.
	runtime.GC()
	runtime.GC()
	bigValuePool.Generate()
	bigValuePool.Release(&pkgbytes.Buffer{Buf: make([]byte, 0, 8<<20)})

	_, found, err := next(ctx)
	require.NoError(t, err)
	require.True(t, found)
	for name, reader := range map[string]*repro43Reader{"tag metadata": metadata, "spans": spans} {
		require.Positive(t, reader.capacity, name)
		require.GreaterOrEqual(t, reader.held, uint64(reader.capacity), "the %s buffer is larger than what was reserved", name)
	}
}
