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
)

// A query canceled during the read of a primary block does not go on to read the block it found there.
func TestQualificationReadsNoBlockAfterCancellationInPrimaryRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var spanReads, columnReads int
	open := qualificationView(t, func(at time.Time) *partWrapper {
		data := &traces{}
		appendSpan(data, "big", "span-0", at, strTagColumn([]byte("v")))
		wrapper := viewOf(data)
		wrapper.p.primary = primaryReadWatcher{Reader: wrapper.p.primary, onRead: cancel}
		wrapper.p.spans = primaryReadWatcher{Reader: wrapper.p.spans, onRead: func() { spanReads++ }}
		wrapper.p.tagMetadata["strTag"] = primaryReadWatcher{Reader: wrapper.p.tagMetadata["strTag"], onRead: func() { columnReads++ }}
		return wrapper
	})
	source, release := open(ctx)
	defer release()
	_, found, err := qualification(t, source, []string{"span-0"}, []string{"strTag"})(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
	require.Zero(t, spanReads, "the span block was read after the cancellation")
	require.Zero(t, columnReads, "tag metadata was read after the cancellation")
}
