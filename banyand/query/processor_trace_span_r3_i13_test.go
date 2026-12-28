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

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// TestTraceSpanQueryDecoderQuotaFailureIsResourceExhausted stores 500 highly compressible 4 KB span IDs, which expand to about
// 2 MB, and reads them under a 256 KiB lease. The decoder refuses the expansion, and that refusal must reach the caller as
// STATUS_RESOURCE_EXHAUSTED, the status of every other query-budget failure.
func TestTraceSpanQueryDecoderQuotaFailureIsResourceExhausted(t *testing.T) {
	fixture := openSpanFixture(t, "g1")
	day := spanTestDay()
	prefix := strings.Repeat("A", 4000)
	spans := make([]trace.SpanStreamFixtureSpan, 0, 500)
	for i := 0; i < 500; i++ {
		spans = append(spans, trace.SpanStreamFixtureSpan{
			TraceID: "trace-A", SpanID: fmt.Sprintf("%s%04d", prefix, i), Span: []byte("b"), Timestamp: day.Add(time.Duration(i)),
			Tags: map[string]any{"svc": "x", "code": int64(1)},
		})
	}
	require.NoError(t, fixture.AddPart(spans))
	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}), map[string]trace.Trace{"g1": fixture.Trace()})
	lease := &spanChargeLease{limit: 256 << 10}
	err := proc.execute(query.WithBudgetLease(context.Background(), lease), 1, spanQueryRequest([]string{"g1"}, "trace-A", "svc"), &recordingSink{})
	require.Error(t, err)
	var failure *common.Error
	require.ErrorAs(t, streamFailure(err), &failure)
	require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())
}
