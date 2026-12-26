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
	"testing"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

func spanTestReady() *TraceSpanReady {
	return &TraceSpanReady{
		Version: TraceSpanProtocolVersion,
		TraceID: "trace-1",
		Columns: []TraceSpanColumn{
			{Name: "code", Type: databasev1.TagType_TAG_TYPE_INT},
			{Name: "svc", Type: databasev1.TagType_TAG_TYPE_STRING},
		},
	}
}

func spanTestBatch(withSpans bool) *TraceSpanBatch {
	batch := &TraceSpanBatch{
		SpanIDs: []string{"s1", "s2"},
		Columns: [][]*modelv1.TagValue{
			{{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 7}}}, nil},
			{{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "x"}}}, {Value: &modelv1.TagValue_Null{}}},
		},
	}
	if withSpans {
		batch.Spans = [][]byte{[]byte("body-1"), {}}
	}
	return batch
}

func decodeOrFail(t *testing.T, frame []byte) *TraceSpanRecord {
	t.Helper()
	record, err := DecodeTraceSpanFrame(frame)
	require.NoError(t, err)
	return record
}

func TestTraceSpanFrameRoundTrip(t *testing.T) {
	ready := decodeOrFail(t, EncodeTraceSpanReady(spanTestReady()))
	require.Equal(t, TraceSpanRecordReady, ready.Kind)
	require.Equal(t, spanTestReady(), ready.Ready)

	frame, err := EncodeTraceSpanBatch(spanTestBatch(true))
	require.NoError(t, err)
	require.LessOrEqual(t, len(frame), TraceSpanBatchSize(spanTestBatch(true)), "the size must be an upper bound the frame fits in")
	batch := decodeOrFail(t, frame).Batch
	require.Equal(t, []string{"s1", "s2"}, batch.SpanIDs)
	require.Equal(t, [][]byte{[]byte("body-1"), {}}, batch.Spans)
	require.Equal(t, int64(7), batch.Columns[0][0].GetInt().GetValue())
	require.NotNil(t, batch.Columns[0][1].GetNull(), "a missing value is an explicit null")
	require.Equal(t, "x", batch.Columns[1][0].GetStr().GetValue())
	require.NotNil(t, batch.Columns[1][1].GetNull())

	frame, err = EncodeTraceSpanBatch(spanTestBatch(false))
	require.NoError(t, err)
	require.Nil(t, decodeOrFail(t, frame).Batch.Spans)

	end := decodeOrFail(t, EncodeTraceSpanEnd(&TraceSpanEnd{Spans: 2, Batches: 1}))
	require.Equal(t, &TraceSpanEnd{Spans: 2, Batches: 1}, end.End)
}

func TestTraceSpanFrameRejectsMalformedInput(t *testing.T) {
	good, err := EncodeTraceSpanBatch(spanTestBatch(true))
	require.NoError(t, err)
	cases := map[string][]byte{
		"empty":           nil,
		"no header":       {RawFrameMagicLeadingByte},
		"wrong magic":     {0x08, byte(TraceSpanRecordReady)},
		"unknown kind":    {RawFrameMagicLeadingByte, 9},
		"truncated batch": good[:len(good)-3],
		"trailing bytes":  append(append([]byte{}, good...), 0),
		"huge row count":  {RawFrameMagicLeadingByte, byte(TraceSpanRecordBatch), 0xff, 0xff, 0xff, 0xff, 0x0f, 0, 0},
		"huge column set": {RawFrameMagicLeadingByte, byte(TraceSpanRecordReady), 1, 0, 0, 0xff, 0xff, 0xff, 0x7f},
	}
	for name, frame := range cases {
		_, decodeErr := DecodeTraceSpanFrame(frame)
		require.ErrorIs(t, decodeErr, ErrTraceSpanFrame, name)
	}
	_, err = EncodeTraceSpanBatch(&TraceSpanBatch{SpanIDs: []string{"a"}, Spans: [][]byte{}})
	require.ErrorIs(t, err, ErrTraceSpanFrame)
	_, err = EncodeTraceSpanBatch(&TraceSpanBatch{SpanIDs: []string{"a"}, Columns: [][]*modelv1.TagValue{{}}})
	require.ErrorIs(t, err, ErrTraceSpanFrame)
}

func TestTraceSpanReadyColumnLimit(t *testing.T) {
	for _, columnCount := range []int{TraceSpanMaxColumns, TraceSpanMaxColumns + 1} {
		ready := &TraceSpanReady{
			Version: TraceSpanProtocolVersion,
			TraceID: "trace-1",
			Columns: make([]TraceSpanColumn, columnCount),
		}
		for i := range ready.Columns {
			ready.Columns[i] = TraceSpanColumn{Name: "tag", Type: databasev1.TagType_TAG_TYPE_STRING}
		}
		// Carry every declared column so the over-limit case cannot pass by merely rejecting a truncated frame.
		record, err := DecodeTraceSpanFrame(EncodeTraceSpanReady(ready))
		if columnCount > TraceSpanMaxColumns {
			require.ErrorIs(t, err, ErrTraceSpanFrame)
			require.Nil(t, record)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, ready, record.Ready)
	}
}

func accept(t *testing.T, checker *TraceSpanStreamChecker, frame []byte) error {
	t.Helper()
	return checker.Accept(decodeOrFail(t, frame))
}

func mustBatchFrame(t *testing.T, batch *TraceSpanBatch) []byte {
	t.Helper()
	frame, err := EncodeTraceSpanBatch(batch)
	require.NoError(t, err)
	return frame
}

func TestTraceSpanStreamChecker(t *testing.T) {
	ready := EncodeTraceSpanReady(spanTestReady())
	batch := mustBatchFrame(t, spanTestBatch(true))
	end := EncodeTraceSpanEnd(&TraceSpanEnd{Spans: 2, Batches: 1})

	t.Run("valid", func(t *testing.T) {
		checker := &TraceSpanStreamChecker{}
		require.NoError(t, accept(t, checker, ready))
		require.NoError(t, accept(t, checker, batch))
		require.NoError(t, accept(t, checker, end))
		require.NoError(t, checker.Complete())
	})
	t.Run("missing trace is READY then END_TRACE", func(t *testing.T) {
		checker := &TraceSpanStreamChecker{}
		require.NoError(t, accept(t, checker, ready))
		require.NoError(t, accept(t, checker, EncodeTraceSpanEnd(&TraceSpanEnd{})))
		require.NoError(t, checker.Complete())
	})
	t.Run("missing READY", func(t *testing.T) {
		checker := &TraceSpanStreamChecker{}
		require.ErrorIs(t, accept(t, checker, batch), ErrTraceSpanFrame)
		require.ErrorIs(t, accept(t, &TraceSpanStreamChecker{}, end), ErrTraceSpanFrame)
		require.ErrorIs(t, (&TraceSpanStreamChecker{}).Complete(), ErrTraceSpanFrame)
	})
	t.Run("duplicate READY", func(t *testing.T) {
		checker := &TraceSpanStreamChecker{}
		require.NoError(t, accept(t, checker, ready))
		require.ErrorIs(t, accept(t, checker, ready), ErrTraceSpanFrame)
	})
	t.Run("version mismatch", func(t *testing.T) {
		other := spanTestReady()
		other.Version = TraceSpanProtocolVersion + 1
		require.ErrorIs(t, accept(t, &TraceSpanStreamChecker{}, EncodeTraceSpanReady(other)), ErrTraceSpanFrame)
	})
	t.Run("BATCH after END_TRACE", func(t *testing.T) {
		checker := &TraceSpanStreamChecker{}
		require.NoError(t, accept(t, checker, ready))
		require.NoError(t, accept(t, checker, batch))
		require.NoError(t, accept(t, checker, end))
		require.ErrorIs(t, accept(t, checker, batch), ErrTraceSpanFrame)
	})
	t.Run("layout and counts are enforced", func(t *testing.T) {
		checker := &TraceSpanStreamChecker{}
		require.NoError(t, accept(t, checker, ready))
		require.ErrorIs(t, accept(t, checker, mustBatchFrame(t, &TraceSpanBatch{SpanIDs: []string{"a"}, Spans: [][]byte{{1}}})), ErrTraceSpanFrame)
		require.ErrorIs(t, accept(t, checker, mustBatchFrame(t, spanTestBatch(false))), ErrTraceSpanFrame)
		require.NoError(t, accept(t, checker, batch))
		require.ErrorIs(t, accept(t, checker, EncodeTraceSpanEnd(&TraceSpanEnd{Spans: 5, Batches: 1})), ErrTraceSpanFrame)
	})
	t.Run("a stream cut before END_TRACE is incomplete", func(t *testing.T) {
		checker := &TraceSpanStreamChecker{}
		require.NoError(t, accept(t, checker, ready))
		require.ErrorIs(t, checker.Complete(), ErrTraceSpanFrame)
	})
}

func TestTraceSpanTopicRegistration(t *testing.T) {
	require.Equal(t, TopicTraceSpanQuery, TopicMap[TopicTraceSpanQuery.String()])
	require.NotEqual(t, TopicTraceQuery.String(), TopicTraceSpanQuery.String(), "the old topic keeps its own name")
	require.NotNil(t, TopicRequestMap[TopicTraceSpanQuery]())
	require.Equal(t, OperationQueryValue, OperationOf(TopicTraceSpanQuery))
	codec := TopicResponseMap[TopicTraceSpanQuery]
	frame := EncodeTraceSpanEnd(&TraceSpanEnd{})
	decoded, err := codec.Unmarshal(frame)
	require.NoError(t, err)
	require.Equal(t, frame, decoded)
	_, err = codec.Unmarshal([]byte{0x0a, 0x01})
	require.Error(t, err, "a proto body is not a span frame")
	// The old topic keeps its codec.
	_, isTraceCodec := TopicResponseMap[TopicTraceQuery].(*traceQueryResponseCodec)
	require.True(t, isTraceCodec)
}
