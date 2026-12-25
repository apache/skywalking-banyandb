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

package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

const (
	defaultMeasureStreamRows uint32 = 1024
)

var measureStreamEvents = streamEvents[*measurev1.DataPoint]{
	header: func(h *modelv1.StreamHeader) proto.Message {
		return &measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Header{Header: h}}
	},
	chunk: func(points []*measurev1.DataPoint) proto.Message {
		return &measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Chunk{Chunk: &measurev1.DataPointChunk{DataPoints: points}}}
	},
	progress: func(p *modelv1.StreamProgress) proto.Message {
		return &measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Progress{Progress: p}}
	},
	trailer: func(t *modelv1.StreamTrailer) proto.Message {
		return &measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Trailer{Trailer: t}}
	},
}

// StreamQuery runs the query of Query and sends its data points as the query produces them.
func (ms *measureService) StreamQuery(request *measurev1.StreamQueryRequest, stream measurev1.MeasureService_StreamQueryServer) error {
	start := time.Now()
	req := request.GetQuery()
	if req == nil {
		return status.Error(codes.InvalidArgument, "query request is nil")
	}
	return runStreamQuery(stream.Context(), ms.streamDeps(), streamQuery[*measurev1.DataPoint]{
		start:        start,
		req:          req,
		options:      request.GetOptions(),
		send:         func(event proto.Message) error { return stream.Send(event.(*measurev1.StreamQueryResponse)) },
		events:       measureStreamEvents,
		model:        "measure",
		defaultLimit: vmeasure.DefaultLimit,
		defaultRows:  defaultMeasureStreamRows,
	}, func(ctx context.Context, out *resultStream[*measurev1.DataPoint]) error {
		return ms.streamDataPoints(vectorized.WithQueryMemoryScope(ctx), req, out)
	})
}

func (ms *measureService) streamDeps() streamQueryDeps {
	return streamQueryDeps{
		l: ms.l, metrics: ms.metrics, queryBudget: ms.queryBudget, groupRepo: ms.groupRepo,
		accessLog: ms.queryAccessLog, sendTimeout: ms.sendTimeout,
	}
}

// streamDataPoints gates and runs the query, sending every event from the header to the trailer.
func (ms *measureService) streamDataPoints(ctx context.Context, req *measurev1.QueryRequest, out *resultStream[*measurev1.DataPoint]) error {
	if req.Trace {
		out.startTrace(ctx, req, "measure-grpc", "response_data_point_count")
	}
	gatedStatuses, shortCircuit := ms.gateQuery(req, rpcLabelMeasureStreamQuery)
	if shortCircuit || ms.applyClamp(req) {
		// Nothing is scanned, and the empty result is the one of the unary query.
		return out.shortCircuit(ctx, gatedStatuses)
	}
	feat, err := ms.broadcaster.Publish(ctx, data.TopicMeasureQuery,
		bus.NewMessage(bus.MessageID(out.start.UnixNano()), measureBatchRequest(req, nil)))
	if err != nil {
		return err
	}
	msg, err := feat.Get()
	if errors.Is(err, io.EOF) {
		// No node holds the measure: the result is empty, as in the unary query.
		if err = out.sendHeader(ctx, gatedStatuses, false, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT); err != nil {
			return err
		}
		return out.complete(ctx, nil)
	}
	if err != nil {
		return err
	}
	switch result := msg.Data().(type) {
	case vmeasure.BatchQueryResult:
		out.nodes = result.Nodes()
		if err = ms.relayDataPoints(ctx, gatedStatuses, result, out); err != nil {
			return err
		}
		return out.complete(ctx, result.QueryTrace())
	case *common.Error:
		return dataNodeQueryError(result)
	case error:
		return result
	default:
		return fmt.Errorf("unexpected result %T of a streamed measure query", msg.Data())
	}
}

// relayDataPoints sends the header and then the data points of result until it ends or the limit is reached.
func (ms *measureService) relayDataPoints(ctx context.Context, statuses map[string]modelv1.Status,
	result vmeasure.BatchQueryResult, out *resultStream[*measurev1.DataPoint],
) (err error) {
	scan := ql.NewNativeScan(result)
	defer func() {
		if closeErr := scan.Close(); err == nil {
			err = closeErr
		}
	}()
	if err = out.sendHeader(ctx, statuses, false, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT); err != nil {
		return err
	}
	rows := startDataPointRows(ctx, ms.l, result, scan)
	defer func() {
		if closeErr := rows.close(); err == nil {
			err = closeErr
		}
	}()
	for {
		msg, nextErr := out.next(ctx, rows)
		if errors.Is(nextErr, io.EOF) {
			return nil
		}
		if nextErr != nil {
			return nextErr
		}
		for _, point := range msg.Data().([]*measurev1.DataPoint) {
			if err = out.add(ctx, point); err != nil {
				return err
			}
			if out.limitReached() {
				return out.flush(ctx)
			}
		}
	}
}

// dataPointRows reads the rows of a measure result in a goroutine of its own, so the stream can send what is due while
// the query waits for its nodes. It is the bus.NodeStream the shared resultStream waits on.
type dataPointRows struct {
	rows   chan []*measurev1.DataPoint
	cancel context.CancelFunc
	task   *run.Task
	err    error
	ended  bool
}

func startDataPointRows(ctx context.Context, log *logger.Logger, result vmeasure.BatchQueryResult, scan vectorized.PullOperator) *dataPointRows {
	readCtx, cancel := context.WithCancel(ctx)
	r := &dataPointRows{rows: make(chan []*measurev1.DataPoint), cancel: cancel}
	r.task = run.Go(readCtx, "measure-stream-query-read", log, func(readCtx context.Context) {
		defer close(r.rows)
		r.err = readDataPoints(readCtx, result, scan, r.rows)
	})
	return r
}

func readDataPoints(ctx context.Context, result vmeasure.BatchQueryResult, scan vectorized.PullOperator,
	rows chan<- []*measurev1.DataPoint,
) error {
	var batch rowBatch
	ctx = vectorized.WithStreamedRows(ctx, func(ctx context.Context) error { return batch.handOff(ctx, rows) })
	err := forEachDataPoint(ctx, result, scan, func(point *measurev1.DataPoint) error {
		batch = append(batch, point)
		return nil
	})
	if err != nil {
		return err
	}
	return batch.handOff(ctx, rows)
}

// rowBatch is the rows of one batch, handed over together before the reader waits for the next batch.
type rowBatch []*measurev1.DataPoint

func (b *rowBatch) handOff(ctx context.Context, rows chan<- []*measurev1.DataPoint) error {
	if len(*b) == 0 {
		return nil
	}
	select {
	case rows <- *b:
		*b = nil
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *dataPointRows) Node() string { return "" }

// Next returns the next data points, or io.EOF once the result has ended.
func (r *dataPointRows) Next(ctx context.Context) (bus.Message, error) {
	if r.ended {
		return bus.Message{}, io.EOF
	}
	select {
	case points, ok := <-r.rows:
		if ok {
			return bus.NewMessage(0, points), nil
		}
		// The reader closes rows when it ends, also when it panics, and sets err before that.
		r.ended = true
		if err := r.panicked(); err != nil {
			return bus.Message{}, err
		}
		if r.err != nil {
			return bus.Message{}, r.err
		}
		return bus.Message{}, io.EOF
	case <-ctx.Done():
		return bus.Message{}, ctx.Err()
	}
}

// Close is close without its error, for the bus.NodeStream interface.
func (r *dataPointRows) Close() { _ = r.close() }

// close stops the reader and waits for it, so the result is no longer in use. A reader that ended on its own reported
// its error in Next, and any other error comes from stopping it after the rows that were needed, so only a panic fails.
func (r *dataPointRows) close() error {
	r.cancel()
	return r.panicked()
}

// panicked waits for the reader and returns an error if it panicked.
func (r *dataPointRows) panicked() error {
	if outcome := r.task.Wait(); outcome != nil && outcome.Panicked {
		return fmt.Errorf("the measure stream reader panicked: %v", outcome.PanicValue)
	}
	return nil
}
