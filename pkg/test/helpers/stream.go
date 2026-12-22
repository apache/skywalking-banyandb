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

package helpers

import (
	"cmp"
	"errors"
	"io"
	"math"

	gm "github.com/onsi/gomega"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

// StreamOptionSets are the chunk sizes every streamed query is checked with. The result must not depend on them.
var StreamOptionSets = []*modelv1.StreamOptions{
	nil,
	{MaxChunkRows: 1},
	{MaxChunkRows: 7},
	{MaxChunkBytes: 1 << 10},
	{MaxChunkBytes: 64 << 10},
	{MaxChunkRows: 2, MaxChunkBytes: 1 << 10},
}

// StreamEvent is one event of a streamed query of any model. Size is the size of the response it came in.
type StreamEvent[R any] struct {
	Header  *modelv1.StreamHeader
	Trailer *modelv1.StreamTrailer
	Rows    []R
	Size    uint64
}

// StreamResult is the checked result of one streamed query.
type StreamResult[R any] struct {
	Header  *modelv1.StreamHeader
	Trailer *modelv1.StreamTrailer
	Rows    []R
}

// StreamContract is what a model's streamed query must keep: its default chunk size and the effective limit.
type StreamContract struct {
	Options           *modelv1.StreamOptions
	DefaultChunkRows  uint32
	DefaultChunkBytes uint64
	// Limit is the effective limit the header must have, or AnyLimit.
	Limit uint64
}

// AnyLimit is the Limit of a contract that takes the effective limit of the header without checking it, for a
// statement whose limit the planner chooses. Unit tests pin those limits.
const AnyLimit uint64 = math.MaxUint64

// CollectStreamEvents receives a streamed query to its end and checks the order of the events, the bounds of every
// chunk and the statistics of the trailer. It returns the status error of a failed query, which must not have had a
// trailer.
func CollectStreamEvents[R any](innerGm gm.Gomega, contract StreamContract, recv func() (*StreamEvent[R], error)) (*StreamResult[R], error) {
	maxRows := cmp.Or(contract.Options.GetMaxChunkRows(), contract.DefaultChunkRows)
	maxBytes := cmp.Or(contract.Options.GetMaxChunkBytes(), contract.DefaultChunkBytes)
	result := &StreamResult[R]{}
	var chunks, chunkBytes uint64
	for {
		event, recvErr := recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			innerGm.Expect(result.Trailer).To(gm.BeNil(), "a failed stream must not have a trailer")
			return result, recvErr
		}
		innerGm.Expect(result.Trailer).To(gm.BeNil(), "the trailer must be the last event")
		if event.Header != nil {
			innerGm.Expect(result.Header).To(gm.BeNil(), "the header must be sent once")
			result.Header = event.Header
			continue
		}
		innerGm.Expect(result.Header).NotTo(gm.BeNil(), "the header must be the first event")
		if event.Trailer != nil {
			result.Trailer = event.Trailer
			continue
		}
		innerGm.Expect(event.Rows).NotTo(gm.BeEmpty(), "a chunk must not be empty, and progress was not requested")
		innerGm.Expect(len(event.Rows)).To(gm.BeNumerically("<=", maxRows))
		if len(event.Rows) > 1 {
			innerGm.Expect(event.Size).To(gm.BeNumerically("<=", maxBytes))
		}
		chunks++
		chunkBytes += event.Size
		result.Rows = append(result.Rows, event.Rows...)
	}
	innerGm.Expect(result.Trailer).NotTo(gm.BeNil(), "a successful stream must have a trailer")
	stats := result.Trailer.GetStats()
	innerGm.Expect(stats.GetRows()).To(gm.Equal(uint64(len(result.Rows))))
	innerGm.Expect(stats.GetChunks()).To(gm.Equal(chunks))
	innerGm.Expect(stats.GetBytes()).To(gm.Equal(chunkBytes))
	limit := result.Header.GetEffectiveLimit()
	if contract.Limit != AnyLimit {
		innerGm.Expect(limit).To(gm.Equal(contract.Limit), "the effective limit")
	}
	if !result.Header.GetShortCircuit() {
		completion := modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED
		if stats.GetRows() == limit {
			completion = modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED
		}
		innerGm.Expect(result.Trailer.GetCompletion()).To(gm.Equal(completion))
	}
	return result, nil
}
