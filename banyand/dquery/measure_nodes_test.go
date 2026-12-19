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

// Package dquery implement the distributed query.
package dquery

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/bus"
)

type endedNodeStream struct{ node string }

func (s endedNodeStream) Node() string { return s.node }

func (endedNodeStream) Next(context.Context) (bus.Message, error) { return bus.Message{}, io.EOF }

func (endedNodeStream) Close() {}

// nodeScatterer opens one stream per node of the next call.
type nodeScatterer struct{ calls [][]string }

func (s *nodeScatterer) Scatter(context.Context, bus.Topic, bus.Message, bus.ScatterOptions) ([]bus.NodeStream, error) {
	nodes := s.calls[0]
	s.calls = s.calls[1:]
	streams := make([]bus.NodeStream, 0, len(nodes))
	for _, node := range nodes {
		streams = append(streams, endedNodeStream{node: node})
	}
	return streams, nil
}

// Two groups share node a, so the query reads from two nodes, and a is done when both its streams ended.
func TestMeasureNodeScattererCountsDistinctNodes(t *testing.T) {
	counter := newMeasureNodeScatterer(&nodeScatterer{calls: [][]string{{"a", "b"}, {"a"}}})
	first, err := counter.Scatter(t.Context(), bus.Topic{}, bus.Message{}, bus.ScatterOptions{})
	require.NoError(t, err)
	second, err := counter.Scatter(t.Context(), bus.Topic{}, bus.Message{}, bus.ScatterOptions{})
	require.NoError(t, err)
	require.EqualValues(t, 2, counter.progress.Total())
	end := func(stream bus.NodeStream) {
		for range 2 {
			_, nextErr := stream.Next(t.Context())
			require.ErrorIs(t, nextErr, io.EOF)
		}
	}
	end(first[0])
	require.Zero(t, counter.progress.Done(), "a still has a stream")
	end(first[1])
	require.EqualValues(t, 1, counter.progress.Done())
	end(second[0])
	require.EqualValues(t, 2, counter.progress.Done())
}
