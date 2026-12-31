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
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
)

type endedNodeStream struct{ node string }

func (s endedNodeStream) Node() string { return s.node }

func (endedNodeStream) Stage() int { return 0 }

func (endedNodeStream) Next(context.Context) (bus.Message, error) { return bus.Message{}, io.EOF }

func (endedNodeStream) Close() {}

// nodeScatterer opens one stream per node of the next call, or fails with err.
type nodeScatterer struct {
	err   error
	calls [][]string
	opts  []bus.ScatterOptions
}

func (s *nodeScatterer) Scatter(_ context.Context, _ bus.Topic, _ bus.Message, opts bus.ScatterOptions) ([]bus.NodeStream, error) {
	s.opts = append(s.opts, opts)
	if s.err != nil {
		return nil, s.err
	}
	nodes := s.calls[0]
	s.calls = s.calls[1:]
	streams := make([]bus.NodeStream, 0, len(nodes))
	for _, node := range nodes {
		streams = append(streams, endedNodeStream{node: node})
	}
	return streams, nil
}

// Two groups share node a, so the query reads from two nodes, and a is done when both its streams ended.
func TestNodeProgressScattererCountsDistinctNodes(t *testing.T) {
	progress := &executor.NodeProgress{}
	counter := newNodeProgressScatterer(&nodeScatterer{calls: [][]string{{"a", "b"}, {"a"}}}, progress)
	first, err := counter.Scatter(t.Context(), bus.Topic{}, bus.Message{}, bus.ScatterOptions{})
	require.NoError(t, err)
	second, err := counter.Scatter(t.Context(), bus.Topic{}, bus.Message{}, bus.ScatterOptions{})
	require.NoError(t, err)
	require.EqualValues(t, 2, progress.Total())
	end := func(stream bus.NodeStream) {
		for range 2 {
			_, nextErr := stream.Next(t.Context())
			require.ErrorIs(t, nextErr, io.EOF)
		}
	}
	end(first[0])
	require.Zero(t, progress.Done(), "a still has a stream")
	end(first[1])
	require.EqualValues(t, 1, progress.Done())
	end(second[0])
	require.EqualValues(t, 2, progress.Done())
}

// A streamed trace query's node streams end with the client, and a failed open says so. Counting the nodes changes neither.
func TestClientScatterer(t *testing.T) {
	openErr := errors.New("node not ready")
	for _, client := range []bool{false, true} {
		inner := &nodeScatterer{err: openErr}
		var scatterer bus.Scatterer = inner
		if client {
			scatterer = clientScatterer{inner}
		}
		_, err := newNodeProgressScatterer(scatterer, &executor.NodeProgress{}).Scatter(t.Context(), bus.Topic{}, bus.Message{}, bus.ScatterOptions{})
		require.ErrorIs(t, err, openErr)
		require.Equal(t, client, errors.Is(err, queue.ErrScatterFailed))
		require.Equal(t, client, inner.opts[0].CancelOnClose)
	}
}
