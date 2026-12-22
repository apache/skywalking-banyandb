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

package dquery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
)

// nodeProgressScatterer reports the data nodes of a query as their streams open and end. A query over several groups
// scatters once per group, and a node can serve more than one of them, so it counts distinct nodes. Every scan is open
// before the first row is read, so a node is done once all its streams have ended.
type nodeProgressScatterer struct {
	bus.Scatterer
	progress *executor.NodeProgress
	open     map[string]int
	mu       sync.Mutex
	// streamed is for a consumer that may take arbitrarily long: its node streams end with the client, and a failed
	// open is marked as one.
	streamed bool
}

func newNodeProgressScatterer(scatterer bus.Scatterer, progress *executor.NodeProgress, streamed bool) *nodeProgressScatterer {
	return &nodeProgressScatterer{Scatterer: scatterer, progress: progress, open: make(map[string]int), streamed: streamed}
}

func (s *nodeProgressScatterer) Scatter(ctx context.Context, topic bus.Topic, message bus.Message, opts bus.ScatterOptions) ([]bus.NodeStream, error) {
	if s.streamed {
		opts.CancelOnClose = true
	}
	streams, err := s.Scatterer.Scatter(ctx, topic, message, opts)
	if err != nil {
		if s.streamed {
			return nil, fmt.Errorf("%w: %w", queue.ErrScatterFailed, err)
		}
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range streams {
		s.open[streams[i].Node()]++
		streams[i] = &nodeProgressStream{NodeStream: streams[i], scatterer: s}
	}
	s.progress.Opened(uint32(len(s.open)))
	return streams, nil
}

func (s *nodeProgressScatterer) streamEnded(node string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open[node]--
	if s.open[node] == 0 {
		s.progress.Finished()
	}
}

type nodeProgressStream struct {
	bus.NodeStream
	scatterer *nodeProgressScatterer
	done      bool
}

func (s *nodeProgressStream) Next(ctx context.Context) (bus.Message, error) {
	msg, err := s.NodeStream.Next(ctx)
	if errors.Is(err, io.EOF) && !s.done {
		s.done = true
		s.scatterer.streamEnded(s.Node())
	}
	return msg, err
}
