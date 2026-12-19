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
	"sync"

	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
)

// measureNodeScatterer counts the distinct data nodes of a measure query. A query over several groups scatters once
// per group, and a node can serve more than one of them. Every scan is open before the first row is read, so a node is
// done once all its streams have ended.
type measureNodeScatterer struct {
	bus.Scatterer
	progress *executor.NodeProgress
	open     map[string]int
	mu       sync.Mutex
}

func newMeasureNodeScatterer(scatterer bus.Scatterer) *measureNodeScatterer {
	return &measureNodeScatterer{Scatterer: scatterer, progress: &executor.NodeProgress{}, open: make(map[string]int)}
}

func (s *measureNodeScatterer) Scatter(ctx context.Context, topic bus.Topic, message bus.Message, opts bus.ScatterOptions) ([]bus.NodeStream, error) {
	streams, err := s.Scatterer.Scatter(ctx, topic, message, opts)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range streams {
		s.open[streams[i].Node()]++
		streams[i] = &measureNodeStream{NodeStream: streams[i], nodes: s}
	}
	s.progress.Opened(uint32(len(s.open)))
	return streams, nil
}

func (s *measureNodeScatterer) ended(node string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open[node]--
	if s.open[node] == 0 {
		s.progress.Finished()
	}
}

type measureNodeStream struct {
	bus.NodeStream
	nodes *measureNodeScatterer
	ended bool
}

func (s *measureNodeStream) Next(ctx context.Context) (bus.Message, error) {
	msg, err := s.NodeStream.Next(ctx)
	if errors.Is(err, io.EOF) && !s.ended {
		s.ended = true
		s.nodes.ended(s.Node())
	}
	return msg, err
}
