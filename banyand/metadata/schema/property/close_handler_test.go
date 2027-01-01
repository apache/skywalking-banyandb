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

package property_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema/property"
)

// blockingHandler blocks on an event until the registry closes.
type blockingHandler struct {
	registry schema.Closable
	entered  chan struct{}
}

func (h *blockingHandler) OnInit([]schema.Kind) (bool, []int64) { return false, nil }

func (h *blockingHandler) OnAddOrUpdate(schema.Metadata) {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.registry.RunContext().Done()
}

func (h *blockingHandler) OnDelete(schema.Metadata) {}

// Close waits for a running handler, so the handler has to learn of the close before that.
func TestCloseReleasesABlockedHandler(t *testing.T) {
	addr := startTestSchemaServer(t)
	reg, err := property.NewSchemaRegistryClient(&property.ClientConfig{
		GRPCTimeout:  10 * time.Second,
		NodeRegistry: &testNodeRegistry{nodes: buildTestNodes("test-node", addr)},
	})
	require.NoError(t, err)
	handler := &blockingHandler{registry: reg, entered: make(chan struct{}, 1)}
	reg.RegisterHandler("blocking", schema.KindGroup, handler)
	require.NoError(t, reg.Start(context.Background()))
	createTestGroup(t, newTestRegistry(t, addr))
	select {
	case <-handler.entered:
	case <-time.After(20 * time.Second):
		require.FailNow(t, "the handler received no event")
	}
	require.NoError(t, reg.RunContext().Err())
	closed := make(chan error, 1)
	go func() { closed <- reg.Close() }()
	select {
	case closeErr := <-closed:
		require.NoError(t, closeErr)
	case <-time.After(10 * time.Second):
		require.Fail(t, "Close waits for a handler that never learns of it")
	}
}
