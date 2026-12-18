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

package executor

import (
	"errors"
	"sync/atomic"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

// StreamPlan is the first message of a query scattered over an in-process pipeline. It says that
// the query is planned and what its results will mean. It never crosses the network.
type StreamPlan struct {
	// Nodes counts the remote nodes of the query while it runs.
	Nodes *NodeProgress
	// Semantics relates the streamed results to those of the unary query.
	Semantics modelv1.StreamResultSemantics
}

// NodeProgress counts distinct remote nodes. A nil NodeProgress counts none.
type NodeProgress struct {
	total atomic.Uint32
	done  atomic.Uint32
}

// Opened records the number of nodes whose scans were opened.
func (n *NodeProgress) Opened(nodes uint32) { n.total.Store(nodes) }

// Finished records that one node delivered its last result.
func (n *NodeProgress) Finished() { n.done.Add(1) }

// Total returns the number of nodes whose scans were opened.
func (n *NodeProgress) Total() uint32 {
	if n == nil {
		return 0
	}
	return n.total.Load()
}

// Done returns the number of nodes that delivered their last result.
func (n *NodeProgress) Done() uint32 {
	if n == nil {
		return 0
	}
	return n.done.Load()
}

// ErrInvalidQuery is the cause of a query that fails before it runs, because of its request.
var ErrInvalidQuery = errors.New("invalid query")

type invalidQueryError struct{ cause error }

func (e *invalidQueryError) Error() string { return e.cause.Error() }

func (e *invalidQueryError) Unwrap() []error { return []error{ErrInvalidQuery, e.cause} }

// InvalidQuery marks err as caused by the request. The message of err is unchanged.
func InvalidQuery(err error) error { return &invalidQueryError{cause: err} }
