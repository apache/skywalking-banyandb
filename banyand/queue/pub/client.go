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

package pub

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/apache/skywalking-banyandb/api/common"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

const (
	rpcTimeout = 2 * time.Second
	// maxReceiveMessageSize sets the maximum message size the client can receive (32MB).
	maxReceiveMessageSize = 32 << 20
)

// The timeout is set by each RPC.
var retryPolicy = `{
	"methodConfig": [
	  {
	    "name": [{"service": "banyandb.cluster.v1.Service"}],
	    "waitForReady": true,
	    "retryPolicy": {
	        "MaxAttempts": 4,
	        "InitialBackoff": ".5s",
	        "MaxBackoff": "10s",
	        "BackoffMultiplier": 2.0,
	        "RetryableStatusCodes": [ "UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED" ]
	    }
	  },
	  {
	    "name": [{"service": "banyandb.cluster.v1.ChunkedSyncService"}],
	    "waitForReady": true,
	    "retryPolicy": {
	        "MaxAttempts": 3,
	        "InitialBackoff": ".5s",
	        "MaxBackoff": "5s",
	        "BackoffMultiplier": 2.0,
	        "RetryableStatusCodes": [ "UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED" ]
	    }
	  },
	  {
	    "name": [{"service": "banyandb.trace.v1.TraceService"}],
	    "waitForReady": true,
	    "retryPolicy": {
	        "MaxAttempts": 4,
	        "InitialBackoff": ".2s",
	        "MaxBackoff": "5s",
	        "BackoffMultiplier": 2.0,
	        "RetryableStatusCodes": [ "UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED" ]
	    }
	  },
	  {
	    "name": [{"service": "banyandb.stream.v1.StreamService"}],
	    "waitForReady": true,
	    "retryPolicy": {
	        "MaxAttempts": 4,
	        "InitialBackoff": ".2s",
	        "MaxBackoff": "5s",
	        "BackoffMultiplier": 2.0,
	        "RetryableStatusCodes": [ "UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED" ]
	    }
	  },
	  {
	    "name": [{"service": "banyandb.measure.v1.MeasureService"}],
	    "waitForReady": true,
	    "retryPolicy": {
	        "MaxAttempts": 4,
	        "InitialBackoff": ".2s",
	        "MaxBackoff": "5s",
	        "BackoffMultiplier": 2.0,
	        "RetryableStatusCodes": [ "UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED" ]
	    }
	  },
	  {
	    "name": [{"service": "banyandb.property.v1.PropertyService"}],
	    "waitForReady": true,
	    "retryPolicy": {
	        "MaxAttempts": 4,
	        "InitialBackoff": ".2s",
	        "MaxBackoff": "5s",
	        "BackoffMultiplier": 2.0,
	        "RetryableStatusCodes": [ "UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED" ]
	    }
	  }
	]}`

type client struct {
	client         clusterv1.ServiceClient
	conn           *grpc.ClientConn
	md             schema.Metadata
	nativeInactive atomic.Bool
}

// Close implements grpchelper.Client.
func (*client) Close() error {
	return nil
}

func (p *pub) OnAddOrUpdate(md schema.Metadata) {
	if md.Kind != schema.KindNode {
		return
	}
	node, ok := md.Spec.(*databasev1.Node)
	if !ok {
		p.log.Warn().Msg("failed to cast node spec")
		return
	}
	var okRole bool
	for _, r := range node.Roles {
		for _, allowed := range p.allowedRoles {
			if r == allowed {
				okRole = true
				break
			}
		}
		if okRole {
			break
		}
	}
	if !okRole {
		return
	}
	p.connMgr.OnAddOrUpdate(node)
}

func (p *pub) OnDelete(md schema.Metadata) {
	if md.Kind != schema.KindNode {
		return
	}
	node, ok := md.Spec.(*databasev1.Node)
	if !ok {
		p.log.Warn().Msg("failed to cast node spec")
		return
	}
	p.connMgr.OnDelete(node)
}

func (p *pub) checkServiceHealth(ctx context.Context, svc string, conn *grpc.ClientConn) *common.Error {
	serviceClient := clusterv1.NewServiceClient(conn)
	timeoutCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	resp, err := serviceClient.HealthCheck(timeoutCtx, &clusterv1.HealthCheckRequest{
		ServiceName: svc,
	})
	if err != nil {
		return common.NewErrorWithStatus(modelv1.Status_STATUS_INTERNAL_ERROR, err.Error())
	}
	if resp.Status == modelv1.Status_STATUS_SUCCEED {
		return nil
	}
	return common.NewErrorWithStatus(resp.Status, resp.Error)
}

func (p *pub) failover(ctx context.Context, node string, ce *common.Error, topic bus.Topic) {
	if ce.Status() != modelv1.Status_STATUS_INTERNAL_ERROR {
		_, _ = p.checkWritable(ctx, node, topic)
		return
	}
	p.connMgr.FailoverNode(node) //nolint:contextcheck // Node health checks use the manager's lifetime context, independent of the failed request.
}

// checkWritable health-checks the topic's service on node n. A node is writable when the check
// passes; whether a handler is registered for the topic does not matter, the handler, when
// there is one, is only told the node left and came back. A node that is not writable always
// comes with a non-nil error describing why.
func (p *pub) checkWritable(ctx context.Context, n string, topic bus.Topic) (bool, *common.Error) {
	c, ok := p.connMgr.GetClient(n)
	if !ok {
		return false, common.NewErrorWithStatus(modelv1.Status_STATUS_INTERNAL_ERROR, fmt.Sprintf("no client for node %s", n))
	}
	topicStr := topic.String()
	err := p.checkServiceHealth(ctx, topicStr, c.conn)
	if err == nil {
		return true, nil
	}
	// A canceled health-check request must not change destination membership.
	if ctx.Err() != nil {
		return false, err
	}
	h, hasHandler := p.handlers[topic]
	if hasHandler {
		h.OnDelete(c.md)
	}
	if !p.closer.AddRunning() {
		return false, err
	}
	// Deduplicate concurrent probes for the same node/topic.
	p.writableProbeMu.Lock()
	if _, ok := p.writableProbe[n]; !ok {
		p.writableProbe[n] = make(map[string]struct{})
	}
	if _, exists := p.writableProbe[n][topicStr]; exists {
		p.writableProbeMu.Unlock()
		// The running count taken above belongs to a probe that is not started, so release it or shutdown never completes.
		p.closer.Done()
		return false, err
	}
	p.writableProbe[n][topicStr] = struct{}{}
	p.writableProbeMu.Unlock()

	probeName, probeTopic := n, topicStr
	// The probe outlives the caller's request, so it must not inherit the
	// caller's ctx: when the originating publish returns, that ctx is
	// canceled and every checkServiceHealth call below would immediately
	// fail with code=Canceled, latching the node out of the selector
	// forever. Shutdown is handled by p.closer.CloseNotify() in the
	// select below.
	run.Go(context.Background(), "pub-node-probe", p.log, func(probeCtx context.Context) { //nolint:contextcheck // probe is service-lifetime, must not inherit caller ctx
		defer p.closer.Done()
		defer func() {
			p.writableProbeMu.Lock()
			if topics, ok := p.writableProbe[probeName]; ok {
				delete(topics, probeTopic)
				if len(topics) == 0 {
					delete(p.writableProbe, probeName)
				}
			}
			p.writableProbeMu.Unlock()
		}()
		attempt := 0
		for {
			backoff := grpchelper.JitteredBackoff(grpchelper.InitBackoff, grpchelper.MaxBackoff, attempt, grpchelper.DefaultJitterFactor)
			select {
			case <-time.After(backoff):
				nodeCur, okCur := p.connMgr.GetClient(probeName)
				if !okCur {
					return
				}
				errInternal := p.checkServiceHealth(probeCtx, probeTopic, nodeCur.conn)
				if errInternal == nil {
					// Record success for circuit breaker
					p.connMgr.RecordSuccess(probeName)
					if hasHandler {
						h.OnAddOrUpdate(nodeCur.md)
					}
					return
				}
				p.log.Warn().Str("topic", probeTopic).Err(errInternal).Str("node", probeName).Dur("backoff", backoff).Msg("data node can not ingest data")
			case <-p.closer.CloseNotify():
				return
			}
			attempt++
		}
	})
	return false, err
}
