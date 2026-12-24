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

// Package metrics provides functionality for aggregating and enriching metrics from all agents.
package metrics

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	fodcv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/fodc/v1"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/registry"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const (
	// DefaultCollectionTimeout bounds a round when nothing else does.
	DefaultCollectionTimeout = 8 * time.Second
	// joinSlack is how long past its own deadline a request still waits for the round it joined.
	joinSlack = 100 * time.Millisecond
	// podNameLabelName and containerNameLabelName are first-class node identity labels that are
	// already stamped per metric, so they are not re-applied as namespaced node labels.
	podNameLabelName       = "pod_name"
	containerNameLabelName = "container_name"
	// nodeLabelPrefix namespaces a node's own labels (e.g. the data-node tier "type" becomes
	// "node_type") so they can never collide with a metric-intrinsic label of the same name.
	nodeLabelPrefix = "node_"
)

// AggregatedMetric represents an aggregated metric with node metadata.
type AggregatedMetric struct {
	Labels      map[string]string
	Timestamp   time.Time
	Name        string
	AgentID     string
	Description string
	Type        string // lowercase prometheus type: "counter","gauge","histogram","summary","untyped",""
	Value       float64
}

// Filter defines filters for metrics collection.
type Filter struct {
	StartTime *time.Time
	EndTime   *time.Time
	Role      string
	PodName   string
	AgentIDs  []string
}

// agentSubscription is one collection's claim on an agent's next metrics push.
type agentSubscription struct {
	collectCh chan []*AggregatedMetric
	subID     uint64
}

// Aggregator aggregates and enriches metrics from all agents.
type Aggregator struct {
	registry     *registry.AgentRegistry
	logger       *logger.Logger
	grpcService  RequestSender
	collecting   map[string]map[uint64]chan []*AggregatedMetric
	inflight     map[string]*collection
	nextSubID    uint64
	mu           sync.RWMutex
	collectingMu sync.RWMutex
	inflightMu   sync.Mutex
}

// collection is one in-flight round of asking every filtered agent for metrics.
// Requests with the same filter that arrive while it runs wait on done and share
// metrics, so overlapping scrapes cost one round of agent traffic and one copy.
type collection struct {
	deadline time.Time
	err      error
	done     chan struct{}
	metrics  []*AggregatedMetric
}

// RequestSender is an interface for sending metrics requests to agents.
type RequestSender interface {
	RequestMetrics(agentID string, startTime, endTime *time.Time) error
}

// NewAggregator creates a new MetricsAggregator instance.
func NewAggregator(registry *registry.AgentRegistry, grpcService RequestSender, logger *logger.Logger) *Aggregator {
	return &Aggregator{
		registry:    registry,
		grpcService: grpcService,
		logger:      logger,
		collecting:  make(map[string]map[uint64]chan []*AggregatedMetric),
		inflight:    make(map[string]*collection),
	}
}

// SetGRPCService sets the gRPC service for sending metrics requests.
func (ma *Aggregator) SetGRPCService(grpcService RequestSender) {
	ma.mu.Lock()
	defer ma.mu.Unlock()
	ma.grpcService = grpcService
}

// protoMetricTypeToString converts a proto MetricType enum to its lowercase string representation.
// UNSPECIFIED maps to "" (unknown, causes proxy to fall back to suffix heuristic).
func protoMetricTypeToString(mt fodcv1.MetricType) string {
	switch mt {
	case fodcv1.MetricType_METRIC_TYPE_COUNTER:
		return "counter"
	case fodcv1.MetricType_METRIC_TYPE_GAUGE:
		return "gauge"
	case fodcv1.MetricType_METRIC_TYPE_HISTOGRAM:
		return "histogram"
	case fodcv1.MetricType_METRIC_TYPE_SUMMARY:
		return "summary"
	case fodcv1.MetricType_METRIC_TYPE_UNTYPED:
		return "untyped"
	default:
		return ""
	}
}

// ProcessMetricsFromAgent processes metrics received from an agent.
func (ma *Aggregator) ProcessMetricsFromAgent(ctx context.Context, agentID string, agentInfo *registry.AgentInfo, req *fodcv1.StreamMetricsRequest) error {
	aggregatedMetrics := make([]*AggregatedMetric, 0, len(req.Metrics))

	for _, metric := range req.Metrics {
		// req was decoded by this proxy's gRPC stream and is owned by it from here on, so
		// the node-label overlay mutates metric.Labels in place instead of copying every
		// map. Everything downstream only reads labels (see the read-only note on the
		// fan-out below).
		//
		// Overlay the agent's node labels under a "node_" prefix so they can never collide
		// with a metric-intrinsic label of the same name (e.g. the merge "type"). pod_name and
		// container_name are already first-class labels and are skipped. A namespaced label
		// already present (stamped per metric by the agent) is left untouched.
		labels := metric.Labels
		for key, value := range agentInfo.Labels {
			if value == "" || key == podNameLabelName || key == containerNameLabelName {
				continue
			}
			prefixed := nodeLabelPrefix + key
			if _, exists := labels[prefixed]; exists {
				continue
			}
			if labels == nil {
				labels = make(map[string]string, len(agentInfo.Labels))
			}
			labels[prefixed] = value
		}

		var timestamp time.Time
		switch {
		case metric.Timestamp != nil:
			timestamp = metric.Timestamp.AsTime()
		case req.Timestamp != nil:
			timestamp = req.Timestamp.AsTime()
		default:
			timestamp = time.Now()
		}

		aggregatedMetric := &AggregatedMetric{
			Name:        metric.Name,
			Labels:      labels,
			Value:       metric.Value,
			Timestamp:   timestamp,
			AgentID:     agentID,
			Description: metric.Description,
			Type:        protoMetricTypeToString(metric.Type),
		}

		aggregatedMetrics = append(aggregatedMetrics, aggregatedMetric)
	}

	// Deliver to every collection waiting on this agent. Holding the read lock keeps
	// unsubscribe (which closes the channel) from running between the lookup and the
	// send, so this can never send on a closed channel.
	ma.collectingMu.RLock()
	defer ma.collectingMu.RUnlock()

	subscribers := ma.collecting[agentID]
	if len(subscribers) == 0 {
		// Expected whenever scrapes overlap: each one asks the agent separately, so the
		// second reply arrives after the first has already satisfied every subscriber.
		ma.logger.Debug().Str("agent_id", agentID).Msg("Metrics collection channel not found, dropping metrics")
		return nil
	}

	// Every subscriber gets the same slice; consumers must treat it as read-only.
	// No send can block - each channel is buffered and the select has a default - so the
	// loop always runs to completion. Bailing out on a canceled context part-way through
	// would strand the subscribers not yet visited, and each of those collections would
	// then wait out its whole timeout for data that had already arrived.
	for _, collectCh := range subscribers {
		select {
		case collectCh <- aggregatedMetrics:
		default:
			ma.logger.Warn().Str("agent_id", agentID).Msg("Metrics collection channel full, dropping metrics")
		}
	}

	return ctx.Err()
}

// subscribe registers a channel to receive this agent's next metrics push and returns
// the subscription ID needed to release it. Each collection subscribes separately, so a
// scrape that starts while another is in flight can never take over - or, on cleanup,
// close - the other one's channel.
func (ma *Aggregator) subscribe(agentID string) (uint64, chan []*AggregatedMetric) {
	collectCh := make(chan []*AggregatedMetric, 1)

	ma.collectingMu.Lock()
	defer ma.collectingMu.Unlock()

	ma.nextSubID++
	subID := ma.nextSubID
	subscribers, exists := ma.collecting[agentID]
	if !exists {
		subscribers = make(map[uint64]chan []*AggregatedMetric)
		ma.collecting[agentID] = subscribers
	}
	subscribers[subID] = collectCh

	return subID, collectCh
}

// unsubscribe releases one subscription and closes its channel. It is a no-op if the
// subscription is already gone.
func (ma *Aggregator) unsubscribe(agentID string, subID uint64) {
	ma.collectingMu.Lock()
	defer ma.collectingMu.Unlock()

	subscribers, exists := ma.collecting[agentID]
	if !exists {
		return
	}
	if collectCh, ok := subscribers[subID]; ok {
		delete(subscribers, subID)
		close(collectCh)
	}
	if len(subscribers) == 0 {
		delete(ma.collecting, agentID)
	}
}

// collectionKey identifies the set of agents and time window a Filter selects; two
// requests with equal keys are interchangeable and share one in-flight collection.
func collectionKey(filter *Filter) string {
	if filter == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString(filter.Role)
	b.WriteByte(0)
	b.WriteString(filter.PodName)
	b.WriteByte(0)
	if len(filter.AgentIDs) > 0 {
		ids := append([]string(nil), filter.AgentIDs...)
		sort.Strings(ids)
		b.WriteString(strings.Join(ids, ","))
	}
	b.WriteByte(0)
	if filter.StartTime != nil {
		b.WriteString(strconv.FormatInt(filter.StartTime.UnixNano(), 10))
	}
	b.WriteByte(0)
	if filter.EndTime != nil {
		b.WriteString(strconv.FormatInt(filter.EndTime.UnixNano(), 10))
	}
	return b.String()
}

// CollectMetricsFromAgents returns one round of metrics from the agents filter selects.
// Concurrent callers with the same filter share a single round: the first starts it and
// the rest wait for it, so two scrapers landing together cost one round of agent traffic
// and hold one copy of the data. A caller with a different filter waits for the round in
// flight to finish before starting its own: agent replies carry no request ID and
// ProcessMetricsFromAgent hands each reply to every subscriber of that agent, so two
// rounds asking the same agent for different things (latest values vs. a time window)
// would each consume whichever reply arrived first. The round runs detached from the
// first caller's context but keeps its deadline, so a scraper that disconnects
// mid-round cannot fail the others; the caller that started the round still
// receives its result, while a caller waiting on someone else's round returns as soon as
// its context ends.
func (ma *Aggregator) CollectMetricsFromAgents(ctx context.Context, filter *Filter) ([]*AggregatedMetric, error) {
	key := collectionKey(filter)
	deadline, bounded := ctx.Deadline()

	var current *collection
	for current == nil {
		ma.inflightMu.Lock()
		if same, ok := ma.inflight[key]; ok {
			ma.inflightMu.Unlock()
			select {
			case <-same.done:
				return same.metrics, same.err
			case <-ctx.Done():
				// Requests made together expire together with their round, which is about to hand over what it has.
				if errors.Is(ctx.Err(), context.DeadlineExceeded) && !same.deadline.After(deadline.Add(joinSlack)) {
					<-same.done
					return same.metrics, same.err
				}
				return nil, ctx.Err()
			}
		}
		if other := ma.anyInflightLocked(); other != nil {
			ma.inflightMu.Unlock()
			select {
			case <-other.done:
				continue // the agents are free again; re-check for a round to join or start
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if !bounded {
			deadline = time.Now().Add(DefaultCollectionTimeout)
		}
		current = &collection{done: make(chan struct{}), deadline: deadline}
		ma.inflight[key] = current
		ma.inflightMu.Unlock()
	}

	roundCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	current.metrics, current.err = ma.collectOnce(roundCtx, filter)

	// Unregister before signaling so a request arriving after completion starts a
	// fresh round instead of reading this one.
	ma.inflightMu.Lock()
	delete(ma.inflight, key)
	ma.inflightMu.Unlock()
	close(current.done)
	return current.metrics, current.err
}

// anyInflightLocked returns one round currently in flight, or nil. The caller holds inflightMu.
func (ma *Aggregator) anyInflightLocked() *collection {
	for _, c := range ma.inflight {
		return c
	}
	return nil
}

// collectOnce asks every filtered agent for metrics and gathers the replies. The returned
// slice has no spare capacity: callers append onto their own copy, never into memory
// another waiter of the same round is reading.
func (ma *Aggregator) collectOnce(ctx context.Context, filter *Filter) ([]*AggregatedMetric, error) {
	agents := ma.getFilteredAgents(filter)
	if len(agents) == 0 {
		return []*AggregatedMetric{}, nil
	}

	agents = dedupeAgents(agents)

	subscriptions := make(map[string]agentSubscription, len(agents))
	for _, agentInfo := range agents {
		subID, collectCh := ma.subscribe(agentInfo.AgentID)
		subscriptions[agentInfo.AgentID] = agentSubscription{subID: subID, collectCh: collectCh}
	}

	defer func() {
		for agentID, sub := range subscriptions {
			ma.unsubscribe(agentID, sub.subID)
		}
	}()

	for _, agentInfo := range agents {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		requestErr := ma.grpcService.RequestMetrics(agentInfo.AgentID, filter.StartTime, filter.EndTime)
		if requestErr != nil {
			ma.logger.Error().
				Err(requestErr).
				Str("agent_id", agentInfo.AgentID).
				Msg("Failed to request metrics from agent")
			ma.unsubscribe(agentInfo.AgentID, subscriptions[agentInfo.AgentID].subID)
			delete(subscriptions, agentInfo.AgentID)
		}
	}

	allMetrics := make([]*AggregatedMetric, 0)
	var metricsMu sync.Mutex
	var wg sync.WaitGroup

	for agentID, sub := range subscriptions {
		wg.Add(1)
		go func(id string, ch chan []*AggregatedMetric) {
			defer wg.Done()
			select {
			case <-ctx.Done():
				ma.logger.Warn().
					Str("agent_id", id).
					Msg("Timeout waiting for metrics from agent")
			case metrics := <-ch:
				metricsMu.Lock()
				allMetrics = append(allMetrics, metrics...)
				metricsMu.Unlock()
			}
		}(agentID, sub.collectCh)
	}

	wg.Wait()
	return allMetrics[:len(allMetrics):len(allMetrics)], nil
}

// ActiveCollections returns the number of agents currently being collected.
func (ma *Aggregator) ActiveCollections() int {
	ma.collectingMu.RLock()
	defer ma.collectingMu.RUnlock()
	return len(ma.collecting)
}

// GetLatestMetrics triggers on-demand collection from all agents.
func (ma *Aggregator) GetLatestMetrics(ctx context.Context, filter *Filter) ([]*AggregatedMetric, error) {
	if filter == nil {
		filter = &Filter{}
	}
	return ma.CollectMetricsFromAgents(ctx, filter)
}

// GetMetricsWindow triggers on-demand collection from all agents with time window filter.
func (ma *Aggregator) GetMetricsWindow(ctx context.Context, startTime, endTime time.Time, filter *Filter) ([]*AggregatedMetric, error) {
	if filter == nil {
		filter = &Filter{}
	}
	filter.StartTime = &startTime
	filter.EndTime = &endTime
	return ma.CollectMetricsFromAgents(ctx, filter)
}

// dedupeAgents drops repeated agents so each one is subscribed to, asked and cleaned up
// exactly once. Filter.AgentIDs is caller-supplied and may name the same agent twice; a
// second subscription for it would be stranded forever, because only one subscription per
// agent is tracked for cleanup.
func dedupeAgents(agents []*registry.AgentInfo) []*registry.AgentInfo {
	seen := make(map[string]struct{}, len(agents))
	deduped := make([]*registry.AgentInfo, 0, len(agents))
	for _, agentInfo := range agents {
		if _, ok := seen[agentInfo.AgentID]; ok {
			continue
		}
		seen[agentInfo.AgentID] = struct{}{}
		deduped = append(deduped, agentInfo)
	}
	return deduped
}

// getFilteredAgents returns agents filtered by the provided filter.
func (ma *Aggregator) getFilteredAgents(filter *Filter) []*registry.AgentInfo {
	if filter == nil {
		return ma.registry.ListAgents()
	}

	var agents []*registry.AgentInfo

	switch {
	case len(filter.AgentIDs) > 0:
		agents = make([]*registry.AgentInfo, 0, len(filter.AgentIDs))
		for _, agentID := range filter.AgentIDs {
			agentInfo, getErr := ma.registry.GetAgentByID(agentID)
			if getErr == nil {
				agents = append(agents, agentInfo)
			}
		}
	case filter.Role != "":
		agents = ma.registry.ListAgentsByRole(filter.Role)
	default:
		agents = ma.registry.ListAgents()
	}

	if filter.PodName != "" {
		filteredAgents := make([]*registry.AgentInfo, 0)
		for _, agentInfo := range agents {
			if strings.EqualFold(agentInfo.AgentIdentity.PodName, filter.PodName) {
				filteredAgents = append(filteredAgents, agentInfo)
			}
		}
		agents = filteredAgents
	}

	return agents
}
