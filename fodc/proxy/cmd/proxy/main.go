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

// Package main is the main package for the FODC Proxy.
package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"

	nativelog "github.com/apache/skywalking-banyandb/banyand/observability/logging"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/api"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/cluster"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/diagnostics"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/grpc"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/lifecycle"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/metrics"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/pressure"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/registry"
	"github.com/apache/skywalking-banyandb/pkg/config"
	"github.com/apache/skywalking-banyandb/pkg/host"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
	"github.com/apache/skywalking-banyandb/pkg/panicdiag"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

const (
	defaultGRPCListenAddr    = ":17912"
	defaultHTTPListenAddr    = ":17913"
	defaultHeartbeatTimeout  = 30 * time.Second
	defaultCleanupTimeout    = 5 * time.Minute
	defaultMaxAgents         = 1000
	defaultGRPCMaxMsgSize    = 32 << 20 // 32MB; a single data node's metrics push can exceed the gRPC 4MB default.
	defaultHTTPReadTimeout   = 10 * time.Second
	defaultHTTPWriteTimeout  = 10 * time.Second
	defaultHeartbeatInterval = 10 * time.Second
)

var (
	grpcListenAddr    string
	httpListenAddr    string
	heartbeatTimeout  time.Duration
	cleanupTimeout    time.Duration
	maxAgents         int
	grpcMaxMsgSize    int
	httpReadTimeout   time.Duration
	httpWriteTimeout  time.Duration
	heartbeatInterval time.Duration
	logging           logger.Logging
	nativeLogDest     nativelog.Destination
	crashOutputCfg    = panicdiag.NewCrashOutputConfig()

	rootCmd = &cobra.Command{
		Use:     "fodc-proxy",
		Short:   "FODC Proxy - Central control plane and data aggregator for FODC infrastructure",
		Version: version.Build(),
		Long: `FODC Proxy is the central control plane and data aggregator for the First Occurrence Data Collection (FODC) infrastructure.
It acts as a unified gateway that aggregates observability data from multiple FODC Agents and exposes ecosystem-friendly interfaces.`,
		RunE: runProxy,
	}
)

func init() {
	rootCmd.Flags().StringVar(&grpcListenAddr, "grpc-listen-addr", defaultGRPCListenAddr,
		"gRPC server address where the Proxy listens for agent connections")
	rootCmd.Flags().StringVar(&httpListenAddr, "http-listen-addr", defaultHTTPListenAddr,
		"HTTP server listen address")
	rootCmd.Flags().DurationVar(&heartbeatTimeout, "agent-heartbeat-timeout", defaultHeartbeatTimeout,
		"Timeout for considering an agent offline if no heartbeat received")
	rootCmd.Flags().DurationVar(&cleanupTimeout, "agent-cleanup-timeout", defaultCleanupTimeout,
		"Timeout for automatically unregistering agents that have been offline")
	rootCmd.Flags().IntVar(&maxAgents, "max-agents", defaultMaxAgents,
		"Maximum number of agents that can be registered")
	rootCmd.Flags().IntVar(&grpcMaxMsgSize, "grpc-max-msg-size", defaultGRPCMaxMsgSize,
		"Maximum message size for gRPC messages")
	rootCmd.Flags().DurationVar(&httpReadTimeout, "http-read-timeout", defaultHTTPReadTimeout,
		"HTTP read timeout")
	rootCmd.Flags().DurationVar(&httpWriteTimeout, "http-write-timeout", defaultHTTPWriteTimeout,
		"HTTP write timeout")
	rootCmd.Flags().DurationVar(&heartbeatInterval, "heartbeat-interval", defaultHeartbeatInterval,
		"Default heartbeat interval for agents")
	logger.RegisterFlags(rootCmd.Flags(), &logging)
	logger.RegisterNativeFlags(rootCmd.Flags(), &logging.Native)
	nativelog.RegisterDestinationFlags(rootCmd.Flags(), &nativeLogDest)
	crashOutputCfg.RegisterFlags(rootCmd.Flags())
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func runProxy(cmd *cobra.Command, _ []string) error {
	// Same crash-diagnostics setup as the agent and the BanyanDB nodes. Besides the panic
	// artifacts it sets GOMEMLIMIT from the cgroup memory limit, so the GC starts working
	// harder before the kernel's OOM killer does; the proxy's /metrics scrapes are short
	// bursts of allocation that the default pacer otherwise lets run into the limit.
	if installErr := crashOutputCfg.InstallGlobalCrashOutput(); installErr != nil {
		return fmt.Errorf("failed to install crash output: %w", installErr)
	}
	if loadErr := config.Load("logging", cmd.Flags()); loadErr != nil {
		return fmt.Errorf("failed to load logging config: %w", loadErr)
	}
	if initErr := logger.Init(logging); initErr != nil {
		return fmt.Errorf("failed to initialize logger: %w", initErr)
	}

	log := logger.GetLogger("fodc-proxy")

	// The proxy's own logs, written through a liaison's public write API: it
	// sits beside no BanyanDB node. Its counters are served on /metrics.
	selfMetrics := prometheus.NewRegistry()
	selfLabels := meter.LabelPairs{"node_role": "fodc-proxy"}
	if podName := host.PodName(); podName != "" {
		selfLabels["pod_name"] = podName
	}
	selfScope := nativelog.Scope.ConstLabels(selfLabels)
	nativeLogDest.Public = true
	stopProducer, producerErr := nativelog.RunProducer(nativelog.ProducerConfig{
		Native:      &logging.Native,
		NodeType:    "fodc-proxy",
		Destination: nativeLogDest,
		Gauges:      prom.NewProvider(selfScope, selfMetrics).Gauge,
	})
	if producerErr != nil {
		return producerErr
	}
	// Deferred first, so it stops last: what the teardown logs is still delivered.
	defer stopProducer()

	if cleanupTimeout <= heartbeatTimeout {
		return fmt.Errorf("agent-cleanup-timeout (%v) must be greater than agent-heartbeat-timeout (%v)", cleanupTimeout, heartbeatTimeout)
	}

	log.Info().
		Str("grpc-listen-addr", grpcListenAddr).
		Str("http-listen-addr", httpListenAddr).
		Dur("heartbeat-timeout", heartbeatTimeout).
		Dur("cleanup-timeout", cleanupTimeout).
		Int("max-agents", maxAgents).
		Msg("Starting FODC Proxy")

	agentRegistry := registry.NewAgentRegistry(log, heartbeatTimeout, cleanupTimeout, maxAgents)
	defer agentRegistry.Stop()

	clusterStateMgr := cluster.NewManager(agentRegistry, nil, log)
	lifecycleMgr := lifecycle.NewManager(agentRegistry, nil, log)

	metricsAggregator := metrics.NewAggregator(agentRegistry, nil, log)
	diagnosticsAggregator := diagnostics.NewAggregator(agentRegistry, nil, log)
	pressureAggregator := pressure.NewAggregator(agentRegistry, nil, log)

	grpcService := grpc.NewFODCService(agentRegistry, metricsAggregator, clusterStateMgr, lifecycleMgr,
		diagnosticsAggregator, pressureAggregator, log, heartbeatInterval)
	metricsAggregator.SetGRPCService(grpcService)
	clusterStateMgr.SetGRPCService(grpcService)
	lifecycleMgr.SetGRPCService(grpcService)
	diagnosticsAggregator.SetGRPCService(grpcService)
	pressureAggregator.SetGRPCService(grpcService)

	grpcServer := grpc.NewServer(grpcService, grpcListenAddr, grpcMaxMsgSize, log)
	if startErr := grpcServer.Start(); startErr != nil {
		return fmt.Errorf("failed to start gRPC server: %w", startErr)
	}
	defer grpcServer.Stop()

	apiServer := api.NewServer(metricsAggregator, clusterStateMgr, lifecycleMgr, agentRegistry,
		diagnosticsAggregator, pressureAggregator, grpcService, log)
	apiServer.SetSelfMetrics(selfMetrics)
	if startErr := apiServer.Start(httpListenAddr, httpReadTimeout, httpWriteTimeout); startErr != nil {
		return fmt.Errorf("failed to start HTTP API server: %w", startErr)
	}
	defer func() {
		if stopErr := apiServer.Stop(); stopErr != nil {
			log.Error().Err(stopErr).Msg("Error stopping HTTP API server")
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	<-sigCh
	log.Info().Msg("Received shutdown signal")

	return nil
}
