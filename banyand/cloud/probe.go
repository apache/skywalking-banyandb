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

// Package cloud wires storage-tier cloud storage verification and helpers on data and standalone nodes.
package cloud

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	remoteaws "github.com/apache/skywalking-banyandb/pkg/fs/remote/aws"
	remoteconfig "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

type probeFunc func(ctx context.Context, bucket, prefix string, cfg *remoteconfig.FsConfig) error

// ProbeService executes delegated cloud storage preflight probes received over the node's pipeline.
type ProbeService struct {
	*bus.UnImplementedHealthyListener
	pipeline       queue.Server
	l              *logger.Logger
	probeFn        probeFunc
	s3Endpoint     string
	s3UsePathStyle bool
}

// NewProbeService returns a ProbeService that subscribes to TopicCloudStorageProbe on pipeline.
func NewProbeService(pipeline queue.Server) *ProbeService {
	return &ProbeService{
		pipeline: pipeline,
		probeFn:  remoteaws.Probe,
	}
}

func (s *ProbeService) logger() *logger.Logger {
	if s.l != nil {
		return s.l
	}
	return logger.GetLogger("cloud", "probe")
}

// Name returns the service identifier for run.Group registration.
func (*ProbeService) Name() string {
	return "cloud-storage-probe"
}

// FlagSet returns CLI flags configuring S3 endpoint compatibility on the node.
func (s *ProbeService) FlagSet() *run.FlagSet {
	fs := run.NewFlagSet("cloud-storage")
	fs.StringVar(&s.s3Endpoint, "s3-endpoint", "", "custom S3 endpoint URL for cloud storage stages (e.g. MinIO/Ceph)")
	fs.BoolVar(&s.s3UsePathStyle, "s3-use-path-style", false, "use path-style S3 addressing for cloud storage stages")
	return fs
}

// Validate validates flag configuration.
func (*ProbeService) Validate() error {
	return nil
}

// PreRun subscribes ProbeService to TopicCloudStorageProbe on the node pipeline.
func (s *ProbeService) PreRun(_ context.Context) error {
	if s.pipeline == nil {
		return fmt.Errorf("cloud storage probe pipeline is nil")
	}
	s.l = logger.GetLogger("cloud", "probe")
	return s.pipeline.Subscribe(data.TopicCloudStorageProbe, s)
}

// Rev executes a preflight cloud storage probe and replies with the request on success or *common.Error on failure.
func (s *ProbeService) Rev(ctx context.Context, message bus.Message) bus.Message {
	opID := uuid.NewString()
	start := time.Now()
	l := s.logger()

	cs, ok := message.Data().(*commonv1.CloudStorage)
	if !ok || cs == nil {
		err := fmt.Errorf("invalid cloud storage probe payload: expected non-nil CloudStorage")
		l.Error().Str("op_id", opID).Dur("duration", time.Since(start)).Err(err).Msg("cloud storage preflight probe failed")
		return bus.NewMessage(message.ID(), common.NewError("%v", err))
	}
	if cs.GetProvider() != "s3" {
		err := fmt.Errorf("cloud storage preflight probe is not yet supported for provider %q (only \"s3\" is supported)", cs.GetProvider())
		l.Error().
			Str("op_id", opID).
			Str("provider", cs.GetProvider()).
			Str("target", cs.GetTarget()).
			Dur("duration", time.Since(start)).
			Err(err).
			Msg("cloud storage preflight probe failed")
		return bus.NewMessage(message.ID(), common.NewError("%v", err))
	}
	cfg := &remoteconfig.FsConfig{
		Provider: "s3",
		S3: &remoteconfig.S3Config{
			Endpoint:     s.s3Endpoint,
			Identity:     cs.GetIdentity(),
			UsePathStyle: s.s3UsePathStyle,
		},
	}
	if err := s.probeFn(ctx, cs.GetTarget(), cs.GetPrefix(), cfg); err != nil {
		l.Error().
			Str("op_id", opID).
			Str("provider", cs.GetProvider()).
			Str("target", cs.GetTarget()).
			Dur("duration", time.Since(start)).
			Err(err).
			Msg("cloud storage preflight probe failed")
		return bus.NewMessage(message.ID(), common.NewError("%v", err))
	}
	l.Info().
		Str("op_id", opID).
		Str("provider", cs.GetProvider()).
		Str("target", cs.GetTarget()).
		Dur("duration", time.Since(start)).
		Msg("cloud storage preflight probe passed")
	return bus.NewMessage(message.ID(), cs)
}
