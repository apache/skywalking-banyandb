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

package cmdsetup

import (
	"context"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/spf13/cobra"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/banyand/liaison/grpc"
	"github.com/apache/skywalking-banyandb/banyand/liaison/http"
	"github.com/apache/skywalking-banyandb/banyand/measure"
	"github.com/apache/skywalking-banyandb/banyand/metadata/service"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/observability/logging"
	"github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/banyand/property"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/query"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/banyand/stream"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/banyand/transfer/export"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

// standaloneGRPCStartup preserves the gRPC server's configuration and pre-run
// order while its service is registered earlier for shutdown.
type standaloneGRPCStartup interface {
	run.Config
	run.PreRunner
	run.Role
}

type standaloneGRPCSetup struct{ standaloneGRPCStartup }

type standaloneGRPCService struct{ run.Service }

func newStandaloneCmd(runners ...run.Unit) *cobra.Command {
	l := logger.GetLogger("bootstrap")
	ctx := context.Background()
	dataPipeline := queue.Local()
	metaSvc, err := service.NewService()
	if err != nil {
		l.Fatal().Err(err).Msg("failed to initiate metadata service")
	}
	metaSvc.SetSnapshotPipeline(dataPipeline)
	metricSvc := services.NewMetricService(metaSvc, dataPipeline, "standalone", nil)
	metaSvc.SetMetricsRegistry(metricSvc)
	pm := protector.NewMemory(metricSvc)
	logSvc := logging.NewService(nativeLogSink, nativeLoggingConfig, metaSvc, dataPipeline, pm, metricSvc)
	logSvc.SetNodeType("standalone")
	propertySvc, err := property.NewService(metaSvc, dataPipeline, nil, metricSvc, pm)
	if err != nil {
		l.Fatal().Err(err).Msg("failed to initiate property service")
	}
	streamSvc, err := stream.NewStandalone(metaSvc, dataPipeline, metricSvc, pm)
	if err != nil {
		l.Fatal().Err(err).Msg("failed to initiate stream service")
	}
	traceSvc, err := trace.NewService(metaSvc, dataPipeline, metricSvc, pm)
	if err != nil {
		l.Fatal().Err(err).Msg("failed to initiate trace service")
	}
	var srvMetrics *grpcprom.ServerMetrics
	srvMetrics.UnaryServerInterceptor()
	srvMetrics.UnaryServerInterceptor()
	measureSvc, err := measure.NewStandalone(metaSvc, dataPipeline, nil, metricSvc, pm)
	if err != nil {
		l.Fatal().Err(err).Msg("failed to initiate measure service")
	}
	exportSvc := export.NewService(metaSvc, dataPipeline, export.Backends{
		commonv1.Catalog_CATALOG_STREAM:   export.MustBackend(streamSvc, "stream"),
		commonv1.Catalog_CATALOG_MEASURE:  export.MustBackend(measureSvc, "measure"),
		commonv1.Catalog_CATALOG_TRACE:    export.MustBackend(traceSvc, "trace"),
		commonv1.Catalog_CATALOG_PROPERTY: export.MustBackend(propertySvc, "property"),
	})
	q, err := query.NewService(ctx, streamSvc, measureSvc, traceSvc, metaSvc, dataPipeline, metricSvc, false, pm)
	if err != nil {
		l.Fatal().Err(err).Msg("failed to initiate query processor")
	}
	cloudIndexSvc := cloud.NewIndexService(metaSvc, export.MustBackend(propertySvc, "property").GetDataPath)
	cloudProbeSvc := cloud.NewProbeService(dataPipeline)
	nr := grpc.NewLocalNodeRegistry()
	grpcServer := grpc.NewServer(ctx, dataPipeline, dataPipeline, dataPipeline, metaSvc, grpc.NodeRegistries{
		MeasureLiaisonNodeRegistry: nr,
		StreamLiaisonNodeRegistry:  nr,
		PropertyNodeRegistry:       nr,
		TraceLiaisonNodeRegistry:   nr,
	}, metricSvc, pm, nil)
	profSvc := observability.NewProfService()
	httpServer := http.NewServer(grpcServer.GetAuthReloader())

	var units []run.Unit
	units = append(units, runners...)
	// Stop ingress before the pipeline and storage it uses.
	units = append(units,
		standaloneGRPCService{grpcServer.(run.Service)},
		dataPipeline,
		metricSvc,
		metaSvc,
		cloudIndexSvc,
		pm,
		logSvc,
		propertySvc,
		measureSvc,
		streamSvc,
		traceSvc,
		exportSvc,
		cloudProbeSvc,
		q,
		standaloneGRPCSetup{grpcServer.(standaloneGRPCStartup)},
		httpServer,
		profSvc,
	)
	standaloneGroup := run.NewGroup("standalone")
	// Meta the run Group units.
	standaloneGroup.Register(units...)

	standaloneCmd := &cobra.Command{
		Use:     "standalone",
		Version: version.Build(),
		Short:   "Run as the standalone server",
		RunE: func(_ *cobra.Command, _ []string) (err error) {
			// Cobra short-circuits the post-run hooks on a non-nil RunE
			// return (command.go: `if err := c.RunE(...); err != nil { return err }`),
			// so PersistentPostRunE in root.go does not fire on the
			// error path. Drain the artifact sink here so queued panic
			// records make it to disk before main exits with non-zero.
			// ShutdownSupervisor is idempotent; the success-path call
			// in PersistentPostRunE is harmless.
			defer ShutdownSupervisor()
			nodeID, err := common.GenerateNode(grpcServer.GetPort(), httpServer.GetPort(), nil,
				metaSvc.GetSchemaServerPort(), metaSvc.GetSchemaGossipPort())
			if err != nil {
				return err
			}
			logger.GetLogger().Info().Msg("starting as a standalone server")
			// Spawn our go routines and wait for shutdown. The Run context is
			// derived from SupervisorContext so that a panic recovered anywhere
			// in the process, including goroutines spawned via run.Go, fires
			// cancellation here.
			if err := standaloneGroup.Run(context.WithValue(SupervisorContext(), common.ContextNodeKey, nodeID)); err != nil {
				logger.GetLogger().Error().Err(err).Stack().Str("name", standaloneGroup.Name()).Msg("Exit")
				return err
			}
			return nil
		},
	}
	standaloneCmd.Flags().AddFlagSet(standaloneGroup.RegisterFlags().FlagSet)
	// This role registers a consumer for the native log sink, so the root
	// command may safely attach it when this is the command being run.
	if standaloneCmd.Annotations == nil {
		standaloneCmd.Annotations = map[string]string{}
	}
	standaloneCmd.Annotations[nativeLoggingAnnotation] = "supported"
	return standaloneCmd
}
