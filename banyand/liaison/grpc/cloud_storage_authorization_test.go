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

package grpc

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/liaison/pkg/auth"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

type cloudDecisionObserver struct {
	decisions []Decision
	reasons   []DecisionReason
}

func (o *cloudDecisionObserver) ObserveDecision(_, _ string, decision Decision, reason DecisionReason) {
	o.decisions = append(o.decisions, decision)
	o.reasons = append(o.reasons, reason)
}

func TestCloudStorageAuthorizationReportsFinalDecision(t *testing.T) {
	path := filepath.Join(t.TempDir(), "security.yaml")
	require.NoError(t, os.WriteFile(path, []byte(mockPolicyYaml), 0o600))
	reloader := auth.InitAuthReloader()
	require.NoError(t, reloader.ConfigAuthReloader(path, false, logger.GetLogger("cloud-observer-test")))
	for _, tc := range []struct {
		user     string
		decision Decision
		code     codes.Code
	}{
		{"team-writer", DecisionDeny, codes.PermissionDenied},
		{"ops-admin", DecisionAllow, codes.OK},
	} {
		t.Run(tc.user, func(t *testing.T) {
			observer := &cloudDecisionObserver{}
			method := "/banyandb.database.v1.GroupRegistryService/Create"
			policy, ok := GlobalMethodPolicies().Policy(method)
			require.True(t, ok)
			require.Equal(t, auth.PermissionClusterAdmin, policy.ConditionalPermission)
			interceptor := NewAuthorizationInterceptor(reloader, GlobalMethodPolicies(), observer)
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("username", tc.user, "password", "secret"))
			request := &databasev1.GroupRegistryServiceCreateRequest{Group: sampleCloudGroup("team_a")}
			_, err := interceptor(ctx, request, &grpclib.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
				return nil, requireCloudStorageAdmin(ctx)
			})
			require.Equal(t, tc.code, status.Code(err))
			require.Equal(t, []Decision{tc.decision}, observer.decisions)
			if tc.decision == DecisionDeny {
				require.Equal(t, []DecisionReason{DecisionReasonPermissionMissing}, observer.reasons)
			}
		})
	}
}

func TestCloudStorageAuthorizationObservesUnchangedUpdate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "security.yaml")
	require.NoError(t, os.WriteFile(path, []byte(mockPolicyYaml), 0o600))
	reloader := auth.InitAuthReloader()
	require.NoError(t, reloader.ConfigAuthReloader(path, false, logger.GetLogger("cloud-update-observer-test")))
	group := sampleCloudGroup("team_a", sampleStage("cold", "", &commonv1.CloudStorage{Provider: "s3", Target: "bucket"}))
	groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{"team_a": group}}
	srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, metrics: newBypassMetrics()}
	request := &databasev1.GroupRegistryServiceUpdateRequest{Group: proto.Clone(group).(*commonv1.Group)}
	request.Group.ResourceOpts.Ttl.Num = 14
	observer := &cloudDecisionObserver{}
	interceptor := NewAuthorizationInterceptor(reloader, GlobalMethodPolicies(), observer)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("username", "team-writer", "password", "secret"))
	_, err := interceptor(ctx, request, &grpclib.UnaryServerInfo{FullMethod: "/banyandb.database.v1.GroupRegistryService/Update"},
		func(ctx context.Context, _ any) (any, error) { return srv.Update(ctx, request) })
	require.NoError(t, err)
	require.Equal(t, []Decision{DecisionAllow}, observer.decisions)
	require.Equal(t, 1, groups.updateCalls)
}
