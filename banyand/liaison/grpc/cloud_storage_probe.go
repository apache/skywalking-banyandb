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
	"errors"
	"fmt"
	"sort"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/api/validate"
	"github.com/apache/skywalking-banyandb/banyand/liaison/pkg/auth"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/banyand/queue/pub"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

func (rs *groupRegistryServer) verifyCloudStorageCreate(ctx context.Context, group *commonv1.Group) error {
	if !hasAnyCloudStorage(group) {
		return nil
	}
	if err := validate.Group(group); err != nil {
		return err
	}
	if err := requireCloudStorageAdmin(ctx); err != nil {
		return err
	}
	for idx, stage := range group.GetResourceOpts().GetStages() {
		cs := stage.GetCloudStorage()
		if cs == nil || !cs.GetVerifyOnSave() {
			continue
		}
		if err := rs.probeCloudStage(ctx, group, idx); err != nil {
			return err
		}
	}
	return nil
}

func (rs *groupRegistryServer) verifyCloudStorageUpdate(ctx context.Context, group *commonv1.Group) error {
	if !hasAnyCloudStorage(group) {
		return nil
	}
	if err := validate.Group(group); err != nil {
		return err
	}
	prev, err := rs.schemaRegistry.GroupRegistry().GetGroup(ctx, group.GetMetadata().GetName())
	if err != nil {
		return err
	}
	if err := validate.GroupUpdate(prev, group); err != nil {
		return fmt.Errorf("validation failed: %w", err)
	}
	if cloudStorageChanged(prev, group) {
		if err := requireCloudStorageAdmin(ctx); err != nil {
			return err
		}
	}
	for _, idx := range stagesToProbeOnUpdate(prev, group) {
		if err := rs.probeCloudStage(ctx, group, idx); err != nil {
			return err
		}
	}
	return nil
}

func requireCloudStorageAdmin(ctx context.Context) error {
	snapshot, ok := SnapshotFromContext(ctx)
	if !ok || !snapshot.RBACEnabled() {
		return nil
	}
	principal, hasPrincipal := PrincipalFromContext(ctx)
	if !hasPrincipal || !snapshot.Allows(principal, auth.PermissionClusterAdmin) {
		if decision, exists := postTransformDecisionFromContext(ctx); exists {
			decision.decision = DecisionDeny
			decision.reason = DecisionReasonPermissionMissing
		}
		return status.Error(codes.PermissionDenied, "configuring cloud_storage on a group requires cluster:admin permission")
	}
	return nil
}

func (rs *groupRegistryServer) probeCloudStage(ctx context.Context, group *commonv1.Group, stageIdx int) error {
	stages := group.GetResourceOpts().GetStages()
	stage := stages[stageIdx]
	if rs.dataClient == nil {
		return status.Errorf(codes.Unavailable, "cloud storage verification unavailable for stage %q: no data pipeline configured", stage.GetName())
	}

	msg, err := buildProbeMessage(rs.dataClient, rs.standalone, stages, stageIdx)
	if err != nil {
		return err
	}
	fut, err := rs.dataClient.Publish(ctx, data.TopicCloudStorageProbe, msg)
	if err != nil {
		return status.Errorf(codes.Unavailable, "cloud storage verification dispatch failed for stage %q: %v", stage.GetName(), err)
	}
	reply, err := fut.Get()
	if err != nil {
		var remoteErr *pub.RemoteResponseError
		if errors.As(err, &remoteErr) {
			return status.Errorf(codes.FailedPrecondition, "cloud storage verification failed for stage %q: %v", stage.GetName(), err)
		}
		return status.Errorf(codes.Unavailable, "cloud storage verification failed for stage %q: %v", stage.GetName(), err)
	}
	if busErr, ok := reply.Data().(*common.Error); ok {
		return status.Errorf(codes.FailedPrecondition, "cloud storage verification failed for stage %q: %s", stage.GetName(), busErr.Error())
	}
	return nil
}

func buildProbeMessage(dataClient queue.Client, standalone bool, stages []*commonv1.LifecycleStage, stageIdx int) (bus.Message, error) {
	msgID := bus.MessageID(time.Now().UnixNano())
	cs := stages[stageIdx].GetCloudStorage()
	if standalone {
		return bus.NewMessage(msgID, cs), nil
	}
	targetNode, err := pickProbeTargetNode(dataClient, stages, stageIdx)
	if err != nil {
		return bus.Message{}, err
	}
	return bus.NewMessageWithNode(msgID, targetNode, cs), nil
}

func pickProbeTargetNode(dataClient queue.Client, stages []*commonv1.LifecycleStage, stageIdx int) (string, error) {
	stage := stages[stageIdx]
	healthy := append([]string(nil), dataClient.HealthyNodes()...)
	if len(healthy) == 0 {
		return "", status.Errorf(codes.Unavailable, "no healthy data node available to verify cloud storage for stage %q", stage.GetName())
	}
	sort.Strings(healthy)
	healthySet := make(map[string]struct{}, len(healthy))
	for _, n := range healthy {
		healthySet[n] = struct{}{}
	}
	registered := dataClient.GetRouteTable().GetRegistered()

	if sel := stage.GetNodeSelector(); sel != "" {
		node, err := matchHealthyNodeBySelector(registered, healthySet, sel)
		if err != nil {
			return "", status.Errorf(codes.InvalidArgument, "invalid node_selector %q on stage %q: %v", sel, stage.GetName(), err)
		}
		if node == "" {
			return "", status.Errorf(codes.Unavailable, "no healthy data node matches node_selector %q for stage %q", sel, stage.GetName())
		}
		return node, nil
	}

	if stageIdx > 0 {
		if prevSel := stages[stageIdx-1].GetNodeSelector(); prevSel != "" {
			if node, err := matchHealthyNodeBySelector(registered, healthySet, prevSel); err == nil && node != "" {
				return node, nil
			}
		}
	}
	return healthy[0], nil
}

func matchHealthyNodeBySelector(registered []*databasev1.Node, healthySet map[string]struct{}, selector string) (string, error) {
	ls, err := pub.ParseLabelSelector(selector)
	if err != nil {
		return "", err
	}
	var matched []string
	for _, n := range registered {
		name := n.GetMetadata().GetName()
		if _, ok := healthySet[name]; !ok {
			continue
		}
		if ls.Matches(n.GetLabels()) {
			matched = append(matched, name)
		}
	}
	if len(matched) == 0 {
		return "", nil
	}
	sort.Strings(matched)
	return matched[0], nil
}

func hasAnyCloudStorage(group *commonv1.Group) bool {
	for _, stage := range group.GetResourceOpts().GetStages() {
		if stage.GetCloudStorage() != nil {
			return true
		}
	}
	return false
}

func cloudStorageChanged(prev, next *commonv1.Group) bool {
	prevByName := stagesByName(prev)
	for _, stage := range next.GetResourceOpts().GetStages() {
		newCS := stage.GetCloudStorage()
		prevCS := prevByName[stage.GetName()].GetCloudStorage()
		if !proto.Equal(prevCS, newCS) {
			return true
		}
	}
	return false
}

func stagesToProbeOnUpdate(prev, next *commonv1.Group) []int {
	prevByName := stagesByName(prev)
	var indices []int
	for idx, stage := range next.GetResourceOpts().GetStages() {
		newCS := stage.GetCloudStorage()
		if newCS == nil || !newCS.GetVerifyOnSave() {
			continue
		}
		prevCS := prevByName[stage.GetName()].GetCloudStorage()
		if prevCS == nil || prevCS.GetIdentity() != newCS.GetIdentity() || !prevCS.GetVerifyOnSave() {
			indices = append(indices, idx)
		}
	}
	return indices
}

func stagesByName(group *commonv1.Group) map[string]*commonv1.LifecycleStage {
	stages := group.GetResourceOpts().GetStages()
	byName := make(map[string]*commonv1.LifecycleStage, len(stages))
	for _, stage := range stages {
		byName[stage.GetName()] = stage
	}
	return byName
}
