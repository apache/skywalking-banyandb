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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package importer

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	schemav1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/schema/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/schemasync"
)

// restoreTopNResult initializes the query boundary of an empty, import-created
// group's automatic result measure. Update intentionally preserves an existing
// schema's lifetime, so only this owned placeholder may be replaced. Its target
// ID and full definition survive replacement; no artifact rows have been sent.
func restoreTopNResult(ctx context.Context, conn *grpc.ClientConn, action *SchemaAction,
	groupRevision int64, bootstrap *schemaBootstrap,
) (int64, error) {
	if groupRevision <= 0 {
		return 0, fmt.Errorf("group %s was not acknowledged as created by this import", action.Group)
	}
	bounded, cancel := context.WithTimeout(ctx, schemaWaitTimeout)
	defer cancel()
	group, err := databasev1.NewGroupRegistryServiceClient(conn).Get(bounded,
		&databasev1.GroupRegistryServiceGetRequest{Group: action.Group})
	if err != nil {
		return 0, fmt.Errorf("recheck the new group before initializing its result schema: %w", err)
	}
	if group.GetGroup().GetMetadata().GetModRevision() != groupRevision {
		return 0, fmt.Errorf("new group %s changed during schema initialization; its result schema was not replaced", action.Group)
	}
	client := databasev1.NewMeasureRegistryServiceClient(conn)
	want := action.Spec.(*databasev1.Measure)
	var saved *databasev1.Measure
	if bootstrap != nil && bootstrap.Groups[action.Group] != nil {
		saved = bootstrap.Groups[action.Group].Placeholder
	}
	current, err := client.Get(bounded, &databasev1.MeasureRegistryServiceGetRequest{Metadata: want.GetMetadata()})
	if status.Code(err) == codes.NotFound && saved == nil {
		// First let every node apply the automatic placeholder. A later crash
		// after deletion instead resumes from its durable saved definition.
		req := &schemav1.AwaitSchemaAppliedRequest{
			Keys: []*schemav1.SchemaKey{barrierKey(action)}, MinRevisions: []int64{0},
		}
		if err = AwaitSchema(bounded, conn, req, schemaWaitTimeout); err != nil {
			return 0, err
		}
		current, err = client.Get(bounded, &databasev1.MeasureRegistryServiceGetRequest{Metadata: want.GetMetadata()})
	}
	if err != nil && (status.Code(err) != codes.NotFound || saved == nil) {
		return 0, fmt.Errorf("read the automatic result schema of new group %s: %w", action.Group, err)
	}
	stored := current.GetMeasure()
	if stored != nil {
		if len(columnTypeDiffs(measureColumns(want), measureColumns(stored))) != 0 {
			return 0, fmt.Errorf("the automatic result schema of new group %s changed columns", action.Group)
		}
		if saved != nil && (stored.GetMetadata().GetId() != saved.GetMetadata().GetId() ||
			len(DiffFields(schemasync.KindMeasure, saved, stored)) != 0) {
			return 0, fmt.Errorf("the saved result schema of new group %s changed during initialization", action.Group)
		}
		if proto.Equal(want.GetCreatedAt(), stored.GetCreatedAt()) {
			return stored.GetMetadata().GetModRevision(), nil
		}
		if err = bootstrap.remember(action.Group, stored); err != nil {
			return 0, err
		}
		saved = stored
		if err = awaitTopNPlaceholder(bounded, conn, action, stored); err != nil {
			return 0, err
		}
		// There is no CAS delete API. This is confined to an acknowledged new
		// group, before its import sends data, and guarded by its unchanged revision.
		deleted, deleteErr := client.Delete(bounded, &databasev1.MeasureRegistryServiceDeleteRequest{Metadata: stored.GetMetadata()})
		if deleteErr != nil {
			return 0, fmt.Errorf("replace the new group's result placeholder: %w", deleteErr)
		}
		if !deleted.GetDeleted() {
			return 0, fmt.Errorf("the result placeholder of new group %s disappeared during initialization", action.Group)
		}
	}
	if saved == nil {
		return 0, fmt.Errorf("new group %s has no saved result placeholder", action.Group)
	}
	replacement := prepareForWrite(saved, true).(*databasev1.Measure)
	replacement.CreatedAt = want.GetCreatedAt()
	created, err := client.Create(bounded, &databasev1.MeasureRegistryServiceCreateRequest{Measure: replacement})
	if status.Code(err) == codes.AlreadyExists {
		// An automatic creator may race the replacement once. Never loop or
		// accept a changed boundary: the saved checkpoint makes a retry safe.
		current, err = client.Get(bounded, &databasev1.MeasureRegistryServiceGetRequest{Metadata: want.GetMetadata()})
		if err == nil && proto.Equal(current.GetMeasure().GetCreatedAt(), want.GetCreatedAt()) &&
			current.GetMeasure().GetMetadata().GetId() == replacement.GetMetadata().GetId() &&
			len(DiffFields(schemasync.KindMeasure, replacement, current.GetMeasure())) == 0 {
			return current.GetMeasure().GetMetadata().GetModRevision(), nil
		}
		if err == nil {
			err = fmt.Errorf("a concurrent creator replaced the new group's result placeholder; rerun to initialize it before importing data")
		}
	}
	if err != nil {
		return 0, fmt.Errorf("initialize the source lifetime of the new group's result schema: %w", err)
	}
	return created.GetModRevision(), nil
}

// awaitTopNPlaceholder lets automatic creators observe the original placeholder
// and rechecks its identity before replacement. A concurrent automatic recreation
// can still win once; a resume validates its ID and definition in the owned group.
func awaitTopNPlaceholder(ctx context.Context, conn *grpc.ClientConn, action *SchemaAction, stored *databasev1.Measure) error {
	req := &schemav1.AwaitSchemaAppliedRequest{
		Keys: []*schemav1.SchemaKey{barrierKey(action)}, MinRevisions: []int64{stored.GetMetadata().GetModRevision()},
	}
	if err := AwaitSchema(ctx, conn, req, schemaWaitTimeout); err != nil {
		return err
	}
	current, err := databasev1.NewMeasureRegistryServiceClient(conn).Get(ctx,
		&databasev1.MeasureRegistryServiceGetRequest{Metadata: stored.GetMetadata()})
	if err != nil {
		return fmt.Errorf("recheck the applied result placeholder: %w", err)
	}
	if !proto.Equal(stored, current.GetMeasure()) {
		return fmt.Errorf("the result placeholder of new group %s changed before replacement", action.Group)
	}
	return nil
}
