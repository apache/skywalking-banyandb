// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	schemav1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/schema/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/importer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/schemasync"
)

type fixtureSchema interface {
	proto.Message
	GetMetadata() *commonv1.Metadata
	GetCreatedAt() *timestamppb.Timestamp
}

// runFixtureLifetimes finishes preparing the disposable transfer source after its writers stop.
// OAP registers schemas at startup, while trace-mocker deliberately seeds earlier data. Recreate
// those fixture schemas with a lifetime covering their actual exported timestamps: updates must
// preserve CreatedAt, and omitting the query clamp would hide an invalid fixture. Resource deletion
// retains the physical rows; keeping each schema ID also retains their association with its data.
// This is fixture preparation, never part of the importer or a production schema reset command.
// A schema-only artifact may instead supply an explicit lifetime before the mocker starts.
func runFixtureLifetimes(args []string) int {
	if len(args) != 2 && len(args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: checker fixture-lifetimes <source host:grpc-port> <fixture artifact> [RFC3339 created_at]")
		return 2
	}
	var explicitStart *string
	if len(args) == 3 {
		explicitStart = &args[2]
	}
	if err := prepareFixtureLifetimes(args[0], args[1], explicitStart); err != nil {
		fmt.Fprintln(os.Stderr, "prepare transfer fixture lifetimes:", err)
		return 1
	}
	return 0
}

func prepareFixtureLifetimes(addr, dir string, explicitStart *string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	art, err := importer.OpenArtifact(ctx, dir, false)
	if err != nil {
		return err
	}
	starts, err := fixturePreparationStarts(art, explicitStart)
	if err != nil {
		return err
	}
	populated := fixturePopulatedResources(art.Manifest)
	var resources []fixtureSchema
	for _, s := range art.Streams {
		resources = append(resources, s)
	}
	for _, s := range art.Measures {
		resources = append(resources, s)
	}
	for _, s := range art.Traces {
		resources = append(resources, s)
	}
	slices.SortFunc(resources, func(a, b fixtureSchema) int {
		return strings.Compare(a.GetMetadata().GetGroup()+"/"+a.GetMetadata().GetName(), b.GetMetadata().GetGroup()+"/"+b.GetMetadata().GetName())
	})
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	wait := &schemav1.AwaitSchemaAppliedRequest{Timeout: durationpb.New(time.Minute)}
	prepared := map[string]fixtureSchema{}
	for _, resource := range resources {
		md := resource.GetMetadata()
		start, ok := starts[md.GetGroup()]
		if !ok || (explicitStart == nil && !populated[md.GetGroup()+"/"+md.GetName()]) ||
			resource.GetCreatedAt() == nil || !start.Before(resource.GetCreatedAt().AsTime()) {
			continue
		}
		kind, rev, recreateErr := recreateFixtureSchema(ctx, conn, resource, start)
		if recreateErr != nil {
			return fmt.Errorf("%s/%s: %w", md.GetGroup(), md.GetName(), recreateErr)
		}
		wait.Keys = append(wait.Keys, &schemav1.SchemaKey{Kind: kind, Group: md.GetGroup(), Name: md.GetName()})
		wait.MinRevisions = append(wait.MinRevisions, rev)
		prepared[kind+"/"+md.GetGroup()+"/"+md.GetName()] = resource
		fmt.Fprintf(os.Stderr, "fixture %s/%s created_at=%s (schema ID %d retained)\n", md.GetGroup(), md.GetName(), start.Format(time.RFC3339Nano), md.GetId())
	}
	if len(wait.Keys) == 0 {
		return nil
	}
	resp, err := schemav1.NewSchemaBarrierServiceClient(conn).AwaitSchemaApplied(ctx, wait)
	if err != nil {
		return err
	}
	if !resp.GetApplied() {
		return fmt.Errorf("fixture schemas were not applied: %v", resp.GetLaggards())
	}
	for group := range starts {
		if err = schemasync.ListGroup(ctx, conn, art.Groups[group], func(kind string, msg proto.Message) error {
			resource, ok := msg.(fixtureSchema)
			if !ok {
				return nil
			}
			md := resource.GetMetadata()
			key := kind + "/" + md.GetGroup() + "/" + md.GetName()
			original, ok := prepared[key]
			if !ok {
				return nil
			}
			if md.GetId() != original.GetMetadata().GetId() || !resource.GetCreatedAt().AsTime().Equal(starts[group]) ||
				!proto.Equal(importer.PrepareForWrite(original), importer.PrepareForWrite(resource)) {
				return fmt.Errorf("fixture %s changed its ID, lifetime or definition", key)
			}
			delete(prepared, key)
			return nil
		}); err != nil {
			return err
		}
	}
	if len(prepared) > 0 {
		return fmt.Errorf("%d fixture schemas missing after recreation", len(prepared))
	}
	return nil
}

func fixturePreparationStarts(art *importer.Artifact, explicitStart *string) (map[string]time.Time, error) {
	if explicitStart == nil {
		return fixtureStarts(art.Manifest)
	}
	if !art.Manifest.SchemaOnly {
		return nil, fmt.Errorf("an explicit fixture lifetime requires a schema-only artifact")
	}
	start, err := time.Parse(time.RFC3339Nano, *explicitStart)
	if err != nil {
		return nil, fmt.Errorf("invalid fixture created_at: %w", err)
	}
	if err = timestamppb.New(start).CheckValid(); err != nil {
		return nil, fmt.Errorf("invalid fixture created_at: %w", err)
	}
	starts := map[string]time.Time{}
	for group := range art.Groups {
		if fixtureGroup(group) {
			starts[group] = start.UTC()
		}
	}
	return starts, nil
}

func fixtureGroup(group string) bool {
	switch group {
	case "sw_records", "sw_trace", "sw_metadata", "sw_metricsMinute", "sw_metricsHour", "sw_metricsDay":
		return true
	default:
		return false
	}
}

func fixturePopulatedResources(m *manifest.Manifest) map[string]bool {
	populated := map[string]bool{}
	for _, u := range m.Units {
		for _, source := range u.Sources {
			for name, count := range source.RowCounts {
				if count > 0 {
					populated[u.Group+"/"+name] = true
				}
			}
			for _, shard := range source.Shards {
				for name, count := range shard.RowCounts {
					if count > 0 {
						populated[u.Group+"/"+name] = true
					}
				}
			}
		}
	}
	return populated
}

// fixtureStarts derives lifetimes only for this suite's OAP groups, from the rows it seeded.
// Index-mode units without row bounds use their recorded segment start, including its time zone.
func fixtureStarts(m *manifest.Manifest) (map[string]time.Time, error) {
	starts := map[string]time.Time{}
	for i := range m.Units {
		u := &m.Units[i]
		if !fixtureGroup(u.Group) {
			continue
		}
		ts := u.MinTimestamp
		if ts == 0 {
			var err error
			ts, err = segmentStart(m, u)
			if err != nil {
				return nil, err
			}
		}
		start := time.Unix(0, ts).UTC()
		if previous, ok := starts[u.Group]; !ok || start.Before(previous) {
			starts[u.Group] = start
		}
	}
	return starts, nil
}

func recreateFixtureSchema(ctx context.Context, conn *grpc.ClientConn, resource fixtureSchema, start time.Time) (string, int64, error) {
	spec := proto.Clone(resource)
	createdAt := timestamppb.New(start)
	switch s := spec.(type) {
	case *databasev1.Stream:
		s.CreatedAt = createdAt
		client := databasev1.NewStreamRegistryServiceClient(conn)
		if _, err := client.Delete(ctx, &databasev1.StreamRegistryServiceDeleteRequest{Metadata: s.Metadata}); err != nil {
			return "", 0, err
		}
		resp, err := client.Create(ctx, &databasev1.StreamRegistryServiceCreateRequest{Stream: s})
		return "stream", resp.GetModRevision(), err
	case *databasev1.Measure:
		s.CreatedAt = createdAt
		client := databasev1.NewMeasureRegistryServiceClient(conn)
		if _, err := client.Delete(ctx, &databasev1.MeasureRegistryServiceDeleteRequest{Metadata: s.Metadata}); err != nil {
			return "", 0, err
		}
		resp, err := client.Create(ctx, &databasev1.MeasureRegistryServiceCreateRequest{Measure: s})
		return "measure", resp.GetModRevision(), err
	case *databasev1.Trace:
		s.CreatedAt = createdAt
		client := databasev1.NewTraceRegistryServiceClient(conn)
		if _, err := client.Delete(ctx, &databasev1.TraceRegistryServiceDeleteRequest{Metadata: s.Metadata}); err != nil {
			return "", 0, err
		}
		resp, err := client.Create(ctx, &databasev1.TraceRegistryServiceCreateRequest{Trace: s})
		return "trace", resp.GetModRevision(), err
	default:
		return "", 0, fmt.Errorf("unexpected fixture schema %T", resource)
	}
}
