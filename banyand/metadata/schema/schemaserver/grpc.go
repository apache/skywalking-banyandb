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

package schemaserver

import (
	"context"
	"errors"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	propertyv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/property/v1"
	schemav1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/schema/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/property/db"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

var schemaServerScope = observability.RootScope.SubScope("schema_server")

type serverMetrics struct {
	totalStarted  meter.Counter
	totalFinished meter.Counter
	totalErr      meter.Counter
	totalLatency  meter.Counter
}

func newServerMetrics(factory observability.Factory) *serverMetrics {
	return &serverMetrics{
		totalStarted:  factory.NewCounter("total_started", "method"),
		totalFinished: factory.NewCounter("total_finished", "method"),
		totalErr:      factory.NewCounter("total_err", "method"),
		totalLatency:  factory.NewCounter("total_latency", "method"),
	}
}

type schemaManagementServer struct {
	schemav1.UnimplementedSchemaManagementServiceServer
	server   *server
	watchers *watcherManager
	l        *logger.Logger
	metrics  *serverMetrics
}

// InsertSchema inserts a new schema property.
func (s *schemaManagementServer) InsertSchema(ctx context.Context, req *schemav1.InsertSchemaRequest) (*schemav1.InsertSchemaResponse, error) {
	if req.Property == nil {
		return nil, errInvalidRequest("property is required")
	}
	if req.Property.Metadata == nil {
		return nil, errInvalidRequest("metadata should not be nil")
	}
	if req.Property.Metadata.ModRevision == 0 {
		return nil, errInvalidRequest("mod_revision should be set")
	}
	s.metrics.totalStarted.Inc(1, "insert")
	start := time.Now()
	defer func() {
		s.metrics.totalFinished.Inc(1, "insert")
		s.metrics.totalLatency.Inc(time.Since(start).Seconds(), "insert")
	}()
	req.Property.Metadata.Group = schema.SchemaGroup
	existQuery := &propertyv1.QueryRequest{
		Groups: []string{schema.SchemaGroup},
		Name:   req.Property.Metadata.Name,
		Ids:    []string{req.Property.Id},
	}
	existing, queryErr := s.server.db.Query(ctx, existQuery)
	if queryErr != nil {
		s.metrics.totalErr.Inc(1, "insert")
		s.l.Error().Err(queryErr).Msg("failed to check schema existence")
		return nil, queryErr
	}
	for _, result := range existing {
		if result.DeleteTime() == 0 {
			s.metrics.totalErr.Inc(1, "insert")
			return nil, status.Error(codes.AlreadyExists, "schema already exists")
		}
	}
	id := db.GetPropertyID(req.Property)
	if updateErr := s.server.db.Update(ctx, defaultShardID, id, req.Property); updateErr != nil {
		s.metrics.totalErr.Inc(1, "insert")
		s.l.Error().Err(updateErr).Msg("failed to insert schema")
		return nil, updateErr
	}
	s.watchers.Broadcast(&schemav1.WatchSchemasResponse{
		EventType: schemav1.SchemaEventType_SCHEMA_EVENT_TYPE_INSERT,
		Property:  req.Property,
	})
	return &schemav1.InsertSchemaResponse{}, nil
}

// UpdateSchema updates an existing schema property.
func (s *schemaManagementServer) UpdateSchema(ctx context.Context, req *schemav1.UpdateSchemaRequest) (*schemav1.UpdateSchemaResponse, error) {
	if req.Property == nil {
		return nil, errInvalidRequest("property is required")
	}
	if req.Property.Metadata == nil {
		return nil, errInvalidRequest("metadata should not be nil")
	}
	if req.Property.Metadata.ModRevision == 0 {
		return nil, errInvalidRequest("mod_revision should be set")
	}
	s.metrics.totalStarted.Inc(1, "update")
	start := time.Now()
	defer func() {
		s.metrics.totalFinished.Inc(1, "update")
		s.metrics.totalLatency.Inc(time.Since(start).Seconds(), "update")
	}()
	req.Property.Metadata.Group = schema.SchemaGroup
	id := db.GetPropertyID(req.Property)
	if updateErr := s.server.db.Update(ctx, defaultShardID, id, req.Property); updateErr != nil {
		s.metrics.totalErr.Inc(1, "update")
		s.l.Error().Err(updateErr).Msg("failed to update schema")
		return nil, updateErr
	}
	s.watchers.Broadcast(&schemav1.WatchSchemasResponse{
		EventType: schemav1.SchemaEventType_SCHEMA_EVENT_TYPE_UPDATE,
		Property:  req.Property,
	})
	return &schemav1.UpdateSchemaResponse{}, nil
}

const listSchemasBatchSize = 100

// ListSchemas lists schema properties via server streaming.
func (s *schemaManagementServer) ListSchemas(req *schemav1.ListSchemasRequest,
	stream grpc.ServerStreamingServer[schemav1.ListSchemasResponse],
) error {
	if req.Query == nil {
		return errInvalidRequest("query is required")
	}
	s.metrics.totalStarted.Inc(1, "list")
	start := time.Now()
	defer func() {
		s.metrics.totalFinished.Inc(1, "list")
		s.metrics.totalLatency.Inc(time.Since(start).Seconds(), "list")
	}()
	req.Query.Groups = []string{schema.SchemaGroup}
	results, queryErr := s.server.db.Query(stream.Context(), req.Query)
	if queryErr != nil {
		s.metrics.totalErr.Inc(1, "list")
		s.l.Error().Err(queryErr).Msg("failed to list schemas")
		return queryErr
	}
	for batchStart := 0; batchStart < len(results); batchStart += listSchemasBatchSize {
		batchEnd := batchStart + listSchemasBatchSize
		if batchEnd > len(results) {
			batchEnd = len(results)
		}
		batch := results[batchStart:batchEnd]
		props := make([]*propertyv1.Property, 0, len(batch))
		deleteTimes := make([]int64, 0, len(batch))
		for _, result := range batch {
			var p propertyv1.Property
			if unmarshalErr := protojson.Unmarshal(result.Source(), &p); unmarshalErr != nil {
				s.metrics.totalErr.Inc(1, "list")
				return unmarshalErr
			}
			props = append(props, &p)
			deleteTimes = append(deleteTimes, result.DeleteTime())
		}
		if sendErr := stream.Send(&schemav1.ListSchemasResponse{Properties: props, DeleteTimes: deleteTimes}); sendErr != nil {
			s.metrics.totalErr.Inc(1, "list")
			return sendErr
		}
	}
	return nil
}

// DeleteSchema deletes a schema property.
func (s *schemaManagementServer) DeleteSchema(ctx context.Context, req *schemav1.DeleteSchemaRequest) (*schemav1.DeleteSchemaResponse, error) {
	if req.Delete == nil || req.UpdateAt == nil {
		return nil, errInvalidRequest("delete request is required")
	}
	s.metrics.totalStarted.Inc(1, "delete")
	start := time.Now()
	defer func() {
		s.metrics.totalFinished.Inc(1, "delete")
		s.metrics.totalLatency.Inc(time.Since(start).Seconds(), "delete")
	}()
	query := &propertyv1.QueryRequest{
		Groups: []string{schema.SchemaGroup},
		Name:   req.Delete.Name,
	}
	if req.Delete.Id != "" {
		query.Ids = []string{req.Delete.Id}
	}
	results, queryErr := s.server.db.Query(ctx, query)
	if queryErr != nil {
		s.metrics.totalErr.Inc(1, "delete")
		s.l.Error().Err(queryErr).Msg("failed to delete schema")
		return nil, queryErr
	}
	if len(results) == 0 {
		return &schemav1.DeleteSchemaResponse{Found: false}, nil
	}
	ids := make([][]byte, 0, len(results))
	var deletedProps []*propertyv1.Property
	for _, result := range results {
		if result.DeleteTime() > 0 {
			continue
		}
		ids = append(ids, result.ID())
		var p propertyv1.Property
		if unmarshalErr := protojson.Unmarshal(result.Source(), &p); unmarshalErr != nil {
			s.metrics.totalErr.Inc(1, "delete")
			s.l.Error().Err(unmarshalErr).Msg("failed to unmarshal property for delete broadcast")
			return nil, unmarshalErr
		}
		deletedProps = append(deletedProps, &p)
	}
	if len(ids) == 0 {
		return &schemav1.DeleteSchemaResponse{Found: false}, nil
	}
	if deleteErr := s.server.db.Delete(ctx, ids, req.UpdateAt.AsTime()); deleteErr != nil {
		s.metrics.totalErr.Inc(1, "delete")
		s.l.Error().Err(deleteErr).Msg("failed to delete schema")
		return nil, deleteErr
	}
	deleteTimeNano := req.UpdateAt.AsTime().UnixNano()
	for _, dp := range deletedProps {
		s.watchers.Broadcast(&schemav1.WatchSchemasResponse{
			EventType:  schemav1.SchemaEventType_SCHEMA_EVENT_TYPE_DELETE,
			Property:   dp,
			DeleteTime: deleteTimeNano,
		})
	}
	return &schemav1.DeleteSchemaResponse{Found: true}, nil
}

// RepairSchema repairs a schema property with the specified delete time.
func (s *schemaManagementServer) RepairSchema(ctx context.Context, req *schemav1.RepairSchemaRequest) (*schemav1.RepairSchemaResponse, error) {
	if req.Property == nil {
		return nil, errInvalidRequest("property is required")
	}
	if req.Property.Metadata == nil {
		return nil, errInvalidRequest("metadata should not be nil")
	}
	if req.Property.Metadata.ModRevision == 0 {
		return nil, errInvalidRequest("mod_revision should be set")
	}
	s.metrics.totalStarted.Inc(1, "repair")
	start := time.Now()
	defer func() {
		s.metrics.totalFinished.Inc(1, "repair")
		s.metrics.totalLatency.Inc(time.Since(start).Seconds(), "repair")
	}()
	req.Property.Metadata.Group = schema.SchemaGroup
	id := db.GetPropertyID(req.Property)
	if repairErr := s.server.db.Repair(ctx, id, uint64(defaultShardID), req.Property, req.DeleteTime); repairErr != nil {
		s.metrics.totalErr.Inc(1, "repair")
		s.l.Error().Err(repairErr).Msg("failed to repair schema")
		return nil, repairErr
	}
	return &schemav1.RepairSchemaResponse{}, nil
}

// broadcastRepair tells the watchers about a repair that changed the store, whether it came
// from RepairSchema or from gossip. The insert or delete it overtook finds the change already
// stored and broadcasts nothing, so this is the only event the watchers get.
func (s *schemaManagementServer) broadcastRepair(property *propertyv1.Property, deleteTime int64) {
	eventType := schemav1.SchemaEventType_SCHEMA_EVENT_TYPE_INSERT
	if deleteTime > 0 {
		eventType = schemav1.SchemaEventType_SCHEMA_EVENT_TYPE_DELETE
	}
	s.watchers.Broadcast(&schemav1.WatchSchemasResponse{
		EventType:  eventType,
		Property:   property,
		DeleteTime: deleteTime,
	})
}

type schemaUpdateServer struct {
	schemav1.UnimplementedSchemaUpdateServiceServer
	server   *server
	watchers *watcherManager
	l        *logger.Logger
	metrics  *serverMetrics
}

// WatchSchemas implements bi-directional streaming for schema change events.
// Clients send requests on the stream to trigger replay (with max_revision and metadata_only).
// The server continuously pushes live events and replays historical data on request.
func (s *schemaUpdateServer) WatchSchemas(
	stream grpc.BidiStreamingServer[schemav1.WatchSchemasRequest, schemav1.WatchSchemasResponse],
) error {
	id, ch := s.watchers.Subscribe()
	defer s.watchers.Unsubscribe(id)

	reqCh := make(chan *schemav1.WatchSchemasRequest, 1)
	reqErrCh := make(chan error, 1)
	run.Go(stream.Context(), "schema-watcher-recv", s.l, func(_ context.Context) {
		for {
			req, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) {
					close(reqCh)
					return
				}
				reqErrCh <- err
				close(reqCh)
				return
			}
			reqCh <- req
		}
	})

	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case err := <-reqErrCh:
			return err
		case req, ok := <-reqCh:
			if !ok {
				return nil
			}
			if replayErr := s.replaySchemas(stream, req); replayErr != nil {
				return replayErr
			}
			if doneErr := stream.Send(&schemav1.WatchSchemasResponse{
				EventType: schemav1.SchemaEventType_SCHEMA_EVENT_TYPE_REPLAY_DONE,
			}); doneErr != nil {
				return doneErr
			}
		case resp, ok := <-ch:
			if !ok {
				return nil
			}
			if sendErr := stream.Send(resp); sendErr != nil {
				return sendErr
			}
		}
	}
}

func (s *schemaUpdateServer) replaySchemas(
	stream grpc.BidiStreamingServer[schemav1.WatchSchemasRequest, schemav1.WatchSchemasResponse],
	req *schemav1.WatchSchemasRequest,
) error {
	metadataOnly := len(req.TagProjection) > 0
	query := &propertyv1.QueryRequest{
		Groups:   []string{schema.SchemaGroup},
		Criteria: req.Criteria,
	}
	results, err := s.server.db.Query(stream.Context(), query)
	if err != nil {
		return err
	}
	for _, result := range results {
		var p propertyv1.Property
		if unmarshalErr := protojson.Unmarshal(result.Source(), &p); unmarshalErr != nil {
			s.metrics.totalErr.Inc(1, "replay")
			return unmarshalErr
		}
		if metadataOnly {
			p.Tags = filterTags(p.Tags, req.TagProjection)
		}
		eventType := schemav1.SchemaEventType_SCHEMA_EVENT_TYPE_INSERT
		dt := result.DeleteTime()
		if dt > 0 {
			eventType = schemav1.SchemaEventType_SCHEMA_EVENT_TYPE_DELETE
		}
		if sendErr := stream.Send(&schemav1.WatchSchemasResponse{
			EventType:    eventType,
			Property:     &p,
			MetadataOnly: metadataOnly,
			DeleteTime:   dt,
		}); sendErr != nil {
			return sendErr
		}
	}
	return nil
}

func filterTags(tags []*modelv1.Tag, projection []string) []*modelv1.Tag {
	allowed := make(map[string]struct{}, len(projection))
	for _, key := range projection {
		allowed[key] = struct{}{}
	}
	filtered := make([]*modelv1.Tag, 0, len(projection))
	for _, tag := range tags {
		if _, ok := allowed[tag.GetKey()]; ok {
			filtered = append(filtered, tag)
		}
	}
	return filtered
}

func errInvalidRequest(msg string) error {
	return &invalidRequestError{msg: msg}
}

type invalidRequestError struct {
	msg string
}

func (e *invalidRequestError) Error() string {
	return "invalid request: " + e.msg
}

// GRPCStatus returns the gRPC status for this error.
func (e *invalidRequestError) GRPCStatus() *status.Status {
	return status.New(codes.InvalidArgument, e.Error())
}
