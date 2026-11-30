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
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func (ms *measureService) queryMeasureSchema(ctx context.Context, id identity) (*databasev1.Measure, error) {
	if entity, ok := ms.entityRepo.getMeasure(id); ok {
		return entity, nil
	}
	notLoaded := status.Errorf(codes.Unavailable, "schema %s/%s is not loaded", id.group, id.name)
	if ms.metadataRepo == nil {
		return nil, notLoaded
	}
	registry := ms.metadataRepo.MeasureRegistry()
	if registry == nil {
		return nil, notLoaded
	}
	entity, err := registry.GetMeasure(ctx, &commonv1.Metadata{Group: id.group, Name: id.name})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, status.Errorf(codes.Unavailable, "read query schema %s/%s: %v", id.group, id.name, err)
	}
	if entity == nil {
		return nil, notLoaded
	}
	return entity, nil
}

// clampMeasureQueryTimeRange keeps the first bucket of each schema's lifetime.
// Align before checking emptiness, since an end before CreatedAt may still include
// its bucket. Native begins are aligned too; QL retains explicit time predicates.
// Resolve every group before changing the caller's range.
func (ms *measureService) clampMeasureQueryTimeRange(ctx context.Context, req *modelv1.TimeRange, groups []string, name string, alignBegin bool) (bool, error) {
	begin := req.GetBegin().AsTime()
	var effectiveBegin time.Time
	for _, group := range groups {
		entity, err := ms.queryMeasureSchema(ctx, identity{name: name, group: group})
		if err != nil {
			return false, err
		}
		groupBegin := begin
		var creationBoundary time.Time
		if createdAt := entity.GetCreatedAt(); createdAt != nil {
			creationBoundary = createdAt.AsTime()
		}
		if interval := entity.GetInterval(); interval != "" {
			width, parseErr := timestamp.ParseDuration(interval)
			if parseErr != nil {
				return false, status.Errorf(codes.FailedPrecondition, "invalid interval %q for measure %s/%s: %v", interval, group, name, parseErr)
			}
			if alignBegin {
				groupBegin = truncateMeasureQueryBegin(groupBegin, width)
			}
			if !creationBoundary.IsZero() {
				creationBoundary = truncateMeasureQueryBegin(creationBoundary, width)
			}
		}
		if creationBoundary.After(groupBegin) {
			groupBegin = creationBoundary
		}
		if effectiveBegin.IsZero() || groupBegin.After(effectiveBegin) {
			effectiveBegin = groupBegin
		}
	}
	if effectiveBegin.IsZero() {
		effectiveBegin = begin
	}
	if req.GetEnd() != nil && effectiveBegin.After(req.GetEnd().AsTime()) {
		return true, nil
	}
	if !effectiveBegin.Equal(begin) {
		req.Begin = timestamppb.New(effectiveBegin)
	}
	return false, nil
}

// truncateMeasureQueryBegin uses the Unix-epoch origin shared by measure buckets.
// An absent or nonpositive legacy interval retains exact timestamp boundaries.
func truncateMeasureQueryBegin(begin time.Time, interval time.Duration) time.Time {
	if interval <= 0 {
		return begin
	}
	epoch := time.Unix(0, 0).UTC()
	offset := epoch.Sub(epoch.Truncate(interval))
	aligned := begin.Truncate(interval).Add(offset)
	if aligned.After(begin) {
		aligned = aligned.Add(-interval)
	}
	return aligned
}
