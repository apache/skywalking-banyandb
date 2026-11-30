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

package tracepipeline_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
)

func TestPreloadSchemaIncludesHistoricalSeedData(t *testing.T) {
	registry := &pipelineFixtureRegistry{}
	seedTime := time.Now().Add(seedOffset)
	if err := PreloadSchema(context.Background(), registry); err != nil {
		t.Fatal(err)
	}
	if registry.trace == nil || registry.trace.GetCreatedAt() == nil {
		t.Fatal("trace fixture must set its historical creation time before registry creation")
	}
	if registry.trace.GetCreatedAt().AsTime().After(seedTime) {
		t.Fatalf("fixture creation time %v would exclude historical seed data at %v", registry.trace.GetCreatedAt().AsTime(), seedTime)
	}
}

type pipelineFixtureRegistry struct {
	schema.Registry
	trace *databasev1.Trace
}

func (*pipelineFixtureRegistry) CreateGroup(context.Context, *commonv1.Group) (int64, error) {
	return 1, nil
}

func (r *pipelineFixtureRegistry) CreateTrace(_ context.Context, trace *databasev1.Trace) (int64, error) {
	r.trace = proto.Clone(trace).(*databasev1.Trace)
	return 1, nil
}

func (*pipelineFixtureRegistry) CreateIndexRule(context.Context, *databasev1.IndexRule) (int64, error) {
	return 1, nil
}

func (*pipelineFixtureRegistry) CreateIndexRuleBinding(context.Context, *databasev1.IndexRuleBinding) (int64, error) {
	return 1, nil
}
