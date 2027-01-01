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

package schemadiff

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

// ResourceKey identifies a group-scoped schema resource.
type ResourceKey struct {
	Group string
	Name  string
}

// Schemas holds schema resources: groups by name, every other kind by group and name.
type Schemas struct {
	Groups            map[string]*commonv1.Group
	Streams           map[ResourceKey]*databasev1.Stream
	Measures          map[ResourceKey]*databasev1.Measure
	Traces            map[ResourceKey]*databasev1.Trace
	Properties        map[ResourceKey]*databasev1.Property
	IndexRules        map[ResourceKey]*databasev1.IndexRule
	IndexRuleBindings map[ResourceKey]*databasev1.IndexRuleBinding
	TopNs             map[ResourceKey]*databasev1.TopNAggregation
}

// NewSchemas returns empty, non-nil schema maps.
func NewSchemas() Schemas {
	return Schemas{
		Groups:            map[string]*commonv1.Group{},
		Streams:           map[ResourceKey]*databasev1.Stream{},
		Measures:          map[ResourceKey]*databasev1.Measure{},
		Traces:            map[ResourceKey]*databasev1.Trace{},
		Properties:        map[ResourceKey]*databasev1.Property{},
		IndexRules:        map[ResourceKey]*databasev1.IndexRule{},
		IndexRuleBindings: map[ResourceKey]*databasev1.IndexRuleBinding{},
		TopNs:             map[ResourceKey]*databasev1.TopNAggregation{},
	}
}

// Add stores a schema resource of kind (a schemasync kind name) under its metadata.
func (s *Schemas) Add(kind string, m proto.Message) error {
	switch v := m.(type) {
	case *commonv1.Group:
		s.Groups[v.GetMetadata().GetName()] = v
	case *databasev1.Stream:
		s.Streams[keyOf(v.GetMetadata())] = v
	case *databasev1.Measure:
		s.Measures[keyOf(v.GetMetadata())] = v
	case *databasev1.Trace:
		s.Traces[keyOf(v.GetMetadata())] = v
	case *databasev1.Property:
		s.Properties[keyOf(v.GetMetadata())] = v
	case *databasev1.IndexRule:
		s.IndexRules[keyOf(v.GetMetadata())] = v
	case *databasev1.IndexRuleBinding:
		s.IndexRuleBindings[keyOf(v.GetMetadata())] = v
	case *databasev1.TopNAggregation:
		s.TopNs[keyOf(v.GetMetadata())] = v
	default:
		return fmt.Errorf("unsupported %s resource %T", kind, m)
	}
	return nil
}

func keyOf(md *commonv1.Metadata) ResourceKey {
	return ResourceKey{Group: md.GetGroup(), Name: md.GetName()}
}

// NewResource returns an empty resource for a supported schema kind.
func NewResource(kind string) (proto.Message, error) {
	switch kind {
	case "group":
		return &commonv1.Group{}, nil
	case "stream":
		return &databasev1.Stream{}, nil
	case "measure":
		return &databasev1.Measure{}, nil
	case "trace":
		return &databasev1.Trace{}, nil
	case "property":
		return &databasev1.Property{}, nil
	case "indexRule":
		return &databasev1.IndexRule{}, nil
	case "indexRuleBinding":
		return &databasev1.IndexRuleBinding{}, nil
	case "topn", "topNAggregation":
		return &databasev1.TopNAggregation{}, nil
	default:
		return nil, fmt.Errorf("unknown schema kind %q", kind)
	}
}

// All returns an identity-indexed view of the schema resources.
func (s *Schemas) All() map[ResourceID]proto.Message {
	out := make(map[ResourceID]proto.Message)
	if s == nil {
		return out
	}
	for name, group := range s.Groups {
		out[ResourceID{Kind: "group", Group: name, Name: name}] = group
	}
	addResources(out, "stream", s.Streams)
	addResources(out, "measure", s.Measures)
	addResources(out, "trace", s.Traces)
	addResources(out, "property", s.Properties)
	addResources(out, "indexRule", s.IndexRules)
	addResources(out, "indexRuleBinding", s.IndexRuleBindings)
	addResources(out, "topn", s.TopNs)
	return out
}

func addResources[T proto.Message](out map[ResourceID]proto.Message, kind string, resources map[ResourceKey]T) {
	for key, value := range resources {
		out[ResourceID{Kind: kind, Group: key.Group, Name: key.Name}] = value
	}
}
