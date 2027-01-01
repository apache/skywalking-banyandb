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
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"slices"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

// String returns a stable human-readable resource identity.
func (id ResourceID) String() string { return id.Kind + "/" + id.Group + "/" + id.Name }

func scopedResources(from, to *Schemas, mode string) (map[ResourceID]proto.Message, map[ResourceID]proto.Message) {
	scope := map[string]bool{}
	for id := range to.All() {
		scope[id.Group] = true
	}
	if mode == ModeSnapshot {
		for id := range from.All() {
			scope[id.Group] = true
		}
	}
	filter := func(in *Schemas) map[ResourceID]proto.Message {
		out := map[ResourceID]proto.Message{}
		for id, msg := range in.All() {
			if !scope[id.Group] || common.IsInternalGroup(id.Group) || (id.Kind == "measure" && id.Name == "_top_n_result") {
				continue
			}
			out[id] = proto.Clone(msg)
		}
		return out
	}
	return filter(from), filter(to)
}

func sortedIDs(resources map[ResourceID]proto.Message) []ResourceID {
	ids := make([]ResourceID, 0, len(resources))
	for id := range resources {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b ResourceID) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Group, b.Group), cmp.Compare(a.Name, b.Name))
	})
	return ids
}

func unionResources(before, after map[ResourceID]proto.Message) map[ResourceID]proto.Message {
	out := make(map[ResourceID]proto.Message, len(before)+len(after))
	for id, m := range before {
		out[id] = m
	}
	for id, m := range after {
		out[id] = m
	}
	return out
}

func fillRuleIDs(resources, baseline map[ResourceID]proto.Message) {
	for id, msg := range resources {
		rule, ok := msg.(*databasev1.IndexRule)
		if !ok || rule.GetMetadata() == nil || rule.GetMetadata().GetId() != 0 {
			continue
		}
		if old, exists := baseline[id].(*databasev1.IndexRule); exists {
			rule.Metadata.Id = old.GetMetadata().GetId()
		}
		if rule.Metadata.Id == 0 {
			rule.Metadata.Id = crc32.ChecksumIEEE([]byte(id.Group + id.Name))
		}
	}
}

func isIndexKind(kind string) bool { return kind == "indexRule" || kind == "indexRuleBinding" }

func sortChanges(changes []Change) {
	slices.SortFunc(changes, func(a, b Change) int {
		return cmp.Or(cmp.Compare(a.Path, b.Path), cmp.Compare(a.EffectiveAt, b.EffectiveAt),
			cmp.Compare(a.Phase, b.Phase), cmp.Compare(a.Rule, b.Rule), cmp.Compare(causeKey(a.CausedBy), causeKey(b.CausedBy)))
	})
}

func causeKey(cause *Cause) string {
	if cause == nil {
		return ""
	}
	return cause.ResourceID.String() + "/" + cause.Path
}

// Fingerprint identifies a schema snapshot using a versioned canonical representation.
// Collection comparisons should retain revisions; desired inputs should not.
func Fingerprint(schemas *Schemas, opts Options, includeRevisions bool) (string, error) {
	if schemas == nil {
		return "", fmt.Errorf("schema snapshot is required")
	}
	return fingerprintResources(schemas.All(), opts, includeRevisions)
}

func fingerprintResources(resources map[ResourceID]proto.Message, opts Options, includeRevisions bool) (string, error) {
	type record struct {
		ID   ResourceID      `json:"id"`
		Spec json.RawMessage `json:"spec"`
	}
	records := []record{}
	for _, id := range sortedIDs(resources) {
		m := normalize(resources[id], includeRevisions)
		data, err := protojson.Marshal(m)
		if err != nil {
			return "", err
		}
		var value any
		if err = json.Unmarshal(data, &value); err != nil {
			return "", err
		}
		canonical, err := json.Marshal(value)
		if err != nil {
			return "", err
		}
		records = append(records, record{ID: id, Spec: canonical})
	}
	data, err := json.Marshal(struct {
		Version string
		Mode    string
		Target  string
		Records []record
	}{"1", opts.Mode, opts.TargetVersion, records})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return "v1:" + hex.EncodeToString(sum[:]), nil
}

func normalize(message proto.Message, retainRevisions bool) proto.Message {
	result := proto.Clone(message)
	reflected := result.ProtoReflect()
	for _, name := range []protoreflect.Name{"created_at", "updated_at"} {
		if field := reflected.Descriptor().Fields().ByName(name); field != nil {
			reflected.Clear(field)
		}
	}
	field := reflected.Descriptor().Fields().ByName("metadata")
	if field != nil && reflected.Has(field) {
		metadata := reflected.Mutable(field).Message()
		names := []protoreflect.Name{"id"}
		if _, isRule := message.(*databasev1.IndexRule); isRule {
			names = nil
		}
		if !retainRevisions {
			names = append(names, "create_revision", "mod_revision")
		}
		for _, name := range names {
			if f := metadata.Descriptor().Fields().ByName(name); f != nil {
				metadata.Clear(f)
			}
		}
	}
	return result
}

func identityMatches(id ResourceID, message proto.Message) bool {
	typed, ok := message.(interface{ GetMetadata() *commonv1.Metadata })
	if !ok || typed.GetMetadata() == nil {
		return false
	}
	md := typed.GetMetadata()
	if id.Name != md.GetName() {
		return false
	}
	if id.Kind == "group" {
		return id.Group == md.GetName()
	}
	return id.Group == md.GetGroup()
}
