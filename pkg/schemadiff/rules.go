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
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
)

func localChanges(kind string, before, after proto.Message) []Change {
	left, right := proto.Clone(before), proto.Clone(after)
	normalizeLocal(left)
	normalizeLocal(right)
	if kind == "indexRule" {
		oldRule := before.(*databasev1.IndexRule)
		newRule := after.(*databasev1.IndexRule)
		if newRule.GetMetadata().GetId() != 0 {
			left.(*databasev1.IndexRule).Metadata.Id = oldRule.GetMetadata().GetId()
			right.(*databasev1.IndexRule).Metadata.Id = newRule.GetMetadata().GetId()
		}
	}
	var out []Change
	compareMessage(kind, "", left.ProtoReflect(), right.ProtoReflect(), &out)
	if err := updateRejection(before, after); err != nil {
		out = append(out, Change{
			Path: "$", Op: "update", Result: ResultBreaking, Certainty: "known",
			Rule: "registry-rejected", Reason: err.Error(), Effects: []string{"rejected"}, Basis: []string{"V"},
		})
	}
	return out
}

func normalizeLocal(m proto.Message) {
	r := m.ProtoReflect()
	for _, name := range []protoreflect.Name{"updated_at", "created_at"} {
		if fd := r.Descriptor().Fields().ByName(name); fd != nil {
			r.Clear(fd)
		}
	}
	clearMetadata(r)
}

func clearMetadata(m protoreflect.Message) {
	if m.Descriptor().FullName() == (&commonv1.Metadata{}).ProtoReflect().Descriptor().FullName() {
		for _, name := range []protoreflect.Name{"id", "create_revision", "mod_revision"} {
			m.Clear(m.Descriptor().Fields().ByName(name))
		}
		return
	}
	m.Range(func(fd protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if fd.Kind() != protoreflect.MessageKind {
			return true
		}
		switch {
		case fd.IsList():
			for i := 0; i < value.List().Len(); i++ {
				clearMetadata(value.List().Get(i).Message())
			}
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind {
				value.Map().Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool { clearMetadata(v.Message()); return true })
			}
		default:
			clearMetadata(value.Message())
		}
		return true
	})
}

func compareMessage(kind, path string, left, right protoreflect.Message, out *[]Change) {
	fields := left.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		p := fd.JSONName()
		if path != "" {
			p = path + "." + p
		}
		a, b := left.Get(fd), right.Get(fd)
		switch {
		case fd.IsList():
			compareList(kind, p, fd, a.List(), b.List(), out)
		case fd.IsMap():
			if !mapEqual(a.Map(), b.Map()) {
				*out = append(*out, classifyLocal(kind, p, "replace", mapValues(fd, a.Map()), mapValues(fd, b.Map())))
			}
		case fd.Kind() == protoreflect.MessageKind:
			if left.Has(fd) && right.Has(fd) {
				compareMessage(kind, p, a.Message(), b.Message(), out)
			} else if left.Has(fd) != right.Has(fd) {
				op := "add"
				if left.Has(fd) {
					op = "remove"
				}
				*out = append(*out, classifyLocal(kind, p, op, fieldValue(fd, a), fieldValue(fd, b)))
			}
		default:
			if !a.Equal(b) {
				*out = append(*out, classifyLocal(kind, p, "replace", fieldValue(fd, a), fieldValue(fd, b)))
			}
		}
	}
}

func mapEqual(left, right protoreflect.Map) bool {
	if left.Len() != right.Len() {
		return false
	}
	equal := true
	left.Range(func(key protoreflect.MapKey, value protoreflect.Value) bool {
		equal = right.Has(key) && value.Equal(right.Get(key))
		return equal
	})
	return equal
}

func compareList(kind, path string, fd protoreflect.FieldDescriptor, left, right protoreflect.List, out *[]Change) {
	if fd.Kind() == protoreflect.MessageKind {
		nameField := fd.Message().Fields().ByName("name")
		if nameField != nil && nameField.Kind() == protoreflect.StringKind {
			compareNamedList(kind, path, nameField, left, right, out)
			return
		}
	}
	oldValues, newValues := listValues(fd, left), listValues(fd, right)
	if !listEqual(left, right) {
		*out = append(*out, classifyLocal(kind, path, "replace", oldValues, newValues))
	}
}

func listEqual(left, right protoreflect.List) bool {
	if left.Len() != right.Len() {
		return false
	}
	for i := 0; i < left.Len(); i++ {
		if !left.Get(i).Equal(right.Get(i)) {
			return false
		}
	}
	return true
}

func mapValues(fd protoreflect.FieldDescriptor, values protoreflect.Map) map[string]any {
	out := make(map[string]any, values.Len())
	values.Range(func(key protoreflect.MapKey, value protoreflect.Value) bool {
		out[fmt.Sprint(key.Interface())] = fieldValue(fd.MapValue(), value)
		return true
	})
	return out
}

func compareNamedList(kind, path string, nameField protoreflect.FieldDescriptor, left, right protoreflect.List, out *[]Change) {
	oldNames, oldItems := namedList(nameField, left)
	newNames, newItems := namedList(nameField, right)
	names := append(slices.Clone(oldNames), newNames...)
	slices.Sort(names)
	for _, name := range slices.Compact(names) {
		a, oldOK := oldItems[name]
		b, newOK := newItems[name]
		p := path + "[" + name + "]"
		switch {
		case !oldOK:
			change := classifyLocal(kind, p, "add", nil, messageValue(b))
			if kind == "stream" && strings.HasSuffix(path, "].tags") && len(newNames) >= len(oldNames) && slices.Equal(oldNames, newNames[:len(oldNames)]) {
				change.Result = ResultCompatible
				change.Certainty = "known"
				change.Rule = "stream-tag-appended"
				change.Reason = "Appending a tag preserves historical values and old positional writes; absent values read null."
				change.Basis = []string{"D", "T"}
			}
			*out = append(*out, change)
		case !newOK:
			*out = append(*out, classifyLocal(kind, p, "remove", messageValue(a), nil))
		default:
			compareMessage(kind, p, a, b, out)
		}
	}
	if kind == "property" && path == "tags" {
		return
	}
	oldCommon, newCommon := []string{}, []string{}
	for _, name := range oldNames {
		if _, ok := newItems[name]; ok {
			oldCommon = append(oldCommon, name)
		}
	}
	insertedBeforeOld := false
	seenNew := false
	for _, name := range newNames {
		if _, ok := oldItems[name]; ok {
			newCommon = append(newCommon, name)
			insertedBeforeOld = insertedBeforeOld || seenNew
		} else {
			seenNew = true
		}
	}
	if !slices.Equal(oldCommon, newCommon) || insertedBeforeOld {
		change := classifyLocal(kind, path, "reorder", oldNames, newNames)
		*out = append(*out, change)
	}
}

func namedList(fd protoreflect.FieldDescriptor, list protoreflect.List) ([]string, map[string]protoreflect.Message) {
	names := make([]string, 0, list.Len())
	items := map[string]protoreflect.Message{}
	for i := 0; i < list.Len(); i++ {
		m := list.Get(i).Message()
		name := m.Get(fd).String()
		names = append(names, name)
		items[name] = m
	}
	return names, items
}

func listValues(fd protoreflect.FieldDescriptor, list protoreflect.List) []any {
	out := make([]any, 0, list.Len())
	for i := 0; i < list.Len(); i++ {
		out = append(out, fieldValue(fd, list.Get(i)))
	}
	return out
}

func fieldValue(fd protoreflect.FieldDescriptor, value protoreflect.Value) any {
	switch fd.Kind() {
	case protoreflect.MessageKind:
		return messageValue(value.Message())
	case protoreflect.EnumKind:
		if enum := fd.Enum().Values().ByNumber(value.Enum()); enum != nil {
			return string(enum.Name())
		}
		return int32(value.Enum())
	default:
		return value.Interface()
	}
}

func messageValue(m protoreflect.Message) any {
	if !m.IsValid() {
		return nil
	}
	data, err := protojson.Marshal(m.Interface())
	if err != nil {
		return fmt.Sprint(m.Interface())
	}
	var value any
	if err := json.Unmarshal(data, &value); err != nil {
		return fmt.Sprint(m.Interface())
	}
	return value
}

func classifyLocal(kind, path, op string, old, newValue any) Change {
	c := Change{
		Path: path, Op: op, Old: old, New: newValue, Result: ResultBreaking, Certainty: "unknown", Rule: "unproven-compatibility",
		Reason: "Safety for this schema change has not been established for the supported target.", Effects: []string{}, Basis: []string{"C"},
	}
	if indexDefinitionPath(kind, path) {
		c.Result = ResultCompatible
		c.Certainty = "known"
		c.Rule = "index-definition-change"
		c.Reason = "Definition change; the complete dependency and transition analysis determines its effects."
		return c
	}
	column := strings.HasPrefix(path, "tagFamilies") || strings.HasPrefix(path, "tags") || strings.HasPrefix(path, "fields")
	if !column {
		return c
	}
	switch {
	case op == "reorder":
		c.Certainty = "known"
		c.Rule = "positional-layout-changed"
		c.Effects = []string{"old-writes"}
		c.Basis = []string{"D"}
		c.Reason = "Existing positional writes can bind values to different schema positions."
	case op == "remove":
		c.Certainty = "known"
		c.Rule = "column-removed"
		c.Effects = []string{"stored-data", "old-queries", "old-writes"}
		c.Basis = []string{"D"}
		c.Reason = "Removing a column breaks the documented append-only contract."
	case op == "replace" && (strings.HasSuffix(path, ".type") || strings.HasSuffix(path, ".fieldType")):
		c.Certainty = "known"
		c.Rule = "column-retyped"
		c.Effects = []string{"stored-data", "old-writes"}
		c.Basis = []string{"D"}
		c.Reason = "Changing a column type breaks the documented immutable-type contract."
	case op == "add":
		c.Rule = "column-addition-unproven"
		c.Reason = "An addition requires old-client and historical-data regression evidence before being classified compatible."
	}
	return c
}

// indexDefinitionPath lists the fields whose effects the dependency resolver understands.
// New index fields must not inherit a provisional compatible result automatically.
func indexDefinitionPath(kind, path string) bool {
	base, _, _ := strings.Cut(path, ".")
	base, _, _ = strings.Cut(base, "[")
	switch kind {
	case "indexRule":
		return slices.Contains([]string{"metadata", "tags", "type", "analyzer", "noSort"}, base)
	case "indexRuleBinding":
		return slices.Contains([]string{"metadata", "rules", "subject", "beginAt", "expireAt"}, base)
	default:
		return false
	}
}
