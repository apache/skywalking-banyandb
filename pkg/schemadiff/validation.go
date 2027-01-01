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
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/api/validate"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// ValidateKnown rejects unknown wire fields, enum values and ambiguous named lists.
func ValidateKnown(m proto.Message) error {
	if m == nil || !m.ProtoReflect().IsValid() {
		return fmt.Errorf("nil schema resource")
	}
	return validateMessage(m.ProtoReflect(), string(m.ProtoReflect().Descriptor().Name()))
}

func validateMessage(m protoreflect.Message, path string) error {
	if !m.IsValid() {
		return fmt.Errorf("%s is nil", path)
	}
	if len(m.GetUnknown()) != 0 {
		return fmt.Errorf("%s contains unknown fields", path)
	}
	var result error
	m.Range(func(fd protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		fieldPath := path + "." + string(fd.Name())
		switch {
		case fd.IsList():
			result = validateList(fd, value.List(), fieldPath)
		case fd.IsMap():
			value.Map().Range(func(key protoreflect.MapKey, entry protoreflect.Value) bool {
				result = validateValue(fd.MapValue(), entry, fmt.Sprintf("%s[%v]", fieldPath, key.Interface()))
				return result == nil
			})
		default:
			result = validateValue(fd, value, fieldPath)
		}
		return result == nil
	})
	return result
}

func validateList(fd protoreflect.FieldDescriptor, list protoreflect.List, path string) error {
	names := map[string]bool{}
	for i := 0; i < list.Len(); i++ {
		value := list.Get(i)
		if err := validateValue(fd, value, fmt.Sprintf("%s[%d]", path, i)); err != nil {
			return err
		}
		if fd.Kind() != protoreflect.MessageKind {
			continue
		}
		m := value.Message()
		nameField := m.Descriptor().Fields().ByName("name")
		if nameField == nil || nameField.Kind() != protoreflect.StringKind {
			continue
		}
		name := m.Get(nameField).String()
		if names[name] {
			return fmt.Errorf("%s has duplicate name %q", path, name)
		}
		names[name] = true
	}
	return nil
}

func validateValue(fd protoreflect.FieldDescriptor, value protoreflect.Value, path string) error {
	switch fd.Kind() {
	case protoreflect.EnumKind:
		if fd.Enum().Values().ByNumber(value.Enum()) == nil {
			return fmt.Errorf("%s has unknown enum value %d", path, value.Enum())
		}
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return validateMessage(value.Message(), path)
	default:
	}
	return nil
}

// ValidateSpec applies the registry's create validation without mutating the resource.
func ValidateSpec(m proto.Message) error {
	if err := ValidateKnown(m); err != nil {
		return err
	}
	switch v := m.(type) {
	case *commonv1.Group:
		return validate.Group(v)
	case *databasev1.Stream:
		if err := validate.Stream(v); err != nil {
			return err
		}
		return validate.UniqueTagNames(v.GetTagFamilies())
	case *databasev1.Measure:
		if v.GetInterval() != "" {
			if _, err := timestamp.ParseDuration(v.GetInterval()); err != nil {
				return fmt.Errorf("interval is malformed: %w", err)
			}
		}
		if err := validate.Measure(v); err != nil {
			return err
		}
		return validate.UniqueTagNames(v.GetTagFamilies())
	case *databasev1.Trace:
		return validate.Trace(v)
	case *databasev1.Property:
		return validate.Property(v)
	case *databasev1.IndexRule:
		if v.GetMetadata() != nil && v.GetMetadata().GetId() == 0 {
			v = proto.Clone(v).(*databasev1.IndexRule)
			v.Metadata.Id = 1
		}
		return validate.IndexRule(v)
	case *databasev1.IndexRuleBinding:
		if err := validate.IndexRuleBinding(v); err != nil {
			return err
		}
		if err := v.GetBeginAt().CheckValid(); err != nil {
			return fmt.Errorf("begin_at: %w", err)
		}
		if err := v.GetExpireAt().CheckValid(); err != nil {
			return fmt.Errorf("expire_at: %w", err)
		}
		if !v.GetExpireAt().AsTime().After(v.GetBeginAt().AsTime()) {
			return fmt.Errorf("expire_at must be after begin_at")
		}
		return nil
	case *databasev1.TopNAggregation:
		return validate.TopNAggregation(v)
	default:
		return fmt.Errorf("unsupported schema resource %T", m)
	}
}

func updateRejection(before, after proto.Message) error {
	switch desired := after.(type) {
	case *commonv1.Group:
		return validate.GroupUpdate(before.(*commonv1.Group), desired)
	case *databasev1.Stream:
		return validate.StreamUpdate(before.(*databasev1.Stream), desired)
	case *databasev1.Measure:
		return validate.MeasureUpdate(before.(*databasev1.Measure), desired)
	case *databasev1.Trace:
		return validate.TraceUpdate(before.(*databasev1.Trace), desired)
	default:
		return nil
	}
}
