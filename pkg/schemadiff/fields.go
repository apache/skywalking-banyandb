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
	"reflect"
	"sort"
	"strconv"
	"strings"

	gocmp "github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
)

// FieldDiff describes a structural difference independently of import policy.
type FieldDiff struct {
	Path     string
	Artifact string
	Target   string
}

// DiffFields lists the differing fields of two resources of a kind, ignoring updated_at,
// created_at, Metadata.{id, create_revision, mod_revision} and unknown fields.
// The arguments must have the same message type. Strict callers must reject unknown fields first.
func DiffFields(artifact, target proto.Message) []FieldDiff {
	rep := &pathReporter{}
	gocmp.Equal(artifact, target,
		protocmp.Transform(),
		protocmp.IgnoreUnknown(),
		protocmp.IgnoreFields(artifact, "updated_at", "created_at"),
		protocmp.IgnoreFields(&commonv1.Metadata{}, "id", "create_revision", "mod_revision"),
		gocmp.Reporter(rep),
	)
	return rep.diffs
}

const noneValue = "<none>"

// pathReporter collects the path and both values of every unequal leaf cmp reports.
type pathReporter struct {
	path  gocmp.Path
	diffs []FieldDiff
}

func (r *pathReporter) PushStep(ps gocmp.PathStep) { r.path = append(r.path, ps) }

func (r *pathReporter) PopStep() { r.path = r.path[:len(r.path)-1] }

func (r *pathReporter) Report(rs gocmp.Result) {
	if rs.Equal() {
		return
	}
	vx, vy := r.path.Last().Values()
	r.diffs = append(r.diffs, FieldDiff{Path: renderPath(r.path), Artifact: formatValue(vx), Target: formatValue(vy)})
}

// renderPath renders a cmp path over protocmp messages as "resourceOpts.stages[warm].ttl":
// field names in lower camel case, list elements by their name field when they have one.
func renderPath(p gocmp.Path) string {
	var b strings.Builder
	for i, step := range p {
		switch s := step.(type) {
		case gocmp.MapIndex:
			key := fmt.Sprint(s.Key().Interface())
			if i > 0 && p[i-1].Type() == messageType {
				if b.Len() > 0 {
					b.WriteByte('.')
				}
				b.WriteString(lowerCamel(key))
				continue
			}
			b.WriteString("[" + key + "]")
		case gocmp.SliceIndex:
			b.WriteString("[" + elementLabel(s) + "]")
		}
	}
	return b.String()
}

var messageType = reflect.TypeOf(protocmp.Message{})

// elementLabel names a list element by its name field, else by its index.
func elementLabel(s gocmp.SliceIndex) string {
	vx, vy := s.Values()
	for _, v := range []reflect.Value{vx, vy} {
		if !v.IsValid() {
			continue
		}
		if m, ok := v.Interface().(protocmp.Message); ok {
			if name, ok := m["name"].(string); ok && name != "" {
				return name
			}
		}
	}
	ix, iy := s.SplitKeys()
	if ix < 0 {
		return strconv.Itoa(iy)
	}
	return strconv.Itoa(ix)
}

func lowerCamel(snake string) string {
	parts := strings.Split(snake, "_")
	for i := 1; i < len(parts); i++ {
		if parts[i] != "" {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}

// formatValue renders a compared value deterministically.
func formatValue(v reflect.Value) string {
	if !v.IsValid() {
		return noneValue
	}
	return formatAny(v.Interface())
}

func formatAny(x any) string {
	switch val := x.(type) {
	case protocmp.Message:
		keys := make([]string, 0, len(val))
		for k := range val {
			if !strings.HasPrefix(k, "@") {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, lowerCamel(k)+":"+formatAny(val[k]))
		}
		return "{" + strings.Join(parts, " ") + "}"
	case protocmp.Enum:
		return val.String()
	case string:
		return strconv.Quote(val)
	case []byte:
		return fmt.Sprintf("%x", val)
	default:
		rv := reflect.ValueOf(x)
		if rv.Kind() == reflect.Slice {
			parts := make([]string, 0, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				parts = append(parts, formatAny(rv.Index(i).Interface()))
			}
			return "[" + strings.Join(parts, " ") + "]"
		}
		if rv.Kind() == reflect.Map {
			keys := rv.MapKeys()
			sort.Slice(keys, func(i, j int) bool { return fmt.Sprint(keys[i].Interface()) < fmt.Sprint(keys[j].Interface()) })
			parts := make([]string, 0, len(keys))
			for _, k := range keys {
				parts = append(parts, fmt.Sprint(k.Interface())+":"+formatAny(rv.MapIndex(k).Interface()))
			}
			return "{" + strings.Join(parts, " ") + "}"
		}
		return fmt.Sprint(x)
	}
}
