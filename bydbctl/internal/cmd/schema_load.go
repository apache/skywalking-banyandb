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

package cmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	yamlv3 "gopkg.in/yaml.v3"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/pkg/schemadiff"
)

const (
	schemaMaxFileBytes  = 4 << 20
	schemaMaxTotalBytes = 64 << 20
	schemaMaxResources  = 10000
)

var schemaDirectoryKinds = map[string]bool{
	"group": true, "stream": true, "measure": true, "trace": true, "property": true,
	"indexRule": true, "indexRuleBinding": true, "topn": true,
}

type schemaLoader struct {
	schemas    schemadiff.Schemas
	seen       map[schemadiff.ResourceID]bool
	totalBytes int
}

func newSchemaLoader() *schemaLoader {
	return &schemaLoader{schemas: schemadiff.NewSchemas(), seen: map[schemadiff.ResourceID]bool{}}
}

func loadSchemaDirectory(root string) (*schemadiff.Schemas, error) {
	info, err := os.Lstat(root)
	if err != nil {
		return nil, fmt.Errorf("schema directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("schema root must be a directory, not a symlink: %s", root)
	}
	loader := newSchemaLoader()
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == root {
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("schema symlinks are not supported: %s", path)
		}
		relative, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}
		parts := strings.Split(relative, string(filepath.Separator))
		if !schemaDirectoryKinds[parts[0]] {
			return fmt.Errorf("unknown schema kind directory: %s", relative)
		}
		if entry.IsDir() {
			return nil
		}
		if len(parts) < 2 {
			return fmt.Errorf("schema file is not inside a kind directory: %s", relative)
		}
		extension := strings.ToLower(filepath.Ext(path))
		if extension != ".yaml" && extension != ".yml" && extension != ".json" {
			return fmt.Errorf("unsupported schema file: %s", relative)
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("schema file must be regular: %s", relative)
		}
		body, readErr := readSchemaFile(path)
		if readErr != nil {
			return readErr
		}
		loader.totalBytes += len(body)
		if loader.totalBytes > schemaMaxTotalBytes {
			return fmt.Errorf("schema input exceeds %d bytes", schemaMaxTotalBytes)
		}
		data, decodeErr := schemaYAMLToJSON(body)
		if decodeErr != nil {
			return fmt.Errorf("schema file %s: %w", relative, decodeErr)
		}
		message, newErr := schemadiff.NewResource(parts[0])
		if newErr != nil {
			return newErr
		}
		if decodeErr = protojson.Unmarshal(data, message); decodeErr != nil {
			return fmt.Errorf("schema file %s: %w", relative, decodeErr)
		}
		if addErr := loader.add(parts[0], message, ""); addErr != nil {
			return fmt.Errorf("schema file %s: %w", relative, addErr)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &loader.schemas, nil
}

func readSchemaFile(path string) ([]byte, error) {
	input, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer input.Close()
	body, err := io.ReadAll(io.LimitReader(input, schemaMaxFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > schemaMaxFileBytes {
		return nil, fmt.Errorf("schema file %s exceeds %d bytes", path, schemaMaxFileBytes)
	}
	return body, nil
}

func schemaYAMLToJSON(data []byte) ([]byte, error) {
	decoder := yamlv3.NewDecoder(bytes.NewReader(data))
	var document map[string]any
	if err := decoder.Decode(&document); err != nil {
		return nil, err
	}
	if document == nil {
		return nil, fmt.Errorf("empty schema document")
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("exactly one schema document is required per file")
	}
	return json.Marshal(document)
}

func (loader *schemaLoader) add(kind string, message proto.Message, expectedGroup string) error {
	if err := schemadiff.ValidateKnown(message); err != nil {
		return err
	}
	metadata := message.(interface{ GetMetadata() *commonv1.Metadata }).GetMetadata()
	if metadata == nil || metadata.Name == "" {
		return fmt.Errorf("resource metadata.name is required")
	}
	group := metadata.Group
	if kind == "group" {
		group = metadata.Name
	}
	if group == "" {
		return fmt.Errorf("resource metadata.group is required")
	}
	if expectedGroup != "" && group != expectedGroup {
		return fmt.Errorf("response resource belongs to group %q, expected %q", group, expectedGroup)
	}
	id := schemadiff.ResourceID{Kind: kind, Group: group, Name: metadata.Name}
	if loader.seen[id] {
		return fmt.Errorf("duplicate resource %s/%s/%s", kind, group, metadata.Name)
	}
	if len(loader.seen) >= schemaMaxResources {
		return fmt.Errorf("schema input exceeds %d resources", schemaMaxResources)
	}
	loader.seen[id] = true
	if common.IsInternalGroup(group) || (kind == "measure" && metadata.Name == "_top_n_result") {
		return nil
	}
	return loader.schemas.Add(kind, message)
}
