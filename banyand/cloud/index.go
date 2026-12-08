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

// Package cloud manages node-local cloud storage metadata indexes and helpers.
package cloud

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
)

// DefaultCloudGroupsIndexFile is the default filename for the local fast-lookup index.
const DefaultCloudGroupsIndexFile = "cloud_groups_index.json"

// CloudGroupEntry identifies one cloud-backed lifecycle stage of a group.
type CloudGroupEntry struct {
	Name       string `json:"name"`
	Catalog    string `json:"catalog"`
	CloudStage string `json:"cloud_stage"`
	Provider   string `json:"provider"`
	Target     string `json:"target"`
	Prefix     string `json:"prefix,omitempty"`
}

// CloudGroupsIndex is the on-disk fast-lookup registry consumed by the cloud offload agent.
type CloudGroupsIndex struct {
	Groups         []CloudGroupEntry `json:"groups"`
	UpdatedAtNanos int64             `json:"updated_at_nanos"`
}

// GroupLister lists groups from BanyanDB's metadata registry for fallback index rebuilds.
type GroupLister interface {
	ListGroup(ctx context.Context) ([]*commonv1.Group, error)
}

// ExtractCloudEntries returns sorted CloudGroupEntry items for all cloud-backed stages of group.
func ExtractCloudEntries(group *commonv1.Group) []CloudGroupEntry {
	if group == nil || group.GetMetadata().GetName() == "" {
		return nil
	}
	var entries []CloudGroupEntry
	for _, stage := range group.GetResourceOpts().GetStages() {
		cs := stage.GetCloudStorage()
		if cs == nil {
			continue
		}
		entries = append(entries, CloudGroupEntry{
			Name:       group.GetMetadata().GetName(),
			Catalog:    group.GetCatalog().String(),
			CloudStage: stage.GetName(),
			Provider:   cs.GetProvider(),
			Target:     cs.GetTarget(),
			Prefix:     cs.GetPrefix(),
		})
	}
	sortEntries(entries)
	return entries
}

// BuildIndex constructs a deterministically sorted CloudGroupsIndex from a full group list.
func BuildIndex(groups []*commonv1.Group, now time.Time) *CloudGroupsIndex {
	entries := make([]CloudGroupEntry, 0)
	for _, g := range groups {
		entries = append(entries, ExtractCloudEntries(g)...)
	}
	sortEntries(entries)
	return &CloudGroupsIndex{
		UpdatedAtNanos: now.UnixNano(),
		Groups:         entries,
	}
}

// WriteIndex atomically writes idx to path using a same-directory temp file and rename.
func WriteIndex(path string, idx *CloudGroupsIndex) error {
	if path == "" {
		return fmt.Errorf("cloud groups index path is empty")
	}
	if idx == nil {
		return fmt.Errorf("cloud groups index is nil")
	}
	if idx.Groups == nil {
		idx.Groups = []CloudGroupEntry{}
	}
	data, err := json.MarshalIndent(idx, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal cloud groups index: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(path)
	if mkdirErr := os.MkdirAll(dir, 0o755); mkdirErr != nil {
		return fmt.Errorf("create cloud groups index dir %q: %w", dir, mkdirErr)
	}
	tmp, err := os.CreateTemp(dir, ".cloud_groups_index.*.tmp")
	if err != nil {
		return fmt.Errorf("create temp cloud groups index: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, writeErr := tmp.Write(data); writeErr != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp cloud groups index: %w", writeErr)
	}
	if syncErr := tmp.Sync(); syncErr != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp cloud groups index: %w", syncErr)
	}
	if closeErr := tmp.Close(); closeErr != nil {
		return fmt.Errorf("close temp cloud groups index: %w", closeErr)
	}
	if renameErr := os.Rename(tmpName, path); renameErr != nil {
		return fmt.Errorf("rename temp cloud groups index to %q: %w", path, renameErr)
	}
	cleanup = false
	return nil
}

// ReadIndex reads and validates a CloudGroupsIndex JSON file from path.
func ReadIndex(path string) (*CloudGroupsIndex, error) {
	if path == "" {
		return nil, fmt.Errorf("cloud groups index path is empty")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var idx CloudGroupsIndex
	if unmarshalErr := json.Unmarshal(raw, &idx); unmarshalErr != nil {
		return nil, fmt.Errorf("parse cloud groups index %q: %w", path, unmarshalErr)
	}
	if idx.Groups == nil {
		return nil, fmt.Errorf("invalid cloud groups index %q: missing groups field", path)
	}
	return &idx, nil
}

// RebuildIndex lists groups from lister, builds a fresh CloudGroupsIndex, and writes it atomically to path.
func RebuildIndex(ctx context.Context, path string, lister GroupLister) (*CloudGroupsIndex, error) {
	if lister == nil {
		return nil, fmt.Errorf("rebuild cloud groups index %q: group lister is nil", path)
	}
	groups, err := lister.ListGroup(ctx)
	if err != nil {
		return nil, fmt.Errorf("rebuild cloud groups index: list groups: %w", err)
	}
	idx := BuildIndex(groups, time.Now())
	if writeErr := WriteIndex(path, idx); writeErr != nil {
		return nil, writeErr
	}
	return idx, nil
}

// LoadOrRebuildIndex reads path, falling back to rebuilding from lister if the file is missing or corrupt.
func LoadOrRebuildIndex(ctx context.Context, path string, lister GroupLister) (*CloudGroupsIndex, error) {
	idx, err := ReadIndex(path)
	if err == nil {
		return idx, nil
	}
	if lister == nil {
		return nil, fmt.Errorf("load cloud groups index %q failed (%w) and no group lister configured for rebuild", path, err)
	}
	return RebuildIndex(ctx, path, lister)
}

func sortEntries(entries []CloudGroupEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Name != entries[j].Name {
			return entries[i].Name < entries[j].Name
		}
		return entries[i].CloudStage < entries[j].CloudStage
	})
}
