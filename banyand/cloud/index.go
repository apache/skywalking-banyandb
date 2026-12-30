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
	"github.com/apache/skywalking-banyandb/pkg/fs"
)

// DefaultCloudGroupsIndexFile is the default filename for the local fast-lookup index.
const DefaultCloudGroupsIndexFile = "cloud_groups_index.json"

// GroupEntry identifies one cloud-backed lifecycle stage of a group.
type GroupEntry struct {
	Name       string `json:"name"`
	Catalog    string `json:"catalog"`
	CloudStage string `json:"cloud_stage"`
	Provider   string `json:"provider"`
	Target     string `json:"target"`
	Prefix     string `json:"prefix,omitempty"`
}

// GroupsIndex is the on-disk fast-lookup registry consumed by the cloud offload agent.
type GroupsIndex struct {
	Groups         []GroupEntry `json:"groups"`
	UpdatedAtNanos int64        `json:"updated_at_nanos"`
}

// LookupStage searches the sorted index for the GroupEntry matching (groupName, stageName), if present.
func (idx *GroupsIndex) LookupStage(groupName, stageName string) (GroupEntry, bool) {
	if idx == nil || groupName == "" || stageName == "" {
		return GroupEntry{}, false
	}
	i := sort.Search(len(idx.Groups), func(i int) bool {
		entry := idx.Groups[i]
		return entry.Name > groupName || (entry.Name == groupName && entry.CloudStage >= stageName)
	})
	if i < len(idx.Groups) && idx.Groups[i].Name == groupName && idx.Groups[i].CloudStage == stageName {
		return idx.Groups[i], true
	}
	return GroupEntry{}, false
}

// MatchesGroups reports whether idx contains the exact cloud-stage entries present in groups.
func (idx *GroupsIndex) MatchesGroups(groups []*commonv1.Group) bool {
	if idx == nil {
		return false
	}
	want := BuildIndex(groups, time.Time{})
	if len(idx.Groups) != len(want.Groups) {
		return false
	}
	got := append([]GroupEntry(nil), idx.Groups...)
	sortEntries(got)
	for i := range want.Groups {
		if got[i] != want.Groups[i] {
			return false
		}
	}
	return true
}

// GroupLister lists groups from BanyanDB's metadata registry for fallback index rebuilds.
type GroupLister interface {
	ListGroup(ctx context.Context) ([]*commonv1.Group, error)
}

// ExtractCloudEntries returns sorted GroupEntry items for all cloud-backed stages of group.
func ExtractCloudEntries(group *commonv1.Group) []GroupEntry {
	if group == nil || group.GetMetadata().GetName() == "" {
		return nil
	}
	var entries []GroupEntry
	for _, stage := range group.GetResourceOpts().GetStages() {
		cs := stage.GetCloudStorage()
		if cs == nil {
			continue
		}
		entries = append(entries, GroupEntry{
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

// BuildIndex constructs a deterministically sorted GroupsIndex from a full group list.
func BuildIndex(groups []*commonv1.Group, now time.Time) *GroupsIndex {
	entries := make([]GroupEntry, 0)
	for _, g := range groups {
		entries = append(entries, ExtractCloudEntries(g)...)
	}
	return newIndex(entries, now)
}

func newIndex(entries []GroupEntry, now time.Time) *GroupsIndex {
	sortEntries(entries)
	return &GroupsIndex{
		UpdatedAtNanos: now.UnixNano(),
		Groups:         entries,
	}
}

// WriteIndex atomically writes idx to path using a same-directory temp file and rename.
func WriteIndex(path string, idx *GroupsIndex) error {
	if path == "" {
		return fmt.Errorf("cloud groups index path is empty")
	}
	if idx == nil {
		return fmt.Errorf("cloud groups index is nil")
	}
	value := *idx
	if value.Groups == nil {
		value.Groups = []GroupEntry{}
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal cloud groups index: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(path)
	if mkdirErr := os.MkdirAll(dir, 0o700); mkdirErr != nil {
		return fmt.Errorf("create cloud groups index dir %q: %w", dir, mkdirErr)
	}
	if _, writeErr := fs.NewLocalFileSystem().WriteAtomic(data, path, 0o600); writeErr != nil {
		return fmt.Errorf("write cloud groups index %q: %w", path, writeErr)
	}
	return nil
}

// ReadIndex reads and validates a GroupsIndex JSON file from path.
func ReadIndex(path string) (*GroupsIndex, error) {
	if path == "" {
		return nil, fmt.Errorf("cloud groups index path is empty")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var idx GroupsIndex
	if unmarshalErr := json.Unmarshal(raw, &idx); unmarshalErr != nil {
		return nil, fmt.Errorf("parse cloud groups index %q: %w", path, unmarshalErr)
	}
	if idx.Groups == nil {
		return nil, fmt.Errorf("invalid cloud groups index %q: missing groups field", path)
	}
	sortEntries(idx.Groups)
	return &idx, nil
}

// RebuildIndex lists groups from lister, builds a fresh GroupsIndex, and writes it atomically to path.
func RebuildIndex(ctx context.Context, path string, lister GroupLister) (*GroupsIndex, error) {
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

// LoadOrRebuildIndex loads cloud_groups_index.json or builds an in-memory fallback
// from lister without writing to disk. Writing remains exclusively owned by IndexService.
func LoadOrRebuildIndex(ctx context.Context, path string, lister GroupLister) (*GroupsIndex, bool, error) {
	if path == "" {
		return nil, false, fmt.Errorf("cloud groups index path is empty")
	}
	idx, err := ReadIndex(path)
	if err == nil {
		return idx, false, nil
	}
	if lister == nil {
		return nil, false, fmt.Errorf("load cloud groups index (%w); fallback failed: group lister is nil", err)
	}
	groups, listErr := lister.ListGroup(ctx)
	if listErr != nil {
		return nil, false, fmt.Errorf("load cloud groups index (%w); fallback list groups failed: %w", err, listErr)
	}
	return BuildIndex(groups, time.Now()), true, nil
}

func sortEntries(entries []GroupEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Name != entries[j].Name {
			return entries[i].Name < entries[j].Name
		}
		return entries[i].CloudStage < entries[j].CloudStage
	})
}
