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

package cloud

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

// IndexService subscribes to KindGroup metadata events and maintains cloud_groups_index.json atomically.
type IndexService struct {
	dataPath  func() string
	meta      metadata.Repo
	l         *logger.Logger
	groups    map[string][]GroupEntry
	indexPath string
	mu        sync.Mutex
}

// NewIndexService returns an IndexService backed by meta.
// dataPath supplies the node-local property data directory after flags are parsed.
func NewIndexService(meta metadata.Repo, dataPath func() string) *IndexService {
	return &IndexService{
		meta:     meta,
		groups:   make(map[string][]GroupEntry),
		dataPath: dataPath,
	}
}

// Name returns the service identifier for run.Group registration.
func (*IndexService) Name() string {
	return "cloud-groups-index"
}

// FlagSet exposes the path flag for cloud_groups_index.json.
func (s *IndexService) FlagSet() *run.FlagSet {
	fs := run.NewFlagSet("cloud-groups-index")
	fs.StringVar(&s.indexPath, "cloud-groups-index-path", s.indexPath, "path to the local index (default: <property-root-path>/property/cloud/cloud_groups_index.json)")
	return fs
}

// Validate checks flag configuration.
func (s *IndexService) Validate() error {
	if s.indexPath == "" && s.dataPath == nil {
		return fmt.Errorf("cloud-groups-index-path cannot be empty without a node data path")
	}
	return nil
}

// PreRun registers the KindGroup handler and performs an initial index sync from GroupRegistry.
func (s *IndexService) PreRun(ctx context.Context) error {
	if s.meta == nil {
		return fmt.Errorf("cloud groups index metadata repo is nil")
	}
	if s.indexPath == "" {
		var dataPath string
		if s.dataPath != nil {
			dataPath = s.dataPath()
		}
		if dataPath == "" {
			return fmt.Errorf("cloud groups index node data path is empty")
		}
		s.indexPath = filepath.Join(filepath.Dir(dataPath), "cloud", DefaultCloudGroupsIndexFile)
	}
	// Watch callbacks must not publish changes until the initial snapshot is seeded.
	s.mu.Lock()
	defer s.mu.Unlock()
	s.l = logger.GetLogger("cloud", "index")
	s.meta.RegisterHandler(s.Name(), schema.KindGroup, s)
	opID := uuid.NewString()
	start := time.Now()
	idx, err := RebuildIndex(ctx, s.indexPath, s.meta.GroupRegistry())
	if err != nil {
		s.l.Error().Str("op_id", opID).Dur("duration", time.Since(start)).Err(err).Msg("failed to rebuild cloud groups index")
		return err
	}
	s.groups = make(map[string][]GroupEntry)
	for _, entry := range idx.Groups {
		s.groups[entry.Name] = append(s.groups[entry.Name], entry)
	}
	s.l.Info().Str("op_id", opID).Int("entries", len(idx.Groups)).Dur("duration", time.Since(start)).Msg("rebuilt cloud groups index")
	return nil
}

// OnInit satisfies schema.EventHandler.
func (*IndexService) OnInit([]schema.Kind) (bool, []int64) {
	return false, nil
}

// OnAddOrUpdate updates cloud_groups_index.json when a cloud-backed group is created or modified.
func (s *IndexService) OnAddOrUpdate(md schema.Metadata) {
	if md.Kind != schema.KindGroup {
		return
	}
	group, ok := md.Spec.(*commonv1.Group)
	if !ok || group == nil || group.GetMetadata().GetName() == "" {
		return
	}
	s.applyGroupChange(group.GetMetadata().GetName(), ExtractCloudEntries(group))
}

// OnDelete removes a deleted cloud-backed group from cloud_groups_index.json.
func (s *IndexService) OnDelete(md schema.Metadata) {
	if md.Kind != schema.KindGroup {
		return
	}
	name := md.Name
	if group, ok := md.Spec.(*commonv1.Group); ok && group != nil && group.GetMetadata().GetName() != "" {
		name = group.GetMetadata().GetName()
	}
	if name == "" {
		return
	}
	s.applyGroupChange(name, nil)
}

func (s *IndexService) applyGroupChange(name string, entries []GroupEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(entries) == 0 {
		if _, existed := s.groups[name]; !existed {
			return
		}
		delete(s.groups, name)
	}
	if len(entries) > 0 {
		s.groups[name] = entries
	}
	opID := uuid.NewString()
	start := time.Now()
	if err := s.flushLocked(); err != nil && s.l != nil {
		s.l.Error().Str("op_id", opID).Str("group", name).Dur("duration", time.Since(start)).Err(err).Msg("failed to sync cloud groups index")
	}
}

func (s *IndexService) flushLocked() error {
	all := make([]GroupEntry, 0, len(s.groups))
	for _, entries := range s.groups {
		all = append(all, entries...)
	}
	return WriteIndex(s.indexPath, newIndex(all, time.Now()))
}
