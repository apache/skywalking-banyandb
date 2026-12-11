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

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

// IndexService subscribes to KindGroup metadata events and maintains cloud_groups_index.json atomically.
type IndexService struct {
	meta      metadata.Repo
	l         *logger.Logger
	groups    map[string][]CloudGroupEntry
	indexPath string
	mu        sync.Mutex
}

// NewIndexService returns an IndexService backed by meta.
func NewIndexService(meta metadata.Repo) *IndexService {
	return &IndexService{
		meta:      meta,
		groups:    make(map[string][]CloudGroupEntry),
		indexPath: filepath.Join("/tmp", DefaultCloudGroupsIndexFile),
	}
}

// Name returns the service identifier for run.Group registration.
func (*IndexService) Name() string {
	return "cloud-groups-index"
}

// FlagSet exposes the path flag for cloud_groups_index.json.
func (s *IndexService) FlagSet() *run.FlagSet {
	fs := run.NewFlagSet("cloud-groups-index")
	fs.StringVar(&s.indexPath, "cloud-groups-index-path", s.indexPath, "path to the local cloud_groups_index.json fast-lookup file")
	return fs
}

// Validate checks flag configuration.
func (s *IndexService) Validate() error {
	if s.indexPath == "" {
		return fmt.Errorf("cloud-groups-index-path cannot be empty")
	}
	return nil
}

// PreRun registers the KindGroup handler and performs an initial index sync from GroupRegistry.
func (s *IndexService) PreRun(ctx context.Context) error {
	if s.meta == nil {
		return fmt.Errorf("cloud groups index metadata repo is nil")
	}
	s.l = logger.GetLogger(s.Name())
	s.meta.RegisterHandler(s.Name(), schema.KindGroup, s)
	idx, err := RebuildIndex(ctx, s.indexPath, s.meta.GroupRegistry())
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.groups = make(map[string][]CloudGroupEntry)
	for _, entry := range idx.Groups {
		s.groups[entry.Name] = append(s.groups[entry.Name], entry)
	}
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

func (s *IndexService) applyGroupChange(name string, entries []CloudGroupEntry) {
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
	if err := s.flushLocked(); err != nil && s.l != nil {
		s.l.Error().Err(err).Str("group", name).Str("path", s.indexPath).Msg("failed to update cloud groups index")
	}
}

func (s *IndexService) flushLocked() error {
	all := make([]CloudGroupEntry, 0, len(s.groups))
	for _, entries := range s.groups {
		all = append(all, entries...)
	}
	sortEntries(all)
	return WriteIndex(s.indexPath, &CloudGroupsIndex{
		UpdatedAtNanos: time.Now().UnixNano(),
		Groups:         all,
	})
}
