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

package csv

import (
	"errors"
	"fmt"
	"path/filepath"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/dump"
	dumpstream "github.com/apache/skywalking-banyandb/banyand/internal/dump/stream"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/transfer/export/snapshot"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/nativefmt"
)

// entityColumn binds one entity tag of a resource to its layout column.
type entityColumn struct {
	index int
	ok    bool
}

// entityColumns maps each Entity.TagNames position to the layout column of that tag.
func entityColumns(layout *csvfmt.Layout, resource string, entity *databasev1.Entity, families []*databasev1.TagFamilySpec) []entityColumn {
	out := make([]entityColumn, len(entity.GetTagNames()))
	for i, name := range entity.GetTagNames() {
		for _, fam := range families {
			for _, t := range fam.GetTags() {
				if t.GetName() != name || out[i].ok {
					continue
				}
				out[i].index, out[i].ok = layout.TagIndex(resource, fam.GetName(), name)
			}
		}
	}
	return out
}

// tagColumns maps "family.tag" of every tag of a resource to its layout column.
func tagColumns(layout *csvfmt.Layout, resource string, families []*databasev1.TagFamilySpec) map[string]int {
	out := map[string]int{}
	for _, fam := range families {
		for _, t := range fam.GetTags() {
			if idx, ok := layout.TagIndex(resource, fam.GetName(), t.GetName()); ok {
				out[fam.GetName()+"."+t.GetName()] = idx
			}
		}
	}
	return out
}

// setIfNull fills a cell that no earlier source filled.
func setIfNull(cells []string, idx int, value string) {
	if cells[idx] == csvfmt.NullCell {
		cells[idx] = value
	}
}

type streamResource struct {
	tags   map[string]int
	entity []entityColumn
}

func produceStreamCSV(run *unitRun, unit *transferv1.SegmentUnit, segDir string) error {
	group := unit.GetGroup()
	streams, err := run.meta.StreamRegistry().ListStream(run.ctx, schema.ListOpt{Group: group})
	if err != nil {
		return status.Errorf(codes.Internal, "list streams of group %s: %v", group, err)
	}
	layout, err := csvfmt.StreamLayout(streams)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "stream group %s cannot be exported as CSV: %v", group, err)
	}
	match, err := run.settings.matcherFor(streams)
	if err != nil {
		return err
	}
	resources := make(map[string]*streamResource, len(streams))
	revisions := make(map[string]int64, len(streams))
	for _, s := range streams {
		name := s.GetMetadata().GetName()
		resources[name] = &streamResource{
			tags:   tagColumns(layout, name, s.GetTagFamilies()),
			entity: entityColumns(layout, name, s.GetEntity(), s.GetTagFamilies()),
		}
		revisions[name] = s.GetMetadata().GetModRevision()
	}
	// The series index only backs EntityValues for parts without smeta.bin.
	resolver, err := dump.NewIndexResolver(segDir, dump.DefaultIndexCacheSize, nil)
	if err != nil {
		return snapshot.ReadError("open the series index of "+segDir, err)
	}
	defer resolver.Close()
	fixed := fixedColumns(layout)
	for i, shard := range unit.GetShardIds() {
		fw := run.newWriter(layout, shardPrefix(unit, shard), shard, uint32(i), false, revisions)
		shardDir := filepath.Join(segDir, nativefmt.ShardDir(shard))
		if err = writeStreamShard(run, fw, shardDir, resolver, layout, fixed, resources, match); err != nil {
			return err
		}
		if err = fw.close(); err != nil {
			return snapshot.ReadError("finish "+shardDir, err)
		}
		if run.stopped() {
			return nil
		}
	}
	return nil
}

// writeStreamShard writes the rows of one shard that match selects, until a limit stops the unit.
func writeStreamShard(run *unitRun, fw *fileWriter, shardDir string, resolver *dump.IndexResolver, layout *csvfmt.Layout,
	fixed map[csvfmt.ColumnKind]int, resources map[string]*streamResource, match *matcher,
) error {
	partIDs, err := snapshot.SessionPartIDs(shardDir)
	if err != nil {
		return snapshot.ReadError("list parts of "+shardDir, err)
	}
	cells := layout.NewRow()
	var series seriesDecoder
	for _, id := range partIDs {
		part, openErr := openSnapshotPart(dumpstream.OpenPart, id, shardDir)
		if openErr != nil {
			return openErr
		}
		part.SetIndexResolver(resolver)
		part.SetReuseBuffers(true)
		if match != nil {
			part.SetTimeRange(match.begin, match.end)
		}
		it := part.Iterator()
		for it.Next() {
			// A row that does not match sends nothing, so only this notices that the client is gone.
			if match != nil && run.ctx.Err() != nil {
				_ = it.Close()
				_ = part.Close()
				return snapshot.ReadError("read "+shardDir, run.ctx.Err())
			}
			row := it.Row()
			// The time first: a row outside the range counts nowhere, readable or not.
			if !match.inRange(row.Timestamp) {
				continue
			}
			subject, entityValues, ok := subjectOf(run, &series, "stream", row.EntityValues)
			if !ok {
				run.undecidable++
				continue
			}
			tuple, matched, decidable := match.match(row.EntityValues, subject, entityValues)
			if !decidable {
				run.undecidable++
				run.dropRow("stream " + subject + " rows whose entity does not fit the schema")
			}
			if !matched {
				continue
			}
			res, known := resources[subject]
			if !known {
				run.undecidable++
				run.dropRow("stream " + subject + " is not in the schema registry")
				continue
			}
			resetRow(cells)
			cells[fixed[csvfmt.KindElementID]] = csvfmt.EncodeElementID(row.ElementID)
			cells[fixed[csvfmt.KindTimestamp]] = csvfmt.EncodeTimestamp(row.Timestamp)
			setStoredTags(cells, layout, row.Tags, row.TagTypes, res.tags, run, subject)
			fillEntity(cells, res.entity, entityValues)
			if err = fw.writeRow(subject, cells); err != nil {
				_ = it.Close()
				_ = part.Close()
				if errors.Is(err, csvfmt.ErrRowRefused) {
					return nil
				}
				return snapshot.ReadError("write "+subject+" row", err)
			}
			if tuple >= 0 {
				run.tupleRows[tuple]++
			}
		}
		err = it.Err()
		_ = it.Close()
		_ = part.Close()
		if err != nil {
			return snapshot.ReadError(fmt.Sprintf("read part %016x of %s", id, shardDir), err)
		}
	}
	return nil
}

// fillEntity places the entity tag values decoded from the series into their columns,
// unless a stored value already filled them.
func fillEntity(cells []string, cols []entityColumn, values []*modelv1.TagValue) {
	for i, col := range cols {
		if !col.ok || i >= len(values) {
			continue
		}
		setIfNull(cells, col.index, csvfmt.EncodeTagValue(values[i]))
	}
}
