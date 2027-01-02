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

package measure

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
	_ "time/tzdata" // The test must not depend on the time zones installed on the host.

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// TestLegacyEmptySegmentRows writes and queries data points around a segment [10:00, 10:00), which the former alignment of
// hourly segments left on disk with the points of 10:00 and later. The stored points must stay readable, and no new point
// may go into that segment.
func TestLegacyEmptySegmentRows(t *testing.T) {
	if !test.InTimeZone(t, "Asia/Singapore") {
		return
	}
	loc, err := time.LoadLocation("Asia/Singapore")
	require.NoError(t, err)
	location := t.TempDir()
	at := func(hour, minute int) time.Time { return time.Date(2026, 1, 1, hour, minute, 0, 0, loc) }
	legacy := at(10, 0)

	schema, rules := newLimitSchema()
	is := indexSchema{indexRules: rules}
	is.parse(schema)
	entity := pbv1.Series{Subject: limitTestMeasure, EntityValues: limitEntity("svc_a", "inst")}
	require.NoError(t, entity.Marshal())
	series := &limitSeries{inst: "inst", group: "g0", scores: []int64{0}, id: entity.ID}
	docs := index.Documents{{DocID: uint64(series.id), EntityValues: entity.Buffer, Fields: limitFields(series, 0)}}
	shard := int(uint64(series.id) % limitShards)

	open := func() *limitFixture {
		db, openErr := storage.OpenTSDB(context.Background(), storage.TSDBOpts[*tsTable, option]{
			ShardNum:         limitShards,
			Location:         location,
			TSTableCreator:   newTSTable,
			SegmentInterval:  storage.IntervalRule{Unit: storage.HOUR, Num: 2},
			TTL:              storage.IntervalRule{Unit: storage.DAY, Num: 3},
			DisableRetention: true,
			RootLeaseFactory: func(lock fs.File, root string) (storage.RootLease, error) {
				return native.NewFileRootLease(lock, root)
			},
			Option: option{protector: protector.Nop{}, mergePolicy: newDefaultMergePolicyForTesting()},
		}, nil, "test-group")
		require.NoError(t, openErr)
		m := &measure{schema: schema, pm: protector.Nop{}, name: limitTestMeasure, group: schema.GetMetadata().GetGroup()}
		m.indexSchema.Store(is)
		m.tsdb.Store(db)
		return &limitFixture{m: m, db: db, rule: rules[0], series: []*limitSeries{series}}
	}
	write := func(fx *limitFixture, ts time.Time, version int64) error {
		seg, createErr := fx.db.CreateSegmentIfNotExist(ts)
		if createErr != nil {
			return createErr
		}
		defer seg.DecRef()
		require.NoError(t, seg.IndexDB().Insert(docs))
		tst, tableErr := seg.CreateTSTableIfNotExist(common.ShardID(shard))
		require.NoError(t, tableErr)
		fx.write(tst, shard, ts, ts.Add(time.Nanosecond), version, func(*limitSeries) []time.Time { return []time.Time{ts} })
		require.Eventually(t, allPartsFlushed(tst), flags.EventuallyTimeout, 10*time.Millisecond)
		return nil
	}
	query := func(fx *limitFixture, from, to time.Time) []string {
		fx.window = timestamp.NewInclusiveTimeRange(from, to)
		var got []string
		for _, point := range fx.queryLimitPoints(t, modelv1.Sort_SORT_ASC, 0, nil) {
			got = append(got, time.Unix(0, point.ts).In(loc).Format("15:04:05.999999999"))
		}
		slices.Sort(got)
		return got
	}

	fx := open()
	for _, ts := range []time.Time{at(9, 30), legacy, at(10, 40)} {
		require.NoError(t, write(fx, ts, 1))
	}
	require.NoError(t, fx.db.Close())
	metaPath := filepath.Join(location, "seg-2026010110", storage.SegmentMetadataFilename)
	raw, err := os.ReadFile(metaPath)
	require.NoError(t, err)
	var meta storage.SegmentMetadata
	require.NoError(t, json.Unmarshal(raw, &meta))
	meta.EndTime = legacy.Format(time.RFC3339Nano)
	raw, err = json.Marshal(meta)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(metaPath, raw, storage.FilePerm))

	fx = open()
	require.Equal(t, []string{"09:30:00", "10:00:00"}, query(fx, at(9, 0), legacy))
	for version, pass := range []string{"first open", "reopen"} {
		if version > 0 {
			fx = open()
		}
		for _, c := range []struct {
			ts     time.Time
			stored bool
		}{
			{legacy.Add(-time.Nanosecond), true},
			{legacy, false},
			{legacy.Add(time.Nanosecond), false},
			{at(10, 30), false},
			{at(12, 0).Add(-time.Nanosecond), false},
			{at(12, 0), true},
		} {
			var writeErr error
			require.NotPanics(t, func() { writeErr = write(fx, c.ts, int64(version+2)) })
			if c.stored {
				assert.NoErrorf(t, writeErr, "%s: %s", pass, c.ts)
			} else {
				assert.ErrorContainsf(t, writeErr, "invalid range", "%s: %s", pass, c.ts)
			}
		}
		assert.Equal(t, []string{"09:30:00", "09:59:59.999999999", "10:00:00"}, query(fx, at(9, 0), legacy), pass)
		assert.Equal(t, []string{"09:30:00", "09:59:59.999999999", "10:00:00", "10:40:00", "12:00:00"}, query(fx, at(9, 0), at(13, 0)), pass)
		require.NoError(t, fx.db.Close())
		got, readErr := os.ReadFile(metaPath)
		require.NoError(t, readErr)
		assert.Equal(t, string(raw), string(got), pass)
	}
}
