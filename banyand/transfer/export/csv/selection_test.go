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
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/index"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/nativefmt"
)

func tuple(values ...*modelv1.TagValue) *transferv1.EntityTuple {
	return &transferv1.EntityTuple{Values: values}
}

// logStream is a stream like the one that holds BanyanDB's own logs: its entity is the node and
// the level, in an order other than that of the tags.
func logStream() *databasev1.Stream {
	return &databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: "log", Group: "g"},
		TagFamilies: []*databasev1.TagFamilySpec{{Name: "searchable", Tags: []*databasev1.TagSpec{
			{Name: "level", Type: databasev1.TagType_TAG_TYPE_INT},
			{Name: "message", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "node_id", Type: databasev1.TagType_TAG_TYPE_STRING},
		}}},
		Entity: &databasev1.Entity{TagNames: []string{"node_id", "level"}},
	}
}

func logInit() *transferv1.ExportRequest_Init {
	return &transferv1.ExportRequest_Init{
		Format: transferv1.Format_FORMAT_CSV, Compress: transferv1.Compress_COMPRESS_NONE,
		Selection: &transferv1.Selection{
			Begin: 100, End: 200, Group: "g", Stream: "log",
			Tuples: []*transferv1.EntityTuple{tuple(StrTV("data-0"), IntTV(3)), tuple(StrTV("data-0"), IntTV(4))},
		},
		MaxRows: proto.Uint64(10), MaxTotalBytes: proto.Uint64(1 << 20),
	}
}

func TestCheckSelection(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo, streams := metadata.NewMockRepo(ctrl), schema.NewMockStream(ctrl)
	repo.EXPECT().StreamRegistry().Return(streams).AnyTimes()
	streams.EXPECT().GetStream(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, md *commonv1.Metadata) (*databasev1.Stream, error) {
		switch md.GetName() {
		case "log":
			return logStream(), nil
		case "broken":
			return nil, errors.New("registry is down")
		default:
			return nil, schema.ErrGRPCResourceNotFound
		}
	}).AnyTimes()
	type initFunc func(*transferv1.ExportRequest_Init)
	for _, tc := range []struct {
		change initFunc
		name   string
		says   string
		want   codes.Code
	}{
		{name: "as built", change: func(*transferv1.ExportRequest_Init) {}},
		{name: "nothing asked for", change: func(i *transferv1.ExportRequest_Init) { i.Selection, i.MaxRows, i.MaxTotalBytes = nil, nil, nil }},
		{name: "nothing asked for, native", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection, i.MaxRows, i.MaxTotalBytes, i.Format = nil, nil, nil, transferv1.Format_FORMAT_NATIVE
		}},
		{name: "limits only", change: func(i *transferv1.ExportRequest_Init) { i.Selection = nil }},
		{name: "gzip with a row limit", change: func(i *transferv1.ExportRequest_Init) {
			i.Compress, i.MaxTotalBytes = transferv1.Compress_COMPRESS_GZIP, nil
		}},
		{name: "gzip with a byte limit", want: codes.InvalidArgument, says: "uncompressed", change: func(i *transferv1.ExportRequest_Init) {
			i.Compress = transferv1.Compress_COMPRESS_GZIP
		}},
		{name: "native with a selection", want: codes.InvalidArgument, says: "CSV format", change: func(i *transferv1.ExportRequest_Init) {
			i.Format, i.MaxRows, i.MaxTotalBytes = transferv1.Format_FORMAT_NATIVE, nil, nil
		}},
		{name: "native with a limit", want: codes.InvalidArgument, says: "CSV format", change: func(i *transferv1.ExportRequest_Init) {
			i.Format, i.Selection, i.MaxRows = transferv1.Format_FORMAT_NATIVE, nil, nil
		}},
		{name: "empty range", want: codes.InvalidArgument, says: "not before its end", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection.End = i.Selection.Begin
		}},
		{name: "one nanosecond", change: func(i *transferv1.ExportRequest_Init) { i.Selection.End = i.Selection.Begin + 1 }},
		{name: "unknown stream", want: codes.InvalidArgument, says: "g/nope does not exist", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection.Stream = "nope"
		}},
		{name: "registry failure", want: codes.Internal, says: "registry is down", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection.Stream = "broken"
		}},
		{name: "same tuple twice", want: codes.InvalidArgument, says: "tuples 0 and 1 are the same", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection.Tuples[1] = tuple(StrTV("data-0"), IntTV(3))
		}},
		{name: "too few values", want: codes.InvalidArgument, says: "tuple 1 has 1 values", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection.Tuples[1] = tuple(StrTV("data-0"))
		}},
		{name: "too many values", want: codes.InvalidArgument, says: "tuple 1 has 3 values", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection.Tuples[1] = tuple(StrTV("data-0"), IntTV(3), IntTV(3))
		}},
		{name: "values in tag order", want: codes.InvalidArgument, says: "entity tag node_id", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection.Tuples[1] = tuple(IntTV(3), StrTV("data-0"))
		}},
		{name: "null value", want: codes.InvalidArgument, says: "entity tag level", change: func(i *transferv1.ExportRequest_Init) {
			i.Selection.Tuples[1] = tuple(StrTV("data-0"), pbv1.NullTagValue)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			init := logInit()
			tc.change(init)
			err := CheckSelection(context.Background(), repo, init)
			require.Equal(t, tc.want, status.Code(err), "%v", err)
			if tc.says != "" {
				require.ErrorContains(t, err, tc.says)
			}
		})
	}
}

func storedSeries(t *testing.T, subject string, values ...*modelv1.TagValue) []byte {
	t.Helper()
	s := pbv1.Series{Subject: subject, EntityValues: values}
	require.NoError(t, s.Marshal())
	return s.Buffer
}

func TestMatcher(t *testing.T) {
	init := logInit()
	init.Selection.Tuples = append(init.Selection.Tuples, tuple(StrTV(""), IntTV(3)))
	m, err := newMatcher(init.GetSelection(), logStream())
	require.NoError(t, err)
	for ts, want := range map[int64]bool{99: false, 100: true, 199: true, 200: false} {
		require.Equal(t, want, m.inRange(ts), "time %d", ts)
	}
	for _, tc := range []struct {
		name      string
		subject   string
		values    []*modelv1.TagValue
		tuple     int
		matched   bool
		decidable bool
	}{
		{name: "first tuple", subject: "log", values: []*modelv1.TagValue{StrTV("data-0"), IntTV(3)}, matched: true, decidable: true},
		{name: "second tuple", subject: "log", values: []*modelv1.TagValue{StrTV("data-0"), IntTV(4)}, tuple: 1, matched: true, decidable: true},
		// Decoded, an empty string is a null, so only the stored form can find it.
		{name: "empty string", subject: "log", values: []*modelv1.TagValue{StrTV(""), IntTV(3)}, tuple: 2, matched: true, decidable: true},
		{name: "null is not an empty string", subject: "log", values: []*modelv1.TagValue{pbv1.NullTagValue, IntTV(3)}, tuple: -1, decidable: true},
		{name: "another level", subject: "log", values: []*modelv1.TagValue{StrTV("data-0"), IntTV(5)}, tuple: -1, decidable: true},
		{name: "another node with this one as prefix", subject: "log", values: []*modelv1.TagValue{StrTV("data-01"), IntTV(3)}, tuple: -1, decidable: true},
		{name: "another stream with the same entity", subject: "event", values: []*modelv1.TagValue{StrTV("data-0"), IntTV(3)}, tuple: -1, decidable: true},
		{name: "another stream with another entity", subject: "event", values: []*modelv1.TagValue{StrTV("data-0")}, tuple: -1, decidable: true},
		{name: "an entity that does not fit the schema", subject: "log", values: []*modelv1.TagValue{StrTV("data-0")}, tuple: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := storedSeries(t, tc.subject, tc.values...)
			var d seriesDecoder
			subject, values, decodeErr := d.decode(raw)
			require.NoError(t, decodeErr)
			got, matched, decidable := m.match(raw, subject, values)
			require.Equal(t, tc.tuple, got)
			require.Equal(t, tc.matched, matched)
			require.Equal(t, tc.decidable, decidable)
		})
	}
}

func TestBudget(t *testing.T) {
	const none, rows, bytes = transferv1.Limit_LIMIT_UNSPECIFIED, transferv1.Limit_LIMIT_ROWS, transferv1.Limit_LIMIT_BYTES
	for _, tc := range []struct {
		maxRows  *uint64
		maxBytes *uint64
		name     string
		sizes    []uint64
		want     []transferv1.Limit
	}{
		{name: "no limit", sizes: []uint64{1 << 40, 1 << 40}, want: []transferv1.Limit{none, none}},
		{name: "rows", maxRows: proto.Uint64(2), sizes: []uint64{5, 5, 5}, want: []transferv1.Limit{none, none, rows}},
		{name: "bytes, exactly used up", maxBytes: proto.Uint64(10), sizes: []uint64{5, 5, 1}, want: []transferv1.Limit{none, none, bytes}},
		{name: "nothing after the row that did not fit", maxBytes: proto.Uint64(10), sizes: []uint64{5, 6, 1}, want: []transferv1.Limit{none, bytes, bytes}},
		{name: "rows stop first", maxRows: proto.Uint64(1), maxBytes: proto.Uint64(100), sizes: []uint64{5, 5}, want: []transferv1.Limit{none, rows}},
		{name: "bytes stop first", maxRows: proto.Uint64(9), maxBytes: proto.Uint64(9), sizes: []uint64{5, 5}, want: []transferv1.Limit{none, bytes}},
		{name: "one row breaks both", maxRows: proto.Uint64(1), maxBytes: proto.Uint64(5), sizes: []uint64{5, 5}, want: []transferv1.Limit{none, rows}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBudget(&transferv1.ExportRequest_Init{MaxRows: tc.maxRows, MaxTotalBytes: tc.maxBytes})
			var got []transferv1.Limit
			for _, size := range tc.sizes {
				got = append(got, b.take(size))
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// produceSelected produces unit with p and returns the ids of the rows in the order of the files.
func produceSelected(t *testing.T, p *Producer, sent *[]*transferv1.ExportResponse, unit SnapshotSegment) (*transferv1.SelectionResult, []string, []*exportedFile) {
	t.Helper()
	*sent = nil
	warnings, rows, err := p.Segment(unit.Unit, unit.Dir)
	require.NoError(t, err)
	require.NotContains(t, warnings, "unit has no rows")
	files := decodeFiles(t, *sent)
	res := p.SelectionResult()
	require.NotNil(t, res)
	var ids []string
	var bytes, counted uint64
	for _, f := range files {
		bytes += f.finished.GetBytes()
		for _, n := range f.finished.GetRowCounts() {
			counted += n
		}
		for _, row := range csvRows(t, f) {
			ids = append(ids, row["_element_id"])
		}
	}
	require.Equal(t, bytes, res.GetBytes(), "the bytes are those of the files, headers included")
	require.Equal(t, counted, res.GetRows())
	require.Equal(t, rows, res.GetRows())
	require.Len(t, ids, int(rows))
	return res, ids, files
}

// goneAfterSchema cancels as soon as the streams of a group were listed.
type goneAfterSchema struct {
	metadata.Repo
	cancel context.CancelFunc
}

func (m goneAfterSchema) StreamRegistry() schema.Stream {
	return cancelingStreams{Stream: m.Repo.StreamRegistry(), cancel: m.cancel}
}

type cancelingStreams struct {
	schema.Stream
	cancel context.CancelFunc
}

func (s cancelingStreams) ListStream(ctx context.Context, opt schema.ListOpt) ([]*databasev1.Stream, error) {
	defer s.cancel()
	return s.Stream.ListStream(ctx, opt)
}

func timestampOf(t *testing.T, row ExpectedRow) int64 {
	t.Helper()
	ts, err := strconv.ParseInt(row.Cells["_timestamp"], 10, 64)
	require.NoError(t, err)
	return ts
}

// The engine writes three log rows per series, one millisecond apart, and an event half a
// second later; svc0 and svc2 are in shard 0, svc1 and svc3 in shard 1.
func TestProducer_SelectionAndLimits(t *testing.T) {
	e := StartCountEngine(t)
	want := map[string]ExpectedRow{}
	WriteStreamBatch(t, e.Pipeline, e.Base, 0, want)
	var unit SnapshotSegment
	attempt := 0
	require.Eventually(t, func() bool {
		attempt++
		for _, s := range TakeSnapshot(t, e.Stream, fmt.Sprintf("%04x", attempt)) {
			if s.TotalCount == uint64(len(want)) {
				unit = s
				return true
			}
		}
		return false
	}, 30*time.Second, 300*time.Millisecond, "the rows never reached a snapshot")
	id := func(svc, row int) string { return streamElementID("log", fmt.Sprintf("log-0-%d-%d", svc, row)) }

	var sent []*transferv1.ExportResponse
	start := func(change func(*transferv1.ExportRequest_Init)) *Producer {
		init := &transferv1.ExportRequest_Init{
			Format: transferv1.Format_FORMAT_CSV, Compress: transferv1.Compress_COMPRESS_NONE,
			Selection: &transferv1.Selection{
				// From the second row of svc1 to before the third of svc2: the event of svc1 is inside.
				Begin: e.Base.Add(time.Second + time.Millisecond).UnixNano(), End: e.Base.Add(2*time.Second + 2*time.Millisecond).UnixNano(),
				Group: cntStreamGroup, Stream: "log",
				Tuples: []*transferv1.EntityTuple{tuple(StrTV("svc2")), tuple(StrTV("absent")), tuple(StrTV("svc1"))},
			},
		}
		change(init)
		require.NoError(t, CheckSelection(context.Background(), e.Meta, init))
		return NewProducer(context.Background(), e.Meta, nil, init, func(r *transferv1.ExportResponse) error {
			sent = append(sent, r)
			return nil
		})
	}
	selected := []string{id(2, 0), id(2, 1), id(1, 1), id(1, 2)}
	first, ids, files := produceSelected(t, start(func(*transferv1.ExportRequest_Init) {}), &sent, unit)
	require.ElementsMatch(t, selected, ids)
	require.Equal(t, []uint64{2, 0, 2}, first.GetTupleRows(), "in the order of the tuples, zeros included")
	require.Equal(t, transferv1.Limit_LIMIT_UNSPECIFIED, first.GetStoppedBy())
	require.Zero(t, first.GetUndecidableRows())
	require.Len(t, files, 2, "one file per shard")
	order := ids // of the reading, which the limits cut

	t.Run("the time range is half open", func(t *testing.T) {
		for _, tc := range []struct {
			want       []string
			begin, end time.Duration
		}{
			{begin: time.Second, end: time.Second + time.Millisecond, want: []string{id(1, 0)}},
			{begin: time.Second, end: time.Second + time.Millisecond + 1, want: []string{id(1, 0), id(1, 1)}},
			{begin: time.Second + 1, end: time.Second + 2*time.Millisecond, want: []string{id(1, 1)}},
		} {
			p := start(func(i *transferv1.ExportRequest_Init) {
				i.Selection.Begin, i.Selection.End = e.Base.Add(tc.begin).UnixNano(), e.Base.Add(tc.end).UnixNano()
			})
			_, got, _ := produceSelected(t, p, &sent, unit)
			require.ElementsMatch(t, tc.want, got)
		}
	})

	t.Run("row limit", func(t *testing.T) {
		for limit, wantFiles := range map[uint64]int{1: 1, 2: 1, 3: 2, 4: 2, 5: 2} {
			res, got, limited := produceSelected(t, start(func(i *transferv1.ExportRequest_Init) { i.MaxRows = proto.Uint64(limit) }), &sent, unit)
			n := min(int(limit), len(order))
			require.Equal(t, order[:n], got, "limit %d: a prefix in reading order", limit)
			require.Len(t, limited, wantFiles, "limit %d: a shard after the stop has no file", limit)
			stopped := transferv1.Limit_LIMIT_ROWS
			if limit >= 4 {
				stopped = transferv1.Limit_LIMIT_UNSPECIFIED // 4 uses the limit up with nothing left out
			}
			require.Equal(t, stopped, res.GetStoppedBy(), "limit %d", limit)
		}
	})

	t.Run("byte limit", func(t *testing.T) {
		firstShard := files[0].finished.GetBytes()
		for _, tc := range []struct {
			name  string
			limit uint64
			rows  int
			stop  transferv1.Limit
		}{
			{name: "everything fits exactly", limit: first.GetBytes(), rows: 4},
			{name: "one byte short", limit: first.GetBytes() - 1, rows: 3, stop: transferv1.Limit_LIMIT_BYTES},
			{name: "only the first shard", limit: firstShard, rows: 2, stop: transferv1.Limit_LIMIT_BYTES},
			{name: "the first shard one byte short", limit: firstShard - 1, rows: 1, stop: transferv1.Limit_LIMIT_BYTES},
			{name: "not even a header", limit: 1, stop: transferv1.Limit_LIMIT_BYTES},
		} {
			t.Run(tc.name, func(t *testing.T) {
				res, got, limited := produceSelected(t, start(func(i *transferv1.ExportRequest_Init) { i.MaxTotalBytes = proto.Uint64(tc.limit) }), &sent, unit)
				require.Len(t, got, tc.rows)
				require.Equal(t, order[:tc.rows], append([]string{}, got...))
				require.LessOrEqual(t, res.GetBytes(), tc.limit)
				require.Equal(t, tc.stop, res.GetStoppedBy())
				if tc.rows == 0 {
					require.Empty(t, limited, "no file for a header without a row")
				}
			})
		}
	})

	t.Run("the limits hold over all units of the stream", func(t *testing.T) {
		p := start(func(i *transferv1.ExportRequest_Init) { i.MaxRows = proto.Uint64(5) })
		res, _, _ := produceSelected(t, p, &sent, unit)
		require.Equal(t, uint64(4), res.GetRows())
		require.Equal(t, transferv1.Limit_LIMIT_UNSPECIFIED, res.GetStoppedBy())
		res, _, _ = produceSelected(t, p, &sent, unit)
		require.Equal(t, uint64(1), res.GetRows())
		require.Equal(t, transferv1.Limit_LIMIT_ROWS, res.GetStoppedBy())
		res, _, limited := produceSelected(t, p, &sent, unit)
		require.Zero(t, res.GetRows())
		require.Equal(t, transferv1.Limit_LIMIT_ROWS, res.GetStoppedBy(), "a unit after the stop leaves its rows out too")
		require.Equal(t, []uint64{0, 0, 0}, res.GetTupleRows())
		require.Empty(t, limited)
	})

	t.Run("limits without a selection", func(t *testing.T) {
		p := start(func(i *transferv1.ExportRequest_Init) { i.Selection, i.MaxRows = nil, proto.Uint64(uint64(len(want))) })
		res, got, _ := produceSelected(t, p, &sent, unit)
		require.Len(t, got, len(want))
		require.Empty(t, res.GetTupleRows())
		require.Equal(t, transferv1.Limit_LIMIT_UNSPECIFIED, res.GetStoppedBy())
	})

	t.Run("neither", func(t *testing.T) {
		p := start(func(i *transferv1.ExportRequest_Init) { i.Selection = nil })
		_, rows, err := p.Segment(unit.Unit, unit.Dir)
		require.NoError(t, err)
		require.Equal(t, uint64(len(want)), rows)
		require.Nil(t, p.SelectionResult())
	})

	t.Run("refused units", func(t *testing.T) {
		p := start(func(*transferv1.ExportRequest_Init) {})
		other := proto.Clone(unit.Unit).(*transferv1.SegmentUnit)
		other.Group = "another"
		_, _, err := p.Segment(other, unit.Dir)
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		other = proto.Clone(unit.Unit).(*transferv1.SegmentUnit)
		other.Catalog = commonv1.Catalog_CATALOG_MEASURE
		_, _, err = p.Segment(other, unit.Dir)
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		_, _, err = p.Property(&transferv1.PropertyUnit{Group: cntStreamGroup}, unit.Dir)
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		require.Nil(t, p.SelectionResult())
	})

	t.Run("a client that is gone ends a unit without a matching row", func(t *testing.T) {
		p := start(func(i *transferv1.ExportRequest_Init) {
			i.Selection.Tuples = []*transferv1.EntityTuple{tuple(StrTV("absent"))}
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// Gone after the schema was read, whose registry would notice it too.
		p.ctx, p.meta = ctx, goneAfterSchema{Repo: p.meta, cancel: cancel}
		_, _, err := p.Segment(unit.Unit, unit.Dir)
		require.Equal(t, codes.Canceled, status.Code(err), "%v", err)
		require.Nil(t, p.SelectionResult())
	})

	t.Run("the stream leaves the schema after init", func(t *testing.T) {
		// Its rows would be dropped without a file, which nothing would tell from a quiet unit.
		p := start(func(*transferv1.ExportRequest_Init) {})
		p.settings.selection = proto.Clone(p.settings.selection).(*transferv1.Selection)
		p.settings.selection.Stream = "gone"
		_, _, err := p.Segment(unit.Unit, unit.Dir)
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		require.ErrorContains(t, err, "no longer in the schema registry")
		require.Nil(t, p.SelectionResult())
	})

	// Every window between two rows, checked against the rows as they were written: skipping blocks
	// must not change what is selected.
	sweep := func(t *testing.T) {
		t.Helper()
		bounds := map[int64]struct{}{e.Base.Add(-time.Second).UnixNano(): {}, e.Base.Add(time.Minute).UnixNano(): {}}
		for _, row := range want {
			bounds[timestampOf(t, row)] = struct{}{}
		}
		sorted := slices.Sorted(maps.Keys(bounds))
		tupleOf := map[string]int{"svc2": 0, "absent": 1, "svc1": 2}
		windows := 0
		for n, begin := range sorted {
			for _, end := range sorted[n+1:] {
				windows++
				var wantIDs []string
				wantRows := make([]uint64, len(tupleOf))
				for rowID, row := range want {
					tupleIndex, asked := tupleOf[row.Cells["searchable.svc"]]
					if ts := timestampOf(t, row); asked && row.Cells["_name"] == "log" && ts >= begin && ts < end {
						wantIDs = append(wantIDs, rowID)
						wantRows[tupleIndex]++
					}
				}
				p := start(func(i *transferv1.ExportRequest_Init) { i.Selection.Begin, i.Selection.End = begin, end })
				res, got, _ := produceSelected(t, p, &sent, unit)
				require.ElementsMatch(t, wantIDs, got, "window [%d, %d)", begin, end)
				require.Equal(t, wantRows, res.GetTupleRows(), "window [%d, %d)", begin, end)
				require.Zero(t, res.GetUndecidableRows())
			}
		}
		require.Equal(t, 153, windows, "16 rows at different times and the two outer bounds")
	}
	partDirs, err := filepath.Glob(filepath.Join(unit.Dir, nativefmt.ShardDirPrefix+"*", "[0-9a-f]*", "metadata.json"))
	require.NoError(t, err)
	require.NotEmpty(t, partDirs)
	t.Run("every window, series from the index", func(t *testing.T) {
		for _, f := range partDirs {
			require.NoFileExists(t, filepath.Join(filepath.Dir(f), "smeta.bin"))
		}
		sweep(t)
	})
	t.Run("every window, series from the parts", func(t *testing.T) {
		var docs index.Documents
		for svc := range CntSeries {
			for _, name := range []string{"log", "event"} {
				docs = append(docs, index.Document{DocID: uint64(len(docs) + 1), EntityValues: storedSeries(t, name, StrTV(fmt.Sprintf("svc%d", svc)))})
			}
		}
		smeta, marshalErr := docs.Marshal()
		require.NoError(t, marshalErr)
		for _, f := range partDirs {
			require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(f), "smeta.bin"), smeta, 0o600))
		}
		require.NoError(t, os.RemoveAll(filepath.Join(unit.Dir, nativefmt.SeriesIndexDir)))
		sweep(t)
	})

	t.Run("the entity of the stream changes after init", func(t *testing.T) {
		// The tuples were checked against an entity of one tag and would now be held against two.
		p := start(func(*transferv1.ExportRequest_Init) {})
		p.meta = listedStreams{Repo: p.meta, list: withEntity("log", "svc", "msg")}
		_, _, err := p.Segment(unit.Unit, unit.Dir)
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		require.ErrorContains(t, err, "the schema changed since the export stream was opened")
		require.Nil(t, p.SelectionResult())
	})

	t.Run("rows whose entity does not fit the schema are undecidable", func(t *testing.T) {
		// The rows were written with an entity of one tag. With an entity of two, no row can be
		// held against a tuple, so every row of the stream in the range might have matched.
		p := start(func(*transferv1.ExportRequest_Init) {})
		p.meta = listedStreams{Repo: p.meta, list: withEntity("log", "svc", "msg")}
		p.settings.selection = proto.Clone(p.settings.selection).(*transferv1.Selection)
		for _, tp := range p.settings.selection.Tuples {
			tp.Values = append(tp.Values, StrTV("any"))
		}
		sent = nil
		warnings, rows, err := p.Segment(unit.Unit, unit.Dir)
		require.NoError(t, err)
		require.Zero(t, rows)
		res := p.SelectionResult()
		require.NotNil(t, res)
		require.Equal(t, uint64(4), res.GetUndecidableRows(), "the four log rows in the range; the event is of another stream")
		require.Equal(t, []uint64{0, 0, 0}, res.GetTupleRows())
		require.Equal(t, transferv1.Limit_LIMIT_UNSPECIFIED, res.GetStoppedBy())
		require.Contains(t, strings.Join(warnings, "\n"), "stream log rows whose entity does not fit the schema")
	})

	t.Run("a limit alone counts the rows of a stream that left the schema", func(t *testing.T) {
		// Without a selection every row is asked for, so a row that cannot be written is missing.
		p := start(func(i *transferv1.ExportRequest_Init) { i.Selection, i.MaxRows = nil, proto.Uint64(1000) })
		p.meta = listedStreams{Repo: p.meta, list: func(streams []*databasev1.Stream) []*databasev1.Stream {
			return slices.DeleteFunc(streams, func(st *databasev1.Stream) bool { return st.GetMetadata().GetName() == "event" })
		}}
		sent = nil
		warnings, rows, err := p.Segment(unit.Unit, unit.Dir)
		require.NoError(t, err)
		events := 0
		for _, row := range want {
			if row.Cells["_name"] == "event" {
				events++
			}
		}
		require.Equal(t, 4, events, "one per series")
		res := p.SelectionResult()
		require.NotNil(t, res)
		require.Equal(t, uint64(events), res.GetUndecidableRows())
		require.Equal(t, uint64(len(want)-events), rows)
		require.Equal(t, rows, res.GetRows())
		require.Empty(t, res.GetTupleRows())
		require.Contains(t, strings.Join(warnings, "\n"), "stream event is not in the schema registry")
	})

	// The last two, as they take data out of the snapshot.
	t.Run("rows without series metadata are undecidable in the range only", func(t *testing.T) {
		for _, f := range partDirs {
			require.NoError(t, os.Remove(filepath.Join(filepath.Dir(f), "smeta.bin")))
		}
		res, got, _ := produceSelected(t, start(func(*transferv1.ExportRequest_Init) {}), &sent, unit)
		require.Empty(t, got)
		inRange := 0
		for _, row := range want {
			if at := time.Duration(timestampOf(t, row) - e.Base.UnixNano()); at >= time.Second+time.Millisecond && at < 2*time.Second+2*time.Millisecond {
				inRange++
			}
		}
		require.Equal(t, 5, inRange, "four log rows and the event of svc1")
		require.Equal(t, uint64(5), res.GetUndecidableRows())
		require.Equal(t, transferv1.Limit_LIMIT_UNSPECIFIED, res.GetStoppedBy(), "it is not a limit")
		p := start(func(i *transferv1.ExportRequest_Init) {
			i.Selection.Begin, i.Selection.End = e.Base.Add(time.Hour).UnixNano(), e.Base.Add(2*time.Hour).UnixNano()
		})
		res, _, _ = produceSelected(t, p, &sent, unit)
		require.Zero(t, res.GetUndecidableRows())
	})
	t.Run("blocks outside the range are not read", func(t *testing.T) {
		for _, f := range partDirs {
			// Replaced rather than written to: the snapshot shares its files with the engine.
			ts := filepath.Join(filepath.Dir(f), "timestamps.bin")
			require.NoError(t, os.Remove(ts))
			require.NoError(t, os.WriteFile(ts, nil, 0o600))
		}
		_, _, readErr := start(func(*transferv1.ExportRequest_Init) {}).Segment(unit.Unit, unit.Dir)
		require.Error(t, readErr, "a block in the range is read")
		p := start(func(i *transferv1.ExportRequest_Init) {
			i.Selection.Begin, i.Selection.End = e.Base.Add(time.Hour).UnixNano(), e.Base.Add(2*time.Hour).UnixNano()
		})
		res, _, _ := produceSelected(t, p, &sent, unit)
		require.Zero(t, res.GetRows())
	})
	require.True(t, slices.IsSortedFunc(files, func(a, b *exportedFile) int { return int(a.started.GetShardId()) - int(b.started.GetShardId()) }))
}
