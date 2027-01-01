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

// Package storage implements a time-series-based storage engine.
// It provides:
//   - Partition data based on a time axis.
//   - Sharding data based on a series id which represents a unique entity of stream/measure
//   - Retrieving data based on index.Filter.
//   - Cleaning expired data, or the data retention.
package storage

import (
	"context"
	"io"
	"time"

	"github.com/pkg/errors"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/index/native/criteria"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	shardPathPrefix = "shard"
	shardTemplate   = shardPathPrefix + "-%d"
	metadataPath    = "metadata"
	segTemplate     = "seg-%s"
	segPathPrefix   = "seg"

	hourFormat = "2006010215"
	dayFormat  = "20060102"

	// DirPerm is the permission of the directory.
	DirPerm = 0o700
	// SnapshotsDir is the directory for snapshots.
	SnapshotsDir = "snapshots"
	// ExportSnapshotsDir is the directory for export session snapshots, kept apart from
	// SnapshotsDir so the snapshot reclaimers never touch a session.
	ExportSnapshotsDir = "export-snapshots"
	// RepairDir is the directory for repairs.
	RepairDir = "repairs"
	// DataDir is the directory for data.
	DataDir = "data"
	// FilePerm is the permission of the file.
	FilePerm = 0o600
)

var (
	// ErrUnknownShard indicates that the shard is not found.
	ErrUnknownShard = errors.New("unknown shard")
	// ErrNoCurrentSnapshot is returned when a shard has no current snapshot available.
	ErrNoCurrentSnapshot = errors.New("no current snapshot available")
	errOpenDatabase      = errors.New("fails to open the database")

	lfs = fs.NewLocalFileSystemWithLogger(logger.GetLogger("storage"))
)

// SupplyTSDB allows getting a tsdb's runtime.
type SupplyTSDB[T TSTable] func() T

// IndexSearchOpts is the options for searching index.
//
//nolint:govet // option fields are grouped by purpose, not padding.
type IndexSearchOpts struct {
	// PatternRequests intersect whole-value indexed patterns before row reads.
	PatternRequests []native.TermSetRequest
	// Criteria is the filter the series index evaluates over the universe
	// (the series matchers for Search, or Subject for
	// SearchWithoutSeries) via a criteria.FieldResolver-backed
	// pkg/index/native/criteria.Filter call. A nil Criteria matches every
	// document the universe already selected.
	Criteria *modelv1.Criteria
	// Fields resolves a Criteria condition's tag name to the engine field
	// (and, for MATCH, the analyzer) that carries it. Required whenever
	// Criteria is non-nil.
	Fields criteria.FieldResolver
	// Subject is the literal `_im_name` term value SearchWithoutSeries
	// scopes its universe to -- the index-mode measure's name. It is ignored
	// by Search, which scopes its universe to the supplied series matchers
	// instead.
	Subject    string
	Order      *index.OrderBy
	TimeRange  *timestamp.TimeRange
	Projection []index.FieldKey
	// MultiValueProjection identifies projected fields whose complete stored
	// value sequence is also returned in SeriesData.MultiValueFields.
	// Other projections retain their last-value-wins behavior.
	MultiValueProjection map[string]struct{}
	// IsShadowed reports which of the identifiers a newer segment already returns for this query (same subject, time
	// range, criteria and patterns). With Limit it lets an index-mode search drop shadowed rows before it truncates.
	IsShadowed  func(ctx context.Context, identifiers [][]byte) (map[string]struct{}, error)
	PreloadSize int
	// Limit, when positive, is how many rows the caller can use from this search (its offset plus limit). An
	// index-mode search with a time order and IsShadowed then returns only the first Limit rows that IsShadowed does not
	// hold, in time order, reading the stored fields of only those rows, and reports it in SeriesData.LimitApplied. A
	// series search (Search with series matchers) ordered by an index rule, without IsShadowed, reads Limit as a count of
	// SERIES: it returns the first Limit series in the rule's order, reports whether more exist in SeriesData.MoreSeries,
	// and sets LimitApplied. An index-mode search with IsShadowed and no order returns the first Limit rows that
	// IsShadowed does not hold, in no particular order, reading the stored fields of only those rows, and sets
	// LimitApplied. Any other search ignores it and returns every row.
	Limit int
}

// FieldResult is the result of a field.
type FieldResult map[string][]byte

// FieldResultList is a list of FieldResult.
type FieldResultList []FieldResult

// SeriesData is the result of a series. Timestamps, Versions, TimestampSet
// and VersionSet are always exactly len(SeriesList) long -- one entry per
// row, aligned 1:1 with SeriesList by position. TimestampSet[i]/VersionSet[i]
// report whether Timestamps[i]/Versions[i] holds a real value (true) or the
// zero value because that row carried none (false). This replaces a legacy
// convention that appended Timestamps/Versions only for rows that had one,
// which silently shifted every later row's values out of alignment with
// SeriesList whenever an earlier row lacked a timestamp or version.
type SeriesData struct {
	SeriesList pbv1.SeriesList
	Fields     FieldResultList
	// MultiValueFields aligns with SeriesList when MultiValueProjection is set.
	// Element order and duplicate values match the original stored fields.
	MultiValueFields []map[string][][]byte
	Timestamps       []int64
	Versions         []int64
	TimestampSet     []bool
	VersionSet       []bool
	// LimitApplied reports that the search truncated to IndexSearchOpts.Limit and already applied
	// IndexSearchOpts.IsShadowed, so the caller must not de-duplicate the rows again.
	LimitApplied bool
	// MoreSeries reports, for a series search truncated to IndexSearchOpts.Limit series, that more series than the
	// returned ones matched, in the order after them.
	MoreSeries bool
}

// IndexDB is the interface of index database.
type IndexDB interface {
	Insert(docs index.Documents) error
	Update(docs index.Documents) error
	Search(ctx context.Context, series []*pbv1.Series, opts IndexSearchOpts) (SeriesData, [][]byte, error)
	SearchWithoutSeries(ctx context.Context, opts IndexSearchOpts) (sd SeriesData, sortedValues [][]byte, err error)
	// ExistingIdentifiers returns which of the identifiers this index holds a document for among the candidates the
	// subject, time range, criteria and patterns of opts select.
	ExistingIdentifiers(ctx context.Context, identifiers [][]byte, opts IndexSearchOpts) (map[string]struct{}, error)
	EnableExternalSegments() (index.ExternalSegmentStreamer, error)
	Stats() (dataCount int64, dataSizeBytes int64)
}

// TSDB allows listing and getting shard details.
type TSDB[T TSTable, O any] interface {
	io.Closer
	CreateSegmentIfNotExist(ts time.Time) (Segment[T, O], error)
	// SelectSegments returns the segments overlapping timeRange. reopenClosed=true
	// (query) reopens closed segments and marks them accessed; false (read-only
	// stats) returns them without reopening or refreshing their idle timer. The
	// caller must DecRef every returned segment (a no-op for a closed one).
	SelectSegments(timeRange timestamp.TimeRange, reopenClosed bool) ([]Segment[T, O], error)
	// PeekSegments returns lightweight descriptors of the segments overlapping
	// timeRange WITHOUT opening (incRef-ing) any of them. It lets background
	// housekeeping inspect per-shard on-disk state cheaply and decide whether a
	// segment is worth reopening for real work, avoiding a reopen storm over cold
	// segments. The returned ShardPaths are on-disk directories; the caller reads
	// them read-only.
	PeekSegments(timeRange timestamp.TimeRange) []SegmentPeek
	// SegmentInterval returns the current segment interval rule.
	SegmentInterval() IntervalRule
	// ShardNum returns the current shard count for this database's stage.
	ShardNum() uint32
	Tick(ts int64)
	UpdateOptions(opts *commonv1.ResourceOpts)
	TakeFileSnapshot(dst string) (bool, error)
	GetExpiredSegmentsTimeRange() *timestamp.TimeRange
	DeleteExpiredSegments(segmentSuffixes []string) int64
	// PeekOldestSegmentEndTime returns the end time of the oldest segment.
	// Returns the zero time and false if no segments exist or retention gate cannot be acquired.
	PeekOldestSegmentEndTime() (time.Time, bool)
	// DeleteOldestSegment deletes exactly one oldest segment if it exists and meets safety rules.
	// Returns true if a segment was deleted, false otherwise.
	DeleteOldestSegment() (bool, error)
	// Drop closes the database and removes all data files from disk.
	Drop() error
}

// SegmentPeek describes a segment discoverable WITHOUT opening (incRef-ing) it — the
// segment's time range plus the on-disk paths of its existing shard directories.
// Background housekeeping (e.g. the trace finalize scanner) uses it to inspect
// per-shard on-disk state before deciding whether to reopen the segment.
type SegmentPeek struct {
	Start      time.Time
	End        time.Time
	ShardPaths []string
}

// Segment is a time range of data.
type Segment[T TSTable, O any] interface {
	DecRef()
	GetTimeRange() timestamp.TimeRange
	CreateTSTableIfNotExist(shardID common.ShardID) (T, error)
	Tables() ([]T, []Cache)
	TablesWithShardIDs() ([]T, []common.ShardID, []Cache)
	Lookup(ctx context.Context, series []*pbv1.Series) (pbv1.SeriesList, error)
	IndexDB() IndexDB
	// Location returns the on-disk directory of the segment.
	Location() string
	// SeriesIndexStats returns the series index document count and on-disk size.
	// It works without reopening a closed segment: an open segment is reported
	// from its live index, a closed one is read from disk read-only.
	SeriesIndexStats() (dataCount int64, dataSizeBytes int64)
}

// TSTable is time series table.
type TSTable interface {
	io.Closer
	Collect(Metrics)
	TakeFileSnapshot(dst string) (bool, error)
}

// TSTableCreator creates a TSTable.
type TSTableCreator[T TSTable, O any] func(fileSystem fs.FileSystem, root string, position common.Position,
	l *logger.Logger, timeRange timestamp.TimeRange, option O, metrics any) (T, error)

// TSTableCreatorWithLease is the ownership-aware constructor used by native
// index tables. The legacy creator remains supported for read-only/test tables.
type TSTableCreatorWithLease[T TSTable, O any] func(fileSystem fs.FileSystem, root string, position common.Position,
	l *logger.Logger, timeRange timestamp.TimeRange, option O, metrics any, lease RootLease) (T, error)

// RootLease is the database-owned writer capability passed to native index
// tables. Storage never acquires or closes it; the TSDB owns its lifetime.
type RootLease interface {
	Validate() error
	ValidatePath(string) error
}

// RootLeaseRevoker is implemented by leases backed by the TSDB lock. Storage
// revokes the capability after tables close and before releasing that lock.
type RootLeaseRevoker interface {
	Revoke() error
}

// RootLeaseFactory adapts the TSDB's already-held lock to a native lease
// without exposing lock implementation details to TSTable implementations.
type RootLeaseFactory func(lock fs.File, root string) (RootLease, error)

// Metrics is the interface of metrics.
type Metrics interface {
	// DeleteAll deletes all metrics.
	DeleteAll()
}

// IntervalUnit denotes the unit of a time point.
type IntervalUnit int

// Available IntervalUnits. HOUR and DAY are adequate for the APM scenario.
const (
	HOUR IntervalUnit = iota
	DAY
)

func (iu IntervalUnit) String() string {
	switch iu {
	case HOUR:
		return "hour"
	case DAY:
		return "day"
	}
	panic("invalid interval unit")
}

// Standard returns a standardized time based on the interval unit.
func (iu IntervalUnit) Standard(t time.Time) time.Time {
	switch iu {
	case HOUR:
		return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), 0, 0, 0, t.Location())
	case DAY:
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
	}
	panic("invalid interval unit")
}

// IntervalRule defines a length of two points in time.
type IntervalRule struct {
	Unit IntervalUnit
	Num  int
}

// NextTime returns the next time point based on the current time and interval rule.
func (ir IntervalRule) NextTime(current time.Time) time.Time {
	switch ir.Unit {
	case HOUR:
		return current.Add(time.Hour * time.Duration(ir.Num))
	case DAY:
		return current.AddDate(0, 0, ir.Num)
	}
	panic("invalid interval unit")
}

// Standard aligns t down to the nearest Num*Unit boundary on a grid anchored
// at 1970-01-01 in t.Location(). Boundaries always fall on local-day midnight
// (DAY) or local-hour boundaries (HOUR), so the result format/parses cleanly
// in t.Location() and Num=1 reduces to IntervalUnit.Standard's local alignment.
// The grid is per-timezone, so two nodes in different geographic timezones may
// produce different bucket starts for the same instant.
func (ir IntervalRule) Standard(t time.Time) time.Time {
	if ir.Num <= 0 {
		logger.Panicf("interval rule Num must be positive: %+v", ir)
	}
	if ir.Num == 1 {
		return ir.Unit.Standard(t)
	}
	epochLocal := time.Date(1970, 1, 1, 0, 0, 0, 0, t.Location())
	switch ir.Unit {
	case DAY:
		todayMidnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
		// +12 absorbs DST-affected days that are 23 or 25 absolute hours;
		// floorDiv handles pre-epoch (negative) inputs correctly.
		days := floorDiv(int64(todayMidnight.Sub(epochLocal).Hours()+12), 24)
		bucketIdx := floorDiv(days, int64(ir.Num))
		return time.Date(1970, 1, 1+int(bucketIdx)*ir.Num, 0, 0, 0, 0, t.Location())
	case HOUR:
		todayHour := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), 0, 0, 0, t.Location())
		hours := floorDiv(int64(todayHour.Sub(epochLocal)), int64(time.Hour))
		bucketIdx := floorDiv(hours, int64(ir.Num))
		return time.Date(1970, 1, 1, int(bucketIdx)*ir.Num, 0, 0, 0, t.Location())
	}
	panic("invalid interval unit")
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

func (ir IntervalRule) estimatedDuration() time.Duration {
	switch ir.Unit {
	case HOUR:
		return time.Hour * time.Duration(ir.Num)
	case DAY:
		return 24 * time.Hour * time.Duration(ir.Num)
	}
	panic("invalid interval unit")
}

// MustToIntervalRule converts a commonv1.IntervalRule to IntervalRule.
func MustToIntervalRule(ir *commonv1.IntervalRule) (result IntervalRule) {
	switch ir.Unit {
	case commonv1.IntervalRule_UNIT_DAY:
		result.Unit = DAY
	case commonv1.IntervalRule_UNIT_HOUR:
		result.Unit = HOUR
	default:
		logger.Panicf("unknown interval rule:%v", ir)
	}
	result.Num = int(ir.Num)
	return result
}
