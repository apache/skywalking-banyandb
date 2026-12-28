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

package trace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/apache/skywalking-banyandb/api/common"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	vtrace "github.com/apache/skywalking-banyandb/pkg/query/vectorized/trace"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// SpanStreamFixtureSpan is one span written by a SpanStreamFixture. Tag values are a string or an int64.
type SpanStreamFixtureSpan struct {
	Timestamp time.Time
	Tags      map[string]any
	TraceID   string
	SpanID    string
	Span      []byte
}

// SpanStreamFixture is a real one-shard trace storage for tests outside this package. Every AddPart call writes
// one part through the write path of the storage, and parts are never merged (OpenCompactingSpanStreamFixture merges them),
// so the blocks stay where they were written.
type SpanStreamFixture struct {
	tr      *trace
	tsdb    storage.TSDB[*tsTable, option]
	cleanup func()
}

// OpenSpanStreamFixture opens a day-sharded storage under root for the schema. The storage is closed by Close.
func OpenSpanStreamFixture(root string, schema *databasev1.Trace) (*SpanStreamFixture, error) {
	return openSpanStreamFixture(root, schema, newMergePolicy(3, 1, run.Bytes(1)))
}

// OpenCompactingSpanStreamFixture opens a storage like OpenSpanStreamFixture, but its parts are merged by the storage as soon
// as the merge policy of the tests finds enough of them. WaitForParts waits for the result.
func OpenCompactingSpanStreamFixture(root string, schema *databasev1.Trace) (*SpanStreamFixture, error) {
	return openSpanStreamFixture(root, schema, newDefaultMergePolicyForTesting())
}

func openSpanStreamFixture(root string, schema *databasev1.Trace, policy *mergePolicy) (*SpanStreamFixture, error) {
	opts := storage.TSDBOpts[*tsTable, option]{
		ShardNum:        1,
		Location:        filepath.Join(root, "tab"),
		TSTableCreator:  newTSTable,
		SegmentInterval: storage.IntervalRule{Unit: storage.DAY, Num: 1},
		TTL:             storage.IntervalRule{Unit: storage.DAY, Num: 365},
		RootLeaseFactory: func(lock fs.File, rootPath string) (storage.RootLease, error) {
			return native.NewFileRootLease(lock, rootPath)
		},
		Option: option{protector: protector.Nop{}, mergePolicy: policy},
	}
	if err := os.MkdirAll(opts.Location, storage.DirPerm); err != nil {
		return nil, err
	}
	ctx := common.SetPosition(
		context.WithValue(context.Background(), logger.ContextKey, logger.GetLogger("span-stream-fixture")),
		func(p common.Position) common.Position {
			p.Database = "span-stream-fixture"
			return p
		},
	)
	db, err := storage.OpenTSDB[*tsTable, option](ctx, opts, nil, schema.GetMetadata().GetGroup())
	if err != nil {
		return nil, err
	}
	tr := &trace{
		schema:     schema,
		l:          logger.GetLogger("span-stream-fixture"),
		pm:         protector.Nop{},
		vectorized: vtrace.VectorizedConfig{BatchSize: 10, QueryMemoryMiB: 100},
	}
	tr.tsdb.Store(db)
	tr.parseSpec()
	return &SpanStreamFixture{tr: tr, tsdb: db, cleanup: func() { db.Close() }}, nil
}

// Trace returns the trace backed by the fixture storage.
func (f *SpanStreamFixture) Trace() Trace { return f.tr }

// Close closes the storage.
func (f *SpanStreamFixture) Close() { f.cleanup() }

// AddPart writes the spans as one part, so each trace in them is one block. All spans must fall in one segment.
func (f *SpanStreamFixture) AddPart(spans []SpanStreamFixtureSpan) error {
	if len(spans) == 0 {
		return fmt.Errorf("a part needs spans")
	}
	types := make(map[string]pbv1.ValueType)
	for _, spec := range f.tr.schema.GetTags() {
		types[spec.GetName()] = pbv1.TagValueSpecToValueType(spec.GetType())
	}
	batch := &traces{}
	for i := range spans {
		span := &spans[i]
		// The storage keeps the tags of a block by position, so every span carries the same tags in schema order, and
		// a tag the span does not have is stored empty.
		row := make([]*tagValue, 0, len(f.tr.schema.GetTags()))
		for _, spec := range f.tr.schema.GetTags() {
			name := spec.GetName()
			if name == f.tr.schema.GetTraceIdTagName() || name == f.tr.schema.GetSpanIdTagName() || name == f.tr.schema.GetTimestampTagName() {
				continue
			}
			cell := &tagValue{tag: name, valueType: types[name]}
			switch v := span.Tags[name].(type) {
			case nil:
			case string:
				cell.value = []byte(v)
			case int64:
				cell.value = convert.Int64ToBytes(v)
			default:
				return fmt.Errorf("tag %s: unsupported fixture value %T", name, v)
			}
			row = append(row, cell)
		}
		batch.traceIDs = append(batch.traceIDs, span.TraceID)
		batch.timestamps = append(batch.timestamps, span.Timestamp.UnixNano())
		batch.tags = append(batch.tags, row)
		batch.spans = append(batch.spans, span.Span)
		batch.spanIDs = append(batch.spanIDs, span.SpanID)
	}
	seg, err := f.tsdb.CreateSegmentIfNotExist(spans[0].Timestamp)
	if err != nil {
		return err
	}
	defer seg.DecRef()
	tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
	if err != nil {
		return err
	}
	before := storedSpans(tst)
	tst.mustAddTraces(batch, nil)
	deadline := time.Now().Add(10 * time.Second)
	// The part counts as added once it is written to disk, so the flush is over when the caller reads the storage.
	for storedSpans(tst) < before+uint64(len(spans)) || !allPartsOnDisk(tst) {
		if time.Now().After(deadline) {
			return fmt.Errorf("the part was not introduced")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil
}

// WaitForParts waits until the storage holds exactly n parts, all of them written to disk, which is what compaction leaves.
func (f *SpanStreamFixture) WaitForParts(n int) error {
	seg, err := f.tsdb.CreateSegmentIfNotExist(time.Now())
	if err != nil {
		return err
	}
	seg.DecRef()
	deadline := time.Now().Add(30 * time.Second)
	var lastCount int
	var lastOnDisk bool
	for time.Now().Before(deadline) {
		segments, selectErr := f.tsdb.SelectSegments(timestamp.NewInclusiveTimeRange(time.Now().Add(-48*time.Hour), time.Now().Add(time.Hour)), true)
		if selectErr != nil {
			return selectErr
		}
		count, onDisk := 0, true
		for _, segment := range segments {
			tables, _ := segment.Tables()
			for _, tst := range tables {
				snp := tst.currentSnapshot()
				if snp == nil {
					continue
				}
				tableOnDisk := true
				for _, pw := range snp.parts {
					count++
					tableOnDisk = tableOnDisk && pw.mp == nil
				}
				snp.decRef()
				onDisk = onDisk && tableOnDisk
				if tableOnDisk && count > n {
					// A flush notification can land while parts are still in memory, so ask for another merge pass.
					_ = tst.triggerMerge()
				}
			}
			segment.DecRef()
		}
		lastCount, lastOnDisk = count, onDisk
		if count == n && onDisk {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("the storage did not settle on %d parts: it holds %d, all on disk: %v", n, lastCount, lastOnDisk)
}

// allPartsOnDisk reports whether the table holds no part that is only in memory.
func allPartsOnDisk(tst *tsTable) bool {
	s := tst.currentSnapshot()
	if s == nil {
		return true
	}
	defer s.decRef()
	for _, pw := range s.parts {
		if pw.mp != nil {
			return false
		}
	}
	return true
}

// storedSpans counts the spans of the parts of the table. A merge keeps the count, so it grows exactly when a part is introduced.
func storedSpans(tst *tsTable) uint64 {
	s := tst.currentSnapshot()
	if s == nil {
		return 0
	}
	defer s.decRef()
	var n uint64
	for _, pw := range s.parts {
		n += pw.p.partMetadata.TotalCount
	}
	return n
}

// SetSpanBlockReadHookForTest installs a function that every span stream calls before it decodes a block, with the number
// of blocks it decoded before. It returns the function that removes the hook. It is for tests.
func SetSpanBlockReadHookForTest(hook func(decodedBlocks int)) (restore func()) {
	spanBlockReadHook.Store(&hook)
	return func() { spanBlockReadHook.Store(nil) }
}
