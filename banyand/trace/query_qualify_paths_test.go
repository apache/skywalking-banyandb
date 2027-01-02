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
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/filter"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type countingReader struct {
	fs.Reader
	reads *int
}

func (r countingReader) Read(offset int64, buffer []byte) (int, error) {
	*r.reads++
	return r.Reader.Read(offset, buffer)
}

func durationColumn(value int64) *tagValue {
	return &tagValue{tag: "duration", valueType: pbv1.ValueTypeInt64, value: convert.Int64ToBytes(value)}
}

// A tag predicate the index resolves reads no block data, and a residual one reads no column its filter does not, whatever the
// query projects. The filter of the source is the one the plan of the query builds.
func TestQualificationReadsOnlyWhatThePredicateNeeds(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "span-0", tag: "error", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)

	data := &traces{}
	appendSpan(data, "big", "span-0", at, strTagColumn([]byte("error")), durationColumn(7))
	view := viewOf(data)
	defer view.decRef()
	reads := make(map[string]*int)
	watch := func(reader fs.Reader, name string) fs.Reader {
		reads[name] = new(int)
		return countingReader{Reader: reader, reads: reads[name]}
	}
	view.p.spans = watch(view.p.spans, "spans")
	for _, column := range []string{"strTag", "duration"} {
		view.p.tagMetadata[column] = watch(view.p.tagMetadata[column], column+" metadata")
		view.p.tags[column] = watch(view.p.tags[column], column+" values")
	}

	pull := func(t *testing.T, criteria *modelv1.Criteria, spanIDs []string) (bool, int) {
		t.Helper()
		_, options := existingQuery(t, fixture, criteria, orderedTimestampIndex, false, timeRange)
		// The query returns a column its predicate does not read.
		options.TagProjection = &model.TagProjection{Names: []string{"strTag", "duration"}}
		source, release := qualificationSource(context.Background(), t, fixture, options)
		pinned := source.snapshots
		// The source releases the snapshots it pinned, not the view of the test.
		defer func() {
			source.snapshots = pinned
			release()
		}()
		source.snapshots = []*snapshot{{parts: []*partWrapper{view}, ref: 1}}
		require.NotNil(t, source.qo.TagFilter, "the plan gives the index a tag filter")
		for _, count := range reads {
			*count = 0
		}
		decodes := countDecodes(t, nil)
		_, found, err := qualification(t, source, spanIDs, []string{"strTag"})(context.Background())
		require.NoError(t, err)
		return found, *decodes
	}

	for _, tc := range []struct {
		value string
		found bool
	}{{value: "error", found: true}, {value: "ok"}} {
		t.Run("index-resolved "+tc.value, func(t *testing.T) {
			found, decodes := pull(t, strTagIs(tc.value), nil)
			require.Equal(t, tc.found, found)
			require.Zero(t, decodes)
			for name, count := range reads {
				require.Zero(t, *count, "the index resolved the predicate, yet %s were read", name)
			}
		})
	}
	t.Run("residual", func(t *testing.T) {
		found, decodes := pull(t, both(spanIDIn("span-0"), strTagIs("error")), []string{"span-0"})
		require.True(t, found)
		require.Equal(t, 1, decodes)
		require.Positive(t, *reads["spans"])
		require.Positive(t, *reads["strTag metadata"])
		require.Positive(t, *reads["strTag values"])
		require.Zero(t, *reads["duration metadata"])
		require.Zero(t, *reads["duration values"])
	})
	requireReleased(t)
}

// conjunction matches a span whose string and duration tags are the wanted ones, by the names the values come under.
type conjunction struct {
	wantString   string
	wantDuration int64
}

func (m *conjunction) Match(tags []*modelv1.Tag) (bool, error) {
	values := make(map[string]*modelv1.TagValue, len(tags))
	for _, tag := range tags {
		values[tag.GetKey()] = tag.GetValue()
	}
	return values["strTag"].GetStr().GetValue() == m.wantString && values["duration"].GetInt().GetValue() == m.wantDuration, nil
}

func (m *conjunction) GetDecoder() model.TagValueDecoder { return mustDecodeTagValueAndArray }

// The two columns of a predicate are matched span by span, each under its own name, so terms that different spans satisfy do
// not make a trace qualify.
func TestQualificationMatchesBothColumnsOfOneSpan(t *testing.T) {
	open := qualificationView(t, func(at time.Time) *partWrapper {
		data := &traces{}
		appendSpan(data, "big", "a", at, strTagColumn([]byte("x")), durationColumn(1))
		appendSpan(data, "big", "b", at, strTagColumn([]byte("y")), durationColumn(2))
		return viewOf(data)
	})
	for _, tc := range []struct {
		name     string
		str      string
		duration int64
		found    bool
	}{
		{name: "the first span", str: "x", duration: 1, found: true},
		{name: "the second span", str: "y", duration: 2, found: true},
		{name: "a term of each", str: "x", duration: 2},
		{name: "the other terms of each", str: "y", duration: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, release := open(context.Background())
			defer release()
			source.qo.TagFilter = &conjunction{wantString: tc.str, wantDuration: tc.duration}
			// The source was opened without a filter, so the matcher sees the spans only. The names are not in the order the columns are stored in.
			_, found, err := qualification(t, source, []string{"a", "b"}, []string{"duration", "strTag"})(context.Background())
			require.NoError(t, err)
			require.Equal(t, tc.found, found)
		})
	}
}

// A refused reservation of a dictionary column ends the qualification with the refusal.
func TestQualificationReportsARefusedDictionary(t *testing.T) {
	const valueBytes = 12_345
	open := qualificationView(t, func(at time.Time) *partWrapper {
		data := &traces{}
		for row := range 10 {
			appendSpan(data, "big", fmt.Sprintf("span-%d", row), at, strTagColumn(bytes.Repeat([]byte("x"), valueBytes)))
		}
		return viewOf(data)
	})
	refusals := 0
	lease := &refusingLease{countingLease: countingLease{limit: 1 << 30}, refuse: func(size uint64) bool {
		// The dictionary holds the value once.
		if size != valueBytes {
			return false
		}
		refusals++
		return true
	}}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	_, found, err := qualification(t, source, []string{"span-0"}, []string{"strTag"})(ctx)
	require.ErrorContains(t, err, "refused")
	require.False(t, found)
	require.Equal(t, 1, refusals)
	require.Zero(t, lease.Used())
}

// A query canceled during the walk of the parts of a candidate, before any of its blocks is found, reads no further part.
func TestQualificationStopsAtAPartAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var second, third int
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	// withoutTheTrace has blocks of the traces around "big", and a filter that cannot tell that it has none of it.
	withoutTheTrace := func(onRead func()) *partWrapper {
		data := &traces{}
		appendSpan(data, "aaa", "a", at)
		appendSpan(data, "zzz", "z", at)
		wrapper := viewOf(data)
		bloom := filter.NewBloomFilter(16)
		bloom.Add([]byte("big"))
		wrapper.p.traceIDFilter.filter = bloom
		wrapper.p.primary = primaryReadWatcher{Reader: wrapper.p.primary, onRead: onRead}
		return wrapper
	}
	first := withoutTheTrace(func() {
		second++
		cancel()
	})
	defer first.decRef()
	last := withoutTheTrace(func() { third++ })
	defer last.decRef()
	last.p.partMetadata.ID = 1<<40 + 1

	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
	pinned := source.snapshots
	// The source releases the snapshots it pinned, not the view of the test.
	defer func() {
		source.snapshots = pinned
		release()
	}()
	source.snapshots = []*snapshot{{parts: []*partWrapper{first, last}, ref: 1}}
	_, found, err := qualification(t, source, []string{"a"}, nil)(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
	require.Equal(t, 1, second)
	require.Zero(t, third, "a part was read after the cancellation")
}

// A trace whose last row passed is forgotten while the pull is under way, whether it qualified or was rejected.
func TestQualificationForgetsFinishedTracesDuringThePull(t *testing.T) {
	const days, perDay, acceptedEvery = 3, 12, 6
	for _, desc := range []bool{false, true} {
		t.Run(fmt.Sprintf("desc=%t", desc), func(t *testing.T) {
			fixture := newOrderedFixture(t)
			defer fixture.cleanup()
			var spans []orderedSpan
			var requested, accepted []string
			for day := range days {
				for i := range perDay {
					trace := fmt.Sprintf("trace-%d-%02d", day, i)
					spans = append(spans, orderedSpan{
						traceID: trace, spanID: "span-" + trace, series: 1,
						at: fixture.boundary.Add(time.Duration(day)*24*time.Hour + time.Duration(i+1)*time.Minute),
					})
					if i%acceptedEvery == acceptedEvery/2 {
						requested, accepted = append(requested, "span-"+trace), append(accepted, trace)
					}
				}
			}
			if desc {
				slices.Reverse(accepted)
			}
			fixture.write(t, spans)
			timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(days*24*time.Hour-time.Second))
			requireReleased := fixture.settle(t, timeRange)
			source, release := openCandidateSource(context.Background(), t, fixture,
				orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, desc: desc}, 0, 1)
			defer release()
			// Every candidate has one block, which is decoded, so this observes the state at the rejected ones too.
			remembered := 0
			decodes := countDecodes(t, func() { remembered = max(remembered, len(source.seen.traces)) })
			next := qualification(t, source, requested, nil)
			for _, want := range accepted {
				selected, found, err := next(context.Background())
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, want, selected.id)
				// The traces follow each other, so only the last ones can still have a row to come.
				require.LessOrEqual(t, len(source.seen.traces), 2, "after trace %s", want)
			}
			_, found, err := next(context.Background())
			require.NoError(t, err)
			require.False(t, found)
			require.Equal(t, days*perDay, *decodes)
			require.LessOrEqual(t, remembered, 2, "finished traces are remembered while the pull is under way")
			release()
			requireReleased(t)
		})
	}
}
