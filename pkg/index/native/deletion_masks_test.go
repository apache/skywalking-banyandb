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

package native

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/index/internal/nativeice"
)

func statusDocuments(value string, from, to int) []Document {
	documents := make([]Document, 0, to-from)
	for n := from; n < to; n++ {
		documents = append(documents, Document{Identifier: fmt.Appendf(nil, "doc-%d", n), Fields: []Field{statusField(value)}})
	}
	return documents
}

// requireStatuses checks that doc-0, doc-1 and so on have these values, each in one live document.
func requireStatuses(t *testing.T, view *ReadView, values []string) {
	t.Helper()
	live := map[string]int{}
	for n, value := range values {
		document, found, err := view.Lookup(context.Background(), fmt.Appendf(nil, "doc-%d", n))
		require.NoError(t, err)
		require.True(t, found, "doc-%d", n)
		require.Equal(t, value, string(document.Fields[0].Value), "doc-%d", n)
		live[value]++
	}
	for value, count := range live {
		result, err := view.MatchTerms(context.Background(), MatchRequest{Field: "status", Term: []byte(value)})
		require.NoError(t, err)
		require.Len(t, result.Identifiers, count, "live documents with the value %s", value)
	}
}

func TestDeletionMasksCopyASegmentOnce(t *testing.T) {
	documents := statusDocuments("stored", 0, 4)
	documents = append(documents, documents[1]) // one identifier in two documents, as BatchInsertOnly can store it
	published, err := newMemorySegment(documents, 1, false)
	require.NoError(t, err)
	handle := published.(*memorySegment).handle
	remove := func(masks deletionMasks, segments []rootSegment, identifier string) bool {
		changed, deleteErr := masks.delete(segments, 0, []byte(identifier))
		require.NoError(t, deleteErr)
		return changed
	}

	published.retain() // the reference of the root that is being built
	next, masks := []rootSegment{published}, make(deletionMasks)
	require.False(t, remove(masks, next, "unknown"))
	require.Same(t, published, next[0], "without a deletion, the segment is shared")
	require.True(t, remove(masks, next, "doc-0"))
	copied := next[0]
	require.NotSame(t, published, copied)
	require.True(t, remove(masks, next, "doc-1"))
	require.False(t, remove(masks, next, "doc-1"), "it is deleted already")
	require.Same(t, copied, next[0], "later deletions of the batch must not copy the set again")
	require.Len(t, copied.(*memorySegment).deleted, 3)
	require.Empty(t, published.(*memorySegment).deleted, "the published segment must not change")

	copied.retain()
	later := []rootSegment{copied}
	require.True(t, remove(make(deletionMasks), later, "doc-2"))
	require.NotSame(t, copied, later[0], "another batch must not change what this one published")
	require.Len(t, copied.(*memorySegment).deleted, 3)
	require.Len(t, later[0].(*memorySegment).deleted, 4)
	require.EqualValues(t, 3, handle.refs.Load(), "one reference for each of the three segments")
}

// copyCountingSegment counts how often a set of deleted documents is copied.
type copyCountingSegment struct {
	rootSegment
	copies *int
}

func (s *copyCountingSegment) Delete(identifier []byte, own bool) (rootSegment, bool, error) {
	updated, changed, err := s.rootSegment.Delete(identifier, own)
	if err != nil || updated == s.rootSegment {
		return s, changed, err
	}
	*s.copies++
	return &copyCountingSegment{rootSegment: updated, copies: s.copies}, changed, nil
}

// TestOwnerBatchCopiesASegmentOnce counts the copies instead of the time, so it doesn't depend on the machine.
func TestOwnerBatchCopiesASegmentOnce(t *testing.T) {
	owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Path: t.TempDir(), CompactionThreshold: -1})
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	const segments, documentsPerSegment = 2, 500
	for n := range segments {
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: statusDocuments("stored", n*documentsPerSegment, (n+1)*documentsPerSegment)}))
	}
	prepared, err := prepareBatch(Batch{Documents: statusDocuments("updated", 0, segments*documentsPerSegment)}, false)
	require.NoError(t, err)

	owner.mu.Lock()
	defer owner.mu.Unlock()
	published := owner.root
	defer func() { owner.root = published }()
	require.Len(t, published.segments, segments)
	copies := make([]int, segments)
	counting := &publishedRoot{generation: published.generation, nextNumber: published.nextNumber}
	for n, segment := range published.segments {
		counting.segments = append(counting.segments, &copyCountingSegment{rootSegment: segment, copies: &copies[n]})
	}
	owner.root = counting
	next, err := owner.publishBatchLocked(prepared)
	require.NoError(t, err)
	defer next.release()
	require.Equal(t, []int{1, 1}, copies, "a batch must copy the deleted documents of a segment once, not once per replaced document")
	for _, segment := range next.segments[:segments] {
		require.Len(t, segment.(*copyCountingSegment).rootSegment.(*memorySegment).deleted, documentsPerSegment)
	}
}

func TestOwnerUpdatesLeavePinnedViewsUnchanged(t *testing.T) {
	owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Path: t.TempDir(), CompactionThreshold: -1})
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	const stored = 100
	values := make([]string, stored)
	type pinned struct {
		view   *ReadView
		values []string
	}
	var views []pinned
	// The third update and the fourth both delete some documents of the segment that the second one published.
	for _, update := range []struct {
		value    string
		from, to int
	}{{"first", 0, stored}, {"second", 0, stored}, {"third", 20, 40}, {"fourth", 30, 60}} {
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: statusDocuments(update.value, update.from, update.to)}))
		for n := update.from; n < update.to; n++ {
			values[n] = update.value
		}
		view, acquireErr := owner.Acquire(context.Background())
		require.NoError(t, acquireErr)
		defer func() { require.NoError(t, view.Close()) }()
		views = append(views, pinned{view: view, values: slices.Clone(values)})
	}
	for _, pin := range views {
		requireStatuses(t, pin.view, pin.values)
	}
}

func TestOwnerExternalDedupMasksSeveralDuplicates(t *testing.T) {
	for _, test := range []struct {
		name     string
		expected []string
		dedup    ExternalDedupMode
	}{
		{name: "keep existing", dedup: ExternalDedupKeepExisting, expected: []string{"existing", "existing", "existing", "existing", "incoming", "incoming"}},
		{name: "prefer incoming", dedup: ExternalDedupPreferIncoming, expected: []string{"existing", "incoming", "incoming", "incoming", "incoming", "incoming"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Path: t.TempDir(), ExternalDedup: test.dedup})
			require.NoError(t, err)
			defer func() { require.NoError(t, owner.Close()) }()
			require.NoError(t, owner.Batch(context.Background(), Batch{Documents: statusDocuments("existing", 0, 4)}))
			before, err := owner.Acquire(context.Background())
			require.NoError(t, err)
			defer func() { require.NoError(t, before.Close()) }()
			var generation nativeice.Generation
			for _, document := range statusDocuments("incoming", 1, 6) {
				generation.Documents = append(generation.Documents, nativeice.EncodeDocument{
					Identifier: document.Identifier, Fields: []nativeice.EncodeField{{Name: "status", Value: []byte("incoming"), Store: true, Index: true}},
				})
			}
			payload, err := nativeice.EncodeSegment(generation)
			require.NoError(t, err)
			receiveExternalSegment(t, owner, payload)

			after, err := owner.Acquire(context.Background())
			require.NoError(t, err)
			defer func() { require.NoError(t, after.Close()) }()
			requireStatuses(t, after, test.expected)
			requireStatuses(t, before, []string{"existing", "existing", "existing", "existing"})
		})
	}
}
