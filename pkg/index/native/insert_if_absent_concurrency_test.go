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
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// whileSearching runs batch and calls interfere after each of its searches, before the batch looks at the root again. It
// returns the number of searches the batch made without holding o.mu.
func whileSearching(t *testing.T, owner *Owner, batch Batch, interfere func(round int)) (int, error) {
	t.Helper()
	rounds := 0
	var hook func()
	hook = func() {
		admissionSearchedHook = nil // interfere admits batches itself
		var wg sync.WaitGroup
		wg.Go(func() { // a failure in interfere must not end the goroutine of the batch, or the batch never lets go of the owner
			require.Eventually(t, func() bool { // the persistence in the background can hold it for a moment
				free := owner.mu.TryLock()
				if free {
					owner.mu.Unlock()
				}
				return free
			}, 10*time.Second, time.Millisecond, "an admission must not hold o.mu while it searches")
			interfere(rounds)
		})
		wg.Wait()
		admissionSearchedHook = hook
		rounds++
	}
	admissionSearchedHook = hook
	defer func() { admissionSearchedHook = nil }()
	err := owner.Batch(context.Background(), batch)
	require.Eventually(t, func() bool { // the maintenance in the background can be an active operation as well
		owner.mu.Lock()
		defer owner.mu.Unlock()
		return len(owner.admissionPins) == 0 && owner.activeOps == 0
	}, 10*time.Second, time.Millisecond)
	return rounds, err
}

// liveCopies returns the fields of every live copy of identifier.
func liveCopies(t *testing.T, owner *Owner, identifier string) []map[string]string {
	t.Helper()
	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	var copies []map[string]string
	for _, current := range view.root.segments {
		document, live, lookupErr := current.(*memorySegment).Lookup(context.Background(), []byte(identifier))
		require.NoError(t, lookupErr)
		if live {
			fields := make(map[string]string)
			for _, field := range document.Fields {
				fields[field.Name] = string(field.Value)
			}
			copies = append(copies, fields)
		}
	}
	return copies
}

func persistDocument(t *testing.T, owner *Owner, identifier string) {
	t.Helper()
	persisted := make(chan error, 1)
	require.NoError(t, owner.Batch(context.Background(), Batch{
		Documents: []Document{{Identifier: []byte(identifier)}}, PersistentCallback: func(callbackErr error) { persisted <- callbackErr },
	}))
	require.NoError(t, <-persisted)
}

func TestOwnerInsertIfAbsentSeesWhatIsPublishedWhileItSearches(t *testing.T) {
	document := func(identifier string, fields ...Field) Document {
		return Document{Identifier: []byte(identifier), Fields: fields}
	}
	upsert := func(t *testing.T, owner *Owner, documents ...Document) {
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: documents}))
	}
	insert := func(t *testing.T, owner *Owner, documents ...Document) {
		require.NoError(t, owner.Batch(context.Background(), Batch{Mode: BatchInsertIfAbsent, Documents: documents}))
	}
	remove := func(t *testing.T, owner *Owner, identifier string) {
		require.NoError(t, owner.Batch(context.Background(), Batch{Deletes: [][]byte{[]byte(identifier)}}))
	}
	merge := func(t *testing.T, owner *Owner) {
		require.NoError(t, owner.forceMergeAll(context.Background()))
	}
	ours := map[string]string{"status": "ours", "region": "us"}
	other := map[string]string{"status": "other", "region": "us"}
	old := map[string]string{"status": "old", "region": "us"}
	for _, test := range []struct {
		before    func(t *testing.T, owner *Owner)
		interfere func(t *testing.T, owner *Owner)
		want      map[string]string
		name      string
		rounds    int
	}{
		{
			name: "absent, inserted by another writer",
			interfere: func(t *testing.T, owner *Owner) {
				insert(t, owner, document("a", statusField("other"), regionField("us")))
			},
			want: other, rounds: 2,
		},
		{
			name:      "absent, inserted by another writer with fewer fields",
			interfere: func(t *testing.T, owner *Owner) { insert(t, owner, document("a", statusField("other"))) },
			want:      ours, rounds: 2,
		},
		{
			name: "absent, inserted by another writer and merged",
			interfere: func(t *testing.T, owner *Owner) {
				insert(t, owner, document("a", statusField("other"), regionField("us")))
				merge(t, owner)
			},
			want: other, rounds: 2,
		},
		{
			name: "absent, inserted by another writer and deleted",
			interfere: func(t *testing.T, owner *Owner) {
				insert(t, owner, document("a", statusField("other"), regionField("us")))
				remove(t, owner, "a")
			},
			want: ours, rounds: 2,
		},
		{
			name:   "absent, other segments merged",
			before: func(t *testing.T, owner *Owner) { insert(t, owner, document("x")); insert(t, owner, document("y")) },
			interfere: func(t *testing.T, owner *Owner) {
				merge(t, owner)
			},
			want: ours, rounds: 1,
		},
		{
			name:      "absent, another identifier inserted",
			interfere: func(t *testing.T, owner *Owner) { insert(t, owner, document("x")) },
			want:      ours, rounds: 1,
		},
		{
			name: "present, untouched",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old"), regionField("us")))
			},
			interfere: func(*testing.T, *Owner) {},
			want:      old, rounds: 1,
		},
		{
			name: "present, another identifier replaced",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old"), regionField("us")), document("x"))
			},
			interfere: func(t *testing.T, owner *Owner) { upsert(t, owner, document("x")) },
			want:      old, rounds: 1,
		},
		{
			name: "present, deleted",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old"), regionField("us")))
			},
			interfere: func(t *testing.T, owner *Owner) { remove(t, owner, "a") },
			want:      ours, rounds: 2,
		},
		{
			name: "present, replaced with fewer fields",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old"), regionField("us")))
			},
			interfere: func(t *testing.T, owner *Owner) { upsert(t, owner, document("a", statusField("other"))) },
			want:      ours, rounds: 2,
		},
		{
			name: "present, replaced with the same fields",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old"), regionField("us")))
			},
			interfere: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("other"), regionField("us")))
			},
			want: other, rounds: 2,
		},
		{
			name: "present, merged",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old"), regionField("us")))
				upsert(t, owner, document("x"))
			},
			interfere: merge,
			want:      old, rounds: 2,
		},
		{
			name: "present, root reset",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old"), regionField("us")))
			},
			interfere: func(t *testing.T, owner *Owner) { require.NoError(t, owner.Reset()) },
			want:      ours, rounds: 2,
		},
		{
			name:   "outdated, replaced by another writer",
			before: func(t *testing.T, owner *Owner) { upsert(t, owner, document("a", statusField("old"))) },
			interfere: func(t *testing.T, owner *Owner) {
				insert(t, owner, document("a", statusField("other"), regionField("us")))
			},
			want: other, rounds: 2,
		},
		{
			name:      "outdated, deleted",
			before:    func(t *testing.T, owner *Owner) { upsert(t, owner, document("a", statusField("old"))) },
			interfere: func(t *testing.T, owner *Owner) { remove(t, owner, "a") },
			want:      ours, rounds: 1,
		},
		{
			name: "outdated, merged",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old")))
				upsert(t, owner, document("x"))
			},
			interfere: merge,
			want:      ours, rounds: 1,
		},
		{
			name: "outdated, merged with a document that has the missing field",
			before: func(t *testing.T, owner *Owner) {
				upsert(t, owner, document("a", statusField("old")))
				upsert(t, owner, document("x", regionField("us")))
			},
			interfere: merge,
			want:      ours, rounds: 1,
		},
	} {
		for _, cacheBytes := range []int{0, 1 << 20} {
			t.Run(fmt.Sprintf("%s, cache of %d bytes", test.name, cacheBytes), func(t *testing.T) {
				owner, err := NewOwner(OwnerOptions{Lease: testLease{}, PresenceCacheBytes: cacheBytes})
				require.NoError(t, err)
				defer func() { require.NoError(t, owner.Close()) }()
				if test.before != nil {
					test.before(t, owner)
				}
				batch := Batch{Mode: BatchInsertIfAbsent, Documents: []Document{
					document("a", statusField("ours"), regionField("us")),
					document("b", statusField("ours")),
				}}
				rounds, err := whileSearching(t, owner, batch, func(round int) {
					if round == 0 {
						test.interfere(t, owner)
					}
				})
				require.NoError(t, err)
				require.Equal(t, []map[string]string{test.want}, liveCopies(t, owner, "a"))
				require.Equal(t, []map[string]string{{"status": "ours"}}, liveCopies(t, owner, "b"))
				require.Equal(t, test.rounds, rounds, "searches")
				// What the batch left in the cache must be true as well.
				insert(t, owner, batch.Documents...)
				require.Equal(t, []map[string]string{test.want}, liveCopies(t, owner, "a"))
				require.Equal(t, []map[string]string{{"status": "ours"}}, liveCopies(t, owner, "b"))
			})
		}
	}
}

func TestOwnerInsertIfAbsentDeletesWhatTheBatchDeletes(t *testing.T) {
	owner := newTestOwner(t, nil)
	complete := []Field{statusField("old"), regionField("us")}
	for _, document := range []Document{ // each in its own segment, as the field names are compared with those of the segment
		{Identifier: []byte("covered"), Fields: complete}, {Identifier: []byte("outdated"), Fields: complete[:1]}, {Identifier: []byte("deleted")},
	} {
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: []Document{document}}))
	}
	batch := Batch{Mode: BatchInsertIfAbsent, Deletes: [][]byte{[]byte("deleted")}, Documents: []Document{{Identifier: []byte("covered"), Fields: complete}}}
	_, err := whileSearching(t, owner, batch, func(int) {})
	require.NoError(t, err)
	require.Empty(t, liveCopies(t, owner, "deleted"))
	require.Len(t, liveCopies(t, owner, "covered"), 1)

	require.NoError(t, owner.Batch(context.Background(), Batch{Documents: []Document{{Identifier: []byte("deleted")}}}))
	batch.Documents = []Document{{Identifier: []byte("outdated"), Fields: complete}}
	_, err = whileSearching(t, owner, batch, func(round int) {
		if round == 0 {
			require.NoError(t, owner.forceMergeAll(context.Background()))
		}
	})
	require.NoError(t, err)
	require.Empty(t, liveCopies(t, owner, "deleted"))
	require.Equal(t, []map[string]string{{"status": "old", "region": "us"}}, liveCopies(t, owner, "outdated"))
}

func TestOwnerInsertIfAbsentSeesAnExternalSegmentReceivedWhileItSearches(t *testing.T) {
	owner := newTestOwnerAtPath(t)
	payload := externalDuplicatePayload(t)
	rounds, err := whileSearching(t, owner, Batch{
		Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte("doc-1")}},
	}, func(round int) {
		if round == 0 {
			receiveExternalSegment(t, owner, payload)
		}
	})
	require.NoError(t, err)
	require.Equal(t, 2, rounds)
	require.Len(t, liveCopies(t, owner, "doc-1"), 1)
}

func TestOwnerInsertIfAbsentEndsWhileOthersKeepPublishing(t *testing.T) {
	owner := newTestOwner(t, nil)
	rounds, err := whileSearching(t, owner, Batch{
		Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte("a")}},
	}, func(round int) {
		// A merge of a segment published since has to be searched again.
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: []Document{{Identifier: fmt.Appendf(nil, "x-%d", round)}}}))
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: []Document{{Identifier: fmt.Appendf(nil, "y-%d", round)}}}))
		require.NoError(t, owner.forceMergeAll(context.Background()))
	})
	require.NoError(t, err)
	require.Equal(t, maxUnlockedAdmissionRounds, rounds)
	require.Len(t, liveCopies(t, owner, "a"), 1)
}

func TestOwnerInsertIfAbsentStopsWhenCanceledOrClosedWhileItSearches(t *testing.T) {
	batch := Batch{Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte("a")}}}
	t.Run("canceled", func(t *testing.T) {
		owner := newTestOwner(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		admissionSearchedHook = cancel
		defer func() { admissionSearchedHook = nil }()
		require.ErrorIs(t, owner.Batch(ctx, batch), context.Canceled)
		require.Empty(t, liveCopies(t, owner, "a"))
	})
	t.Run("closed", func(t *testing.T) {
		owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Path: t.TempDir()})
		require.NoError(t, err)
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: []Document{{Identifier: []byte("x")}}}))
		closed := make(chan error, 1)
		var closing sync.WaitGroup
		admissionSearchedHook = func() {
			closing.Go(func() { closed <- owner.Close() })
			require.Eventually(t, func() bool {
				owner.mu.Lock()
				defer owner.mu.Unlock()
				return owner.closing
			}, 10*time.Second, time.Millisecond)
			select {
			case <-closed:
				t.Error("Close must wait for the admission to leave its segments")
			case <-time.After(50 * time.Millisecond):
			}
		}
		defer func() { admissionSearchedHook = nil }()
		require.ErrorIs(t, owner.Batch(context.Background(), batch), ErrOwnerClosed)
		require.NoError(t, <-closed)
	})
}

func TestOwnerGarbageCollectionKeepsWhatAnAdmissionSearches(t *testing.T) {
	path := t.TempDir()
	owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Path: path, CompactionThreshold: 1000})
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	files := func() []string {
		segments, globErr := filepath.Glob(filepath.Join(path, "*.seg"))
		require.NoError(t, globErr)
		return segments
	}
	collect := func() {
		require.Eventually(t, func() bool {
			collectErr := owner.CollectGarbage(context.Background())
			if !errors.Is(collectErr, ErrPersistenceBusy) {
				require.NoError(t, collectErr)
				return true
			}
			return false
		}, 10*time.Second, time.Millisecond)
	}
	persistDocument(t, owner, "x")
	persistDocument(t, owner, "y")
	var searched []string
	_, err = whileSearching(t, owner, Batch{Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte("x")}}}, func(round int) {
		if round != 0 {
			return
		}
		searched = files()
		require.Len(t, searched, 2)
		collect() // the admission holds the current root
		require.NoError(t, owner.forceMergeAll(context.Background()))
		persistDocument(t, owner, "z")
		collect() // the admission holds an older root
		for _, file := range searched {
			_, statErr := os.Stat(file)
			require.NoError(t, statErr, "an admission is searching this segment")
		}
	})
	require.NoError(t, err)
	// Nothing is written or read any more: the end of the search has to have the files collected.
	require.Eventually(t, func() bool {
		for _, file := range searched {
			if _, statErr := os.Stat(file); !errors.Is(statErr, os.ErrNotExist) {
				return false
			}
		}
		return true
	}, 10*time.Second, 5*time.Millisecond)
	require.Len(t, liveCopies(t, owner, "x"), 1)
}

// TestOwnerGarbageCollectionRunsAfterWhatHeldItBack ends a search while the root is held, as a running persistence, merge or
// snapshot holds it: the collection requested then cannot run.
func TestOwnerGarbageCollectionRunsAfterWhatHeldItBack(t *testing.T) {
	for _, test := range []struct {
		end  func(t *testing.T, owner *Owner)
		name string
	}{
		{name: "persistence", end: func(t *testing.T, owner *Owner) {
			owner.mu.Lock()
			owner.activeOps--
			owner.mu.Unlock()
			persistDocument(t, owner, "w")
		}},
		{name: "merge or snapshot", end: func(_ *testing.T, owner *Owner) { owner.endOperation() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := t.TempDir()
			owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Path: path, CompactionThreshold: 1000})
			require.NoError(t, err)
			defer func() { require.NoError(t, owner.Close()) }()
			persistDocument(t, owner, "x")
			persistDocument(t, owner, "y")
			searched, err := filepath.Glob(filepath.Join(path, "*.seg"))
			require.NoError(t, err)
			require.Len(t, searched, 2)
			collected := func() bool {
				for _, file := range searched {
					if _, statErr := os.Stat(file); !errors.Is(statErr, os.ErrNotExist) {
						return false
					}
				}
				return true
			}
			var held *publishedRoot
			admissionSearchedHook = func() {
				admissionSearchedHook = nil
				require.NoError(t, owner.forceMergeAll(context.Background()))
				persistDocument(t, owner, "z")
				require.Eventually(t, func() bool {
					collectErr := owner.CollectGarbage(context.Background())
					owner.mu.Lock()
					defer owner.mu.Unlock()
					if collectErr != nil || !owner.keptForAdmissions || owner.collecting || len(owner.maintenanceGCWake) != 0 {
						return false
					}
					held = owner.root
					held.refs.Add(1)
					owner.activeOps++
					return true
				}, 10*time.Second, time.Millisecond)
			}
			defer func() { admissionSearchedHook = nil }()
			require.NoError(t, owner.Batch(context.Background(), Batch{Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte("x")}}}))
			require.NotNil(t, held)
			require.Never(t, collected, 100*time.Millisecond, 10*time.Millisecond)
			held.release()
			test.end(t, owner)
			require.Eventually(t, collected, 10*time.Second, 5*time.Millisecond)
		})
	}
}

// TestOwnerInsertIfAbsentWaitsUntilPresentDocumentsAreDurable inserts a document again while the batch that published it is
// still being persisted.
func TestOwnerInsertIfAbsentWaitsUntilPresentDocumentsAreDurable(t *testing.T) {
	diskFull := errors.New("disk full")
	for _, test := range []struct {
		persistErr error
		closing    bool
	}{{}, {persistErr: diskFull}, {closing: true}, {persistErr: diskFull, closing: true}} {
		persistErr := test.persistErr
		t.Run(fmt.Sprintf("persistence returns %v, closing %t", persistErr, test.closing), func(t *testing.T) {
			entered, release := make(chan struct{}, 1), make(chan struct{})
			owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Persist: func(context.Context, *ReadView) error {
				entered <- struct{}{}
				<-release
				return persistErr
			}})
			require.NoError(t, err)
			insert := func() chan error {
				persisted := make(chan error, 1)
				require.NoError(t, owner.Batch(context.Background(), Batch{
					Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte("a")}},
					PersistentCallback: func(callbackErr error) { persisted <- callbackErr },
				}))
				return persisted
			}
			first := insert()
			<-entered
			second := insert()
			select {
			case <-second:
				t.Fatal("the document is not durable yet")
			case <-time.After(50 * time.Millisecond):
			}
			var wg sync.WaitGroup
			if test.closing {
				wg.Go(func() { _ = owner.Close() })
				require.Eventually(t, func() bool {
					owner.mu.Lock()
					defer owner.mu.Unlock()
					return owner.closing
				}, 10*time.Second, time.Millisecond)
			}
			close(release)
			for _, persisted := range []chan error{first, second} {
				select {
				case callbackErr := <-persisted:
					require.ErrorIs(t, callbackErr, persistErr)
				case <-time.After(10 * time.Second):
					t.Fatal("the callback was never called")
				}
			}
			if persistErr == nil && !test.closing {
				require.NoError(t, <-insert(), "a durable document needs no persistence")
			}
			wg.Wait()
			_ = owner.Close()
		})
	}
}

// TestOwnerInsertIfAbsentWaitsForNoLaterPersistence inserts a document again while the batch that published it is still being
// persisted, and publishes another document before that ends.
func TestOwnerInsertIfAbsentWaitsForNoLaterPersistence(t *testing.T) {
	diskFull := errors.New("disk full")
	entered, results := make(chan struct{}, 2), make(chan error, 2)
	owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Persist: func(context.Context, *ReadView) error {
		entered <- struct{}{}
		return <-results
	}})
	require.NoError(t, err)
	defer func() {
		close(results) // Close waits for the persistence
		_ = owner.Close()
	}()
	insert := func(identifier string) chan error {
		persisted := make(chan error, 1)
		require.NoError(t, owner.Batch(context.Background(), Batch{
			Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte(identifier)}},
			PersistentCallback: func(callbackErr error) { persisted <- callbackErr },
		}))
		return persisted
	}
	first := insert("a")
	<-entered
	second, other := insert("a"), insert("b")
	results <- nil
	<-entered // the persistence of b is running
	for _, persisted := range []chan error{first, second} {
		select {
		case callbackErr := <-persisted:
			require.NoError(t, callbackErr)
		case <-time.After(time.Second):
			t.Error("a is durable, whatever becomes of b")
		}
	}
	require.Empty(t, other, "b is not durable yet")
	results <- diskFull
	require.ErrorIs(t, <-other, diskFull)
}

// TestOwnerInsertIfAbsentWaitsOnlyForWhatItFound inserts a document again while the persistence of another one is running,
// which then fails.
func TestOwnerInsertIfAbsentWaitsOnlyForWhatItFound(t *testing.T) {
	diskFull := errors.New("disk full")
	for _, test := range []struct {
		name       string
		cacheBytes int
		durable    bool
	}{
		{name: "durable, found in the cache", durable: true, cacheBytes: 4 << 10},
		{name: "durable, found by a search", durable: true},
		{name: "being persisted, found in the cache", cacheBytes: 4 << 10},
		{name: "being persisted, found by a search"},
	} {
		t.Run(test.name, func(t *testing.T) {
			entered, results := make(chan struct{}, 2), make(chan error, 2)
			owner, err := NewOwner(OwnerOptions{Lease: testLease{}, PresenceCacheBytes: test.cacheBytes, Persist: func(context.Context, *ReadView) error {
				entered <- struct{}{}
				return <-results
			}})
			require.NoError(t, err)
			defer func() {
				close(results) // Close waits for the persistence
				_ = owner.Close()
			}()
			insert := func(identifier string) chan error {
				persisted := make(chan error, 1)
				require.NoError(t, owner.Batch(context.Background(), Batch{
					Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte(identifier)}},
					PersistentCallback: func(callbackErr error) { persisted <- callbackErr },
				}))
				return persisted
			}
			first := insert("a")
			<-entered
			if test.durable {
				results <- nil
				require.NoError(t, <-first)
			}
			other := insert("b")
			again := insert("a")
			if !test.durable {
				require.Never(t, func() bool { return len(again) > 0 }, 50*time.Millisecond, 10*time.Millisecond, "a is not durable yet")
				results <- nil
			}
			<-entered // the persistence of b is running
			select {
			case callbackErr := <-again:
				require.NoError(t, callbackErr)
			case <-time.After(5 * time.Second):
				t.Error("a is durable, whatever becomes of b")
			}
			require.Empty(t, other, "b is not durable yet")
			results <- diskFull
			require.ErrorIs(t, <-other, diskFull)
		})
	}
}

// TestOwnerInsertIfAbsentKeepsTwoCopiesApart has a durable copy and a newer one that is not durable, each with other fields. A
// batch finds the newer copy, then the presence cache knows the durable one, then it knows none. The durability of the one must
// not be taken for that of the other.
func TestOwnerInsertIfAbsentKeepsTwoCopiesApart(t *testing.T) {
	options := OwnerOptions{
		Lease: testLease{}, Path: t.TempDir(), PersistInterval: time.Hour, PresenceCacheBytes: 4 << 10, CompactionThreshold: -1,
	}
	document := func(field string) []Document {
		return []Document{{Identifier: []byte("a"), Fields: []Field{{Name: field, Value: []byte("1"), Store: true, Index: true}}}}
	}
	owner, err := NewOwner(options)
	require.NoError(t, err)
	require.NoError(t, owner.Batch(context.Background(), Batch{Documents: document("durable")}))
	require.NoError(t, owner.Close())
	owner, err = NewOwner(options)
	require.NoError(t, err)
	defer func() { _ = owner.Close() }()
	persistDocument(t, owner, "other") // the next persistence is an hour away
	require.NoError(t, owner.Batch(context.Background(), Batch{Mode: BatchInsertOnly, Documents: document("new")}))

	rounds, err := whileSearching(t, owner, Batch{
		Mode: BatchInsertIfAbsent, Documents: []Document{{Identifier: []byte("a")}, {Identifier: []byte("b")}},
	}, func(round int) {
		if round == 0 {
			documents := append(document("durable"), Document{Identifier: []byte("b")})
			require.NoError(t, owner.Batch(context.Background(), Batch{Mode: BatchInsertIfAbsent, Documents: documents}))
			return
		}
		owner.presenceCache.reset()
	})
	require.NoError(t, err)
	require.Equal(t, 2, rounds)

	persisted := make(chan error, 1)
	require.NoError(t, owner.Batch(context.Background(), Batch{
		Mode: BatchInsertIfAbsent, Documents: document("new"), PersistentCallback: func(callbackErr error) { persisted <- callbackErr },
	}))
	require.Never(t, func() bool { return len(persisted) > 0 }, 50*time.Millisecond, 10*time.Millisecond, "the copy with this field is not durable yet")
}

func TestOwnerInsertIfAbsentKeepsOneCopyUnderConcurrentChanges(t *testing.T) {
	owner, err := NewOwner(OwnerOptions{
		Lease: testLease{}, Path: t.TempDir(), PersistInterval: 5 * time.Millisecond, PresenceCacheBytes: 4 << 10, CompactionThreshold: 4,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()
	persistDocument(t, owner, "first") // garbage collection needs a snapshot
	const identifiers = 200
	kept := func(n int) string { return fmt.Sprintf("kept-%d", n) }
	deleted := func(n int) string { return fmt.Sprintf("deleted-%d", n) }
	deadline := time.Now().Add(3 * time.Second)
	var written [identifiers]atomic.Bool
	var wg sync.WaitGroup
	for writer := range 8 {
		wg.Go(func() {
			random := rand.New(rand.NewSource(int64(writer))) //nolint:gosec // reproducible test data
			for time.Now().Before(deadline) {
				batch := Batch{Mode: BatchInsertIfAbsent}
				var numbers []int
				for range 1 + random.Intn(10) {
					number := random.Intn(identifiers)
					numbers = append(numbers, number)
					fields := []Field{statusField("v")}
					if random.Intn(2) == 0 {
						fields = append(fields, regionField("us"))
					}
					batch.Documents = append(batch.Documents, Document{Identifier: []byte(kept(number)), Fields: fields},
						Document{Identifier: []byte(deleted(number)), Fields: fields})
				}
				if batchErr := owner.Batch(context.Background(), batch); batchErr != nil {
					t.Error(batchErr)
					return
				}
				for _, number := range numbers {
					written[number].Store(true)
				}
			}
		})
	}
	for changer := range 2 {
		wg.Go(func() {
			random := rand.New(rand.NewSource(int64(100 + changer))) //nolint:gosec // reproducible test data
			for time.Now().Before(deadline) {
				number := random.Intn(identifiers)
				batch := Batch{Deletes: [][]byte{[]byte(deleted(number))}}
				if changer == 0 {
					batch = Batch{Documents: []Document{{Identifier: []byte(kept(number)), Fields: []Field{statusField("v")}}}}
				}
				if batchErr := owner.Batch(context.Background(), batch); batchErr != nil {
					t.Error(batchErr)
					return
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
	wg.Go(func() {
		for time.Now().Before(deadline) {
			if mergeErr := owner.forceMergeAll(context.Background()); mergeErr != nil && !errors.Is(mergeErr, ErrStaleCompaction) &&
				!errors.Is(mergeErr, ErrPersistenceBusy) {
				t.Error(mergeErr)
				return
			}
			if collectErr := owner.CollectGarbage(context.Background()); collectErr != nil && !errors.Is(collectErr, ErrPersistenceBusy) {
				t.Error(collectErr)
				return
			}
			time.Sleep(3 * time.Millisecond)
		}
	})
	for !t.Failed() && time.Now().Before(deadline) {
		view, acquireErr := owner.Acquire(context.Background())
		require.NoError(t, acquireErr)
		for number := range identifiers {
			for _, identifier := range []string{kept(number), deleted(number)} {
				copies := 0
				for _, current := range view.root.segments {
					live, liveErr := current.(*memorySegment).hasLivePosting([]byte(identifier))
					require.NoError(t, liveErr)
					if live {
						copies++
					}
				}
				require.LessOrEqual(t, copies, 1, identifier)
			}
		}
		require.NoError(t, view.Close())
		time.Sleep(10 * time.Millisecond)
	}
	wg.Wait()
	for number := range written {
		if written[number].Load() {
			require.Len(t, liveCopies(t, owner, kept(number)), 1, kept(number))
		}
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	require.Empty(t, owner.admissionPins)
}
