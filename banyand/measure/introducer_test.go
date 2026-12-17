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
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

type blockingSnapshotFS struct {
	fs.FileSystem
	started     chan struct{}
	release     chan struct{}
	startedOnce sync.Once
	releaseOnce sync.Once
}

func (b *blockingSnapshotFS) WriteAtomic(buffer []byte, name string, permission fs.Mode) (int, error) {
	if filepath.Ext(name) == snapshotSuffix {
		b.startedOnce.Do(func() { close(b.started) })
		<-b.release
	}
	return b.FileSystem.WriteAtomic(buffer, name, permission)
}

func (b *blockingSnapshotFS) unblock() {
	b.releaseOnce.Do(func() { close(b.release) })
}

func openTestFilePart(t *testing.T, localFS fs.FileSystem, root string, partID uint64) *partWrapper {
	t.Helper()
	buildAndFlushMeasureMemPart(t, localFS, dpsTS1, partPath(root, partID))
	p := mustOpenFilePart(partID, root, localFS)
	p.partMetadata.ID = partID
	return newPartWrapper(nil, p)
}

func TestCurrentSnapshotNotBlockedByPersistSnapshot(t *testing.T) {
	const nextEpoch = uint64(2)

	cases := []struct {
		setup       func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, func(*tsTable, chan struct{}))
		name        string
		wantPartIDs []uint64
	}{
		{
			name: "introducePart_fileBacked",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, func(*tsTable, chan struct{})) {
				initial := openTestFilePart(t, localFS, root, 1)
				incoming := openTestFilePart(t, localFS, root, 2)
				return initial, func(tst *tsTable, applied chan struct{}) {
					tst.introducePart(&introduction{part: incoming, applied: applied}, nextEpoch)
				}
			},
			wantPartIDs: []uint64{1, 2},
		},
		{
			name: "introduceFlushed",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, func(*tsTable, chan struct{})) {
				mp := generateMemPart()
				mp.mustInitFromDataPoints(dpsTS1)
				mp.partMetadata.ID = 1
				initial := newPartWrapper(mp, openMemPart(mp))
				flushed := openTestFilePart(t, localFS, root, 1)
				return initial, func(tst *tsTable, applied chan struct{}) {
					tst.introduceFlushed(&flusherIntroduction{
						flushed: map[uint64]*partWrapper{1: flushed},
						applied: applied,
					}, nextEpoch)
				}
			},
			wantPartIDs: []uint64{1},
		},
		{
			name: "introduceMerged",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, func(*tsTable, chan struct{})) {
				initial := openTestFilePart(t, localFS, root, 1)
				merged := openTestFilePart(t, localFS, root, 2)
				return initial, func(tst *tsTable, applied chan struct{}) {
					tst.introduceMerged(&mergerIntroduction{
						merged:  map[uint64]struct{}{1: {}},
						newPart: merged,
						applied: applied,
						creator: snapshotCreatorMerger,
					}, nextEpoch)
				}
			},
			wantPartIDs: []uint64{2},
		},
		{
			name: "introduceSync",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, func(*tsTable, chan struct{})) {
				initial := openTestFilePart(t, localFS, root, 1)
				return initial, func(tst *tsTable, applied chan struct{}) {
					tst.introduceSync(&syncIntroduction{
						synced:  map[uint64]struct{}{1: {}},
						applied: applied,
					}, nextEpoch)
				}
			},
			wantPartIDs: []uint64{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			localFS := fs.NewLocalFileSystem()
			bfs := &blockingSnapshotFS{
				FileSystem: localFS,
				started:    make(chan struct{}),
				release:    make(chan struct{}),
			}

			initialPW, runIntro := tc.setup(t, localFS, root)

			tst := &tsTable{
				fileSystem: bfs,
				root:       root,
				l:          logger.GetLogger("test-introducer"),
				snapshot:   &snapshot{epoch: 1, ref: 1, parts: []*partWrapper{initialPW}},
			}
			tst.gc.init(tst)

			applied := make(chan struct{})
			introDone := make(chan struct{})
			go func() {
				defer close(introDone)
				runIntro(tst, applied)
			}()

			snapCh := make(chan *snapshot, 1)
			readerDone := make(chan struct{})
			readerStarted := false
			defer func() {
				bfs.unblock()
				<-introDone
				if readerStarted {
					<-readerDone
					select {
					case s := <-snapCh:
						if s != nil {
							s.decRef()
						}
					default:
					}
				}
				require.NoError(t, tst.Close())
			}()

			select {
			case <-bfs.started:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for persistSnapshot to begin WriteAtomic")
			}

			readerStarted = true
			go func() {
				defer close(readerDone)
				snapCh <- tst.currentSnapshot()
			}()

			var gotSnap *snapshot
			select {
			case gotSnap = <-snapCh:
			case <-time.After(time.Second):
				t.Fatal("currentSnapshot blocked while persistSnapshot was writing to disk")
			}
			require.NotNil(t, gotSnap)
			require.Equal(t, nextEpoch, gotSnap.epoch)
			require.Len(t, gotSnap.parts, len(tc.wantPartIDs))
			var gotIDs []uint64
			for _, pw := range gotSnap.parts {
				gotIDs = append(gotIDs, pw.ID())
				require.Nil(t, pw.mp)
			}
			require.ElementsMatch(t, tc.wantPartIDs, gotIDs)
			gotSnap.decRef()

			select {
			case <-applied:
				t.Fatal("applied channel closed before persistSnapshot finished")
			default:
			}

			bfs.unblock()

			select {
			case <-applied:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for applied channel to close")
			}
			select {
			case <-introDone:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for introduction to finish")
			}

			persistedIDs, err := tst.readSnapshot(nextEpoch)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.wantPartIDs, persistedIDs)
		})
	}
}
