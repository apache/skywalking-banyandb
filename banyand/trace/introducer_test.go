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
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

type snapshotPersistFS struct {
	fs.FileSystem
	writeErr       error
	started        chan struct{}
	release        chan struct{}
	startedOnce    sync.Once
	releaseOnce    sync.Once
	writeBeforeErr bool
}

func (f *snapshotPersistFS) WriteAtomic(buffer []byte, name string, permission fs.Mode) (int, error) {
	if filepath.Ext(name) == snapshotSuffix {
		if f.started != nil {
			f.startedOnce.Do(func() { close(f.started) })
			<-f.release
		}
		if f.writeErr != nil {
			if f.writeBeforeErr {
				_, _ = f.FileSystem.WriteAtomic(buffer, name, permission)
			}
			return 0, f.writeErr
		}
	}
	return f.FileSystem.WriteAtomic(buffer, name, permission)
}

func (f *snapshotPersistFS) unblock() {
	f.releaseOnce.Do(func() { close(f.release) })
}

func traceSnapshotPartIDs(s *snapshot) []uint64 {
	ids := make([]uint64, 0, len(s.parts))
	for _, pw := range s.parts {
		ids = append(ids, pw.ID())
	}
	return ids
}

const testSIDXName = "idx"

func createTestSIDXWithPart(t *testing.T, localFS fs.FileSystem, root string) (sidx.SIDX, string) {
	t.Helper()
	sidxDir := filepath.Join(root, sidxDirName, testSIDXName)
	opts, err := sidx.NewOptions(sidxDir, protector.Nop{})
	require.NoError(t, err)
	idx, err := sidx.NewSIDX(localFS, opts)
	require.NoError(t, err)

	mp, err := idx.ConvertToMemPart([]sidx.WriteRequest{{SeriesID: 1, Key: 100, Data: []byte("trace-sidx")}}, 0, nil, nil)
	require.NoError(t, err)
	idx.IntroduceMemPart(1, mp)
	flushed, err := idx.Flush(nil, map[uint64]struct{}{1: {}})
	require.NoError(t, err)
	idx.IntroduceFlushed(flushed)
	flushed.Release()
	return idx, sidxDir
}

func TestCurrentSnapshotNotBlockedByPersistSnapshot(t *testing.T) {
	const (
		initialEpoch = uint64(1)
		nextEpoch    = uint64(2)
	)

	cases := []struct {
		setup           func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, map[string]sidx.SIDX, func(*tsTable, chan struct{}))
		name            string
		wantPartIDs     []uint64
		wantSidxPartIDs []uint64
	}{
		{
			name: "introducePart_fileBacked",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, map[string]sidx.SIDX, func(*tsTable, chan struct{})) {
				initial := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 1, tsTS1))
				incoming := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 2, tsTS1))
				return initial, make(map[string]sidx.SIDX), func(tst *tsTable, applied chan struct{}) {
					tst.introducePart(&introduction{part: incoming, applied: applied}, nextEpoch)
				}
			},
			wantPartIDs: []uint64{1, 2},
		},
		{
			name: "introduceFlushed",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, map[string]sidx.SIDX, func(*tsTable, chan struct{})) {
				mp := generateMemPart()
				mp.mustInitFromTraces(tsTS1)
				mp.partMetadata.ID = 1
				initial := newPartWrapper(mp, openMemPart(mp))
				flushed := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 1, tsTS1))
				return initial, make(map[string]sidx.SIDX), func(tst *tsTable, applied chan struct{}) {
					tst.introduceFlushed(&flusherIntroduction{
						flushed: map[uint64]*partWrapper{1: flushed},
						applied: applied,
					}, nextEpoch)
				}
			},
			wantPartIDs: []uint64{1},
		},
		{
			name: "introduceFlushedForSync",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, map[string]sidx.SIDX, func(*tsTable, chan struct{})) {
				mp := generateMemPart()
				mp.mustInitFromTraces(tsTS1)
				mp.partMetadata.ID = 1
				initial := newPartWrapper(mp, openMemPart(mp))
				flushed := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 1, tsTS1))
				return initial, make(map[string]sidx.SIDX), func(tst *tsTable, applied chan struct{}) {
					tst.introduceFlushedForSync(&flusherIntroduction{
						flushed: map[uint64]*partWrapper{1: flushed},
						applied: applied,
					}, nextEpoch)
				}
			},
			wantPartIDs: []uint64{1},
		},
		{
			name: "introduceMerged_withSIDX",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, map[string]sidx.SIDX, func(*tsTable, chan struct{})) {
				initial := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 1, tsTS1))
				merged := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 2, tsTS1))
				idx, _ := createTestSIDXWithPart(t, localFS, root)
				sidxMerge, err := idx.Merge(nil, map[uint64]struct{}{1: {}}, 2, nil)
				require.NoError(t, err)
				return initial, map[string]sidx.SIDX{testSIDXName: idx}, func(tst *tsTable, applied chan struct{}) {
					defer sidxMerge.Release()
					tst.introduceMerged(&mergerIntroduction{
						merged:               map[uint64]struct{}{1: {}},
						newPart:              merged,
						sidxMergerIntroduced: map[string]*sidx.MergerIntroduction{testSIDXName: sidxMerge},
						applied:              applied,
						creator:              snapshotCreatorMerger,
					}, nextEpoch)
				}
			},
			wantPartIDs:     []uint64{2},
			wantSidxPartIDs: []uint64{2},
		},
		{
			name: "introduceSync_withSIDX",
			setup: func(t *testing.T, localFS fs.FileSystem, root string) (*partWrapper, map[string]sidx.SIDX, func(*tsTable, chan struct{})) {
				initial := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 1, tsTS1))
				idx, _ := createTestSIDXWithPart(t, localFS, root)
				return initial, map[string]sidx.SIDX{testSIDXName: idx}, func(tst *tsTable, applied chan struct{}) {
					tst.introduceSync(&syncIntroduction{
						synced:  map[uint64]struct{}{1: {}},
						applied: applied,
					}, nextEpoch)
				}
			},
			wantPartIDs:     []uint64{},
			wantSidxPartIDs: []uint64{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			localFS := fs.NewLocalFileSystem()
			pfs := &snapshotPersistFS{
				FileSystem: localFS,
				started:    make(chan struct{}),
				release:    make(chan struct{}),
			}

			initialPW, sidxMap, runIntro := tc.setup(t, localFS, root)

			tst := &tsTable{
				fileSystem: pfs,
				root:       root,
				l:          logger.GetLogger("test-trace-introducer"),
				sidxMap:    sidxMap,
				snapshot:   &snapshot{epoch: initialEpoch, ref: 1, parts: []*partWrapper{initialPW}},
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
				pfs.unblock()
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
			case <-pfs.started:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for persistSnapshot to begin WriteAtomic")
			}

			readerStarted = true
			go func() {
				defer close(readerDone)
				snapCh <- tst.currentSnapshot()
			}()

			var duringWrite *snapshot
			select {
			case duringWrite = <-snapCh:
			case <-time.After(time.Second):
				t.Fatal("currentSnapshot blocked while persistSnapshot was writing to disk")
			}
			require.NotNil(t, duringWrite)
			require.Equal(t, initialEpoch, duringWrite.epoch, "readers must see the previous durable snapshot while persistence is in flight")
			require.Equal(t, []uint64{1}, traceSnapshotPartIDs(duringWrite))
			duringWrite.decRef()

			if idx, ok := sidxMap[testSIDXName]; ok {
				sidxParts := idx.PartPaths(map[uint64]struct{}{1: {}, 2: {}})
				require.Contains(t, sidxParts, uint64(1), "sidx must retain previous snapshot while manifest write is in flight")
				require.NotContains(t, sidxParts, uint64(2), "sidx must not publish candidate before manifest write completes")
			}

			select {
			case <-applied:
				t.Fatal("applied channel closed before persistSnapshot finished")
			default:
			}

			pfs.unblock()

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

			afterWrite := tst.currentSnapshot()
			require.NotNil(t, afterWrite)
			require.Equal(t, nextEpoch, afterWrite.epoch)
			require.ElementsMatch(t, tc.wantPartIDs, traceSnapshotPartIDs(afterWrite))
			for _, pw := range afterWrite.parts {
				require.Nil(t, pw.mp)
			}
			afterWrite.decRef()

			if idx, ok := sidxMap[testSIDXName]; ok {
				sidxParts := idx.PartPaths(map[uint64]struct{}{1: {}, 2: {}})
				gotSidxIDs := make([]uint64, 0, len(sidxParts))
				for id := range sidxParts {
					gotSidxIDs = append(gotSidxIDs, id)
				}
				require.ElementsMatch(t, tc.wantSidxPartIDs, gotSidxIDs)
			}

			persistedIDs, err := tst.readSnapshot(nextEpoch)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.wantPartIDs, persistedIDs)
		})
	}
}

func TestIntroducePersistFailureAndRecoveryWithSIDX(t *testing.T) {
	failureCases := []struct {
		name           string
		writeErr       string
		wantEpoch      uint64
		wantKeptID     uint64
		wantRemovedID  uint64
		writeBeforeErr bool
	}{
		{
			name:          "fail_before_write_preserves_core_and_sidx_old_parts",
			writeErr:      "simulated pre-rename write failure",
			wantEpoch:     1,
			wantKeptID:    1,
			wantRemovedID: 2,
		},
		{
			name:           "fail_after_rename_preserves_core_and_sidx_candidates",
			writeErr:       "simulated post-rename dir sync failure",
			writeBeforeErr: true,
			wantEpoch:      2,
			wantKeptID:     2,
			wantRemovedID:  1,
		},
	}

	for _, tc := range failureCases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			localFS := fs.NewLocalFileSystem()
			initialPW := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 1, tsTS1))
			mergedPW := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 2, tsTS1))
			idx, sidxDir := createTestSIDXWithPart(t, localFS, root)
			sidxMerge, err := idx.Merge(nil, map[uint64]struct{}{1: {}}, 2, nil)
			require.NoError(t, err)
			defer sidxMerge.Release()

			pfs := &snapshotPersistFS{FileSystem: localFS}
			tst := &tsTable{
				fileSystem: pfs,
				root:       root,
				l:          logger.GetLogger("test-trace-failure"),
				sidxMap:    map[string]sidx.SIDX{testSIDXName: idx},
				snapshot:   &snapshot{epoch: 1, ref: 1, parts: []*partWrapper{initialPW}},
			}
			tst.gc.init(tst)
			tst.persistSnapshot(tst.snapshot)

			pfs.writeErr = errors.New(tc.writeErr)
			pfs.writeBeforeErr = tc.writeBeforeErr
			require.Panics(t, func() {
				tst.introduceMerged(&mergerIntroduction{
					merged:               map[uint64]struct{}{1: {}},
					newPart:              mergedPW,
					sidxMergerIntroduced: map[string]*sidx.MergerIntroduction{testSIDXName: sidxMerge},
					creator:              snapshotCreatorMerger,
				}, 2)
			})

			cur := tst.currentSnapshot()
			require.NotNil(t, cur)
			require.Equal(t, uint64(1), cur.epoch)
			require.Equal(t, []uint64{1}, traceSnapshotPartIDs(cur))
			require.False(t, initialPW.removable.Load())
			require.False(t, mergedPW.removable.Load())
			cur.decRef()
			require.Contains(t, idx.PartPaths(map[uint64]struct{}{1: {}, 2: {}}), uint64(1))
			require.NotContains(t, idx.PartPaths(map[uint64]struct{}{1: {}, 2: {}}), uint64(2))
			require.NoError(t, tst.Close())

			reopened, epoch := initTSTable(localFS, root, common.Position{}, logger.GetLogger("test-reopen"), traceSnapshotOption(), nil)
			defer func() { require.NoError(t, reopened.Close()) }()
			require.Equal(t, tc.wantEpoch, epoch)
			rec := reopened.currentSnapshot()
			require.NotNil(t, rec)
			defer rec.decRef()
			require.Equal(t, []uint64{tc.wantKeptID}, traceSnapshotPartIDs(rec))

			reopenedIdx, ok := reopened.getSidx(testSIDXName)
			require.True(t, ok)
			require.Contains(t, reopenedIdx.PartPaths(map[uint64]struct{}{1: {}, 2: {}}), tc.wantKeptID)
			require.NotContains(t, reopenedIdx.PartPaths(map[uint64]struct{}{1: {}, 2: {}}), tc.wantRemovedID)
			_, statErr := os.Stat(partPath(root, tc.wantKeptID))
			require.NoError(t, statErr)
			_, statErr = os.Stat(filepath.Join(sidxDir, partName(tc.wantKeptID)))
			require.NoError(t, statErr)
		})
	}

	t.Run("retained_readers_defer_core_and_sidx_deletion_until_released", func(t *testing.T) {
		root := t.TempDir()
		localFS := fs.NewLocalFileSystem()
		initialPW := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 1, tsTS1))
		mergedPW := newPartWrapper(nil, mustCreateFilePart(t, localFS, root, 2, tsTS1))
		idx, sidxDir := createTestSIDXWithPart(t, localFS, root)
		sidxMerge, err := idx.Merge(nil, map[uint64]struct{}{1: {}}, 2, nil)
		require.NoError(t, err)
		defer sidxMerge.Release()

		tst := &tsTable{
			fileSystem: localFS,
			root:       root,
			l:          logger.GetLogger("test-trace-retained"),
			sidxMap:    map[string]sidx.SIDX{testSIDXName: idx},
			snapshot:   &snapshot{epoch: 1, ref: 1, parts: []*partWrapper{initialPW}},
		}
		tst.gc.init(tst)
		defer func() { require.NoError(t, tst.Close()) }()
		tst.persistSnapshot(tst.snapshot)

		heldCore := tst.currentSnapshot()
		require.NotNil(t, heldCore)
		heldSidx := idx.CurrentSnapshot()
		require.NotNil(t, heldSidx)

		applied := make(chan struct{})
		tst.introduceMerged(&mergerIntroduction{
			merged:               map[uint64]struct{}{1: {}},
			newPart:              mergedPW,
			sidxMergerIntroduced: map[string]*sidx.MergerIntroduction{testSIDXName: sidxMerge},
			applied:              applied,
			creator:              snapshotCreatorMerger,
		}, 2)
		<-applied

		cur := tst.currentSnapshot()
		require.NotNil(t, cur)
		require.Equal(t, uint64(2), cur.epoch)
		require.Equal(t, []uint64{2}, traceSnapshotPartIDs(cur))
		cur.decRef()

		require.True(t, initialPW.removable.Load())
		_, statErr := os.Stat(partPath(root, 1))
		require.NoError(t, statErr, "old core part must remain on disk while retained reader holds old snapshot")
		_, statErr = os.Stat(filepath.Join(sidxDir, partName(1)))
		require.NoError(t, statErr, "old sidx part must remain on disk while retained reader holds old sidx snapshot")

		heldCore.decRef()
		heldSidx.DecRef()
		require.Eventually(t, func() bool {
			_, coreErr := os.Stat(partPath(root, 1))
			_, sidxErr := os.Stat(filepath.Join(sidxDir, partName(1)))
			return os.IsNotExist(coreErr) && os.IsNotExist(sidxErr)
		}, 5*time.Second, 10*time.Millisecond, "obsolete core and sidx parts must be deleted once readers release them")

		_, statErr = os.Stat(partPath(root, 2))
		require.NoError(t, statErr)
		_, statErr = os.Stat(filepath.Join(sidxDir, partName(2)))
		require.NoError(t, statErr)
	})
}
