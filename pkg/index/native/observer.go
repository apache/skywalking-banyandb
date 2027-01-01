// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. Apache Software
// Foundation (ASF) licenses this file to you under the Apache License, Version
// 2.0 (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package native

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"time"
)

// OwnerState is the state an owner holds right now. It is reported to
// OwnerMetrics as the signed change since the previous report, so owners that
// share one metric label set (the shards of a segment) add up without a
// collector, and an owner that closes takes its own share back out.
type OwnerState struct {
	// Documents is the live document count and SnapshotBytes the payload size
	// of the segments in the published root. Neither is a disk or heap size.
	Documents     int64
	SnapshotBytes int64
	// HeapSegments are published segments served from an in-heap payload
	// (admitted, not yet promoted to a file). FileSegments are served from a
	// file, including a merge output staged before its manifest is written.
	HeapSegments int64
	FileSegments int64
	// PendingGenerations counts published root generations that are not yet
	// durable: admitted, not persisted.
	PendingGenerations int64
	// DiskBytes and DiskFiles measure the owner directory: segments, manifests
	// and obsolete files not yet collected. They are re-measured when the
	// directory changes (open, persistence, garbage collection), never on read.
	DiskBytes int64
	DiskFiles int64
	// PresenceEntries, PresenceBytes and PresenceMaxBytes describe the
	// InsertIfAbsent presence cache; all zero when it is disabled.
	PresenceEntries  int64
	PresenceBytes    int64
	PresenceMaxBytes int64
}

func (s OwnerState) minus(previous OwnerState) OwnerState {
	return OwnerState{
		Documents:          s.Documents - previous.Documents,
		SnapshotBytes:      s.SnapshotBytes - previous.SnapshotBytes,
		HeapSegments:       s.HeapSegments - previous.HeapSegments,
		FileSegments:       s.FileSegments - previous.FileSegments,
		PendingGenerations: s.PendingGenerations - previous.PendingGenerations,
		DiskBytes:          s.DiskBytes - previous.DiskBytes,
		DiskFiles:          s.DiskFiles - previous.DiskFiles,
		PresenceEntries:    s.PresenceEntries - previous.PresenceEntries,
		PresenceBytes:      s.PresenceBytes - previous.PresenceBytes,
		PresenceMaxBytes:   s.PresenceMaxBytes - previous.PresenceMaxBytes,
	}
}

// OwnerMetrics receives the owner's lifecycle events, each at the moment it
// happens, on the goroutine that causes it; there is no collector. Methods may
// be called with owner locks held, so implementations must be cheap, must not
// block, and must be safe for concurrent use. A nil OwnerMetrics is valid and
// drops everything, so OwnerOptions.Metrics is optional (the same contract as
// TimeMetrics).
type OwnerMetrics interface {
	// Admitted records one published Batch: the documents it added and its
	// explicit delete identifiers. Documents InsertIfAbsent skipped because
	// they are already live are not included, and a batch that adds and deletes
	// nothing is not reported. Admitted is not durable; see Persisted.
	Admitted(documents, deletes int)
	// Refused records one write the owner did not admit or could not make
	// durable: a refused Batch or external segment, or the persistence fault
	// itself (once). It counts attempts, not lost rows. A write that lost a
	// race with Close, or whose caller gave up, is not reported.
	Refused()
	// ViewAcquired and ViewReleased bracket one read view.
	ViewAcquired()
	ViewReleased()
	// MergeStarted opens one merge; exactly one of MergeFinished,
	// MergeFailed and MergeAborted (stale root, cancellation, close) closes it.
	MergeStarted()
	MergeFinished(elapsed time.Duration)
	MergeFailed()
	MergeAborted()
	// Persisted records one completed durable flush of the published root.
	Persisted(elapsed time.Duration)
	// PresenceLookup records one presence-cache lookup, PresenceStored one
	// stored entry and PresenceEvicted entries dropped to stay in the bound.
	PresenceLookup(hit bool)
	PresenceStored()
	PresenceEvicted(entries int)
	// StateChanged adds a signed change to the owner's share of the state.
	StateChanged(delta OwnerState)
	// Closed is the owner's last report: its share is already removed. It is
	// also the only report of an owner that failed to open.
	Closed()
}

// metricsState is the owner-side bookkeeping behind StateChanged.
type metricsState struct {
	reported OwnerState
	diskMu   sync.Mutex
}

// stateLocked computes the state derived from the published root. o.mu held.
func (o *Owner) stateLocked() OwnerState {
	var state OwnerState
	if o.root == nil {
		return state
	}
	for _, current := range o.root.segments {
		segment, ok := current.(*memorySegment)
		if !ok {
			continue
		}
		state.Documents += int64(segment.handle.count) - int64(len(segment.deleted))
		state.SnapshotBytes += int64(segment.handle.size)
		if segment.handle.payload != nil {
			state.HeapSegments++
		} else {
			state.FileSegments++
		}
	}
	if durable := o.durable.Load(); o.root.generation > durable {
		state.PendingGenerations = int64(o.root.generation - durable)
	}
	return state
}

// syncStateLocked reports the change of the root-derived state since the last
// report. It runs at every root publication, so it is O(segments) per
// transition and costs nothing when no OwnerMetrics is configured. o.mu held.
func (o *Owner) syncStateLocked() {
	metrics := o.options.Metrics
	if metrics == nil {
		return
	}
	current := o.stateLocked()
	o.mstate.syncRootPart(metrics, current)
}

// syncRootPart sends the root-derived fields of current as a delta, leaving the
// disk and cache fields, which other transitions own, untouched.
func (m *metricsState) syncRootPart(metrics OwnerMetrics, current OwnerState) {
	m.diskMu.Lock()
	defer m.diskMu.Unlock()
	current.DiskBytes, current.DiskFiles = m.reported.DiskBytes, m.reported.DiskFiles
	current.PresenceEntries, current.PresenceBytes, current.PresenceMaxBytes = m.reported.PresenceEntries, m.reported.PresenceBytes, m.reported.PresenceMaxBytes
	delta := current.minus(m.reported)
	m.reported = current
	if delta != (OwnerState{}) {
		metrics.StateChanged(delta)
	}
}

// syncState is syncStateLocked for callers that do not hold o.mu.
func (o *Owner) syncState() {
	if o.options.Metrics == nil {
		return
	}
	o.mu.Lock()
	o.syncStateLocked()
	o.mu.Unlock()
}

// refreshDisk re-measures the owner directory and reports the change. It is
// called when the directory changed, so the scan is paid by the persistence or
// maintenance goroutine, never by a read or a metrics scrape.
func (o *Owner) refreshDisk() {
	metrics := o.options.Metrics
	if metrics == nil || o.options.Path == "" {
		return
	}
	entries, err := fileSystem.ReadDirLimit(o.options.Path, 0)
	if err != nil {
		return
	}
	var bytes, files int64
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		info, statErr := fileSystem.Lstat(filepath.Join(o.options.Path, entry.Name()))
		if statErr != nil {
			continue
		}
		bytes += info.Size()
		files++
	}
	o.mstate.diskMu.Lock()
	defer o.mstate.diskMu.Unlock()
	delta := OwnerState{DiskBytes: bytes - o.mstate.reported.DiskBytes, DiskFiles: files - o.mstate.reported.DiskFiles}
	o.mstate.reported.DiskBytes, o.mstate.reported.DiskFiles = bytes, files
	if delta != (OwnerState{}) {
		metrics.StateChanged(delta)
	}
}

// releaseMetricsState takes the owner's whole share back out of the metrics.
// Called once when the owner closes.
func (o *Owner) releaseMetricsState() {
	metrics := o.options.Metrics
	if metrics == nil {
		return
	}
	o.mstate.diskMu.Lock()
	defer o.mstate.diskMu.Unlock()
	if o.mstate.reported != (OwnerState{}) {
		metrics.StateChanged(OwnerState{}.minus(o.mstate.reported))
		o.mstate.reported = OwnerState{}
	}
	metrics.Closed()
}

// reportPresence reports a change of the presence cache's footprint.
func (o *Owner) reportPresence(entries, bytes, maxBytes int64) {
	metrics := o.options.Metrics
	if metrics == nil || (entries == 0 && bytes == 0 && maxBytes == 0) {
		return
	}
	o.mstate.diskMu.Lock()
	defer o.mstate.diskMu.Unlock()
	o.mstate.reported.PresenceEntries += entries
	o.mstate.reported.PresenceBytes += bytes
	o.mstate.reported.PresenceMaxBytes += maxBytes
	metrics.StateChanged(OwnerState{PresenceEntries: entries, PresenceBytes: bytes, PresenceMaxBytes: maxBytes})
}

// recordRefusal reports a write that was not admitted. A write that lost a
// race with Close, or whose caller gave up, is not an index failure.
func (o *Owner) recordRefusal(err error) {
	if o.options.Metrics == nil || err == nil {
		return
	}
	if errors.Is(err, ErrOwnerClosed) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	o.options.Metrics.Refused()
}

// compact runs one planned merge and reports its outcome. A merge that planned
// nothing is not reported. A merge that lost a race (stale root), was canceled
// or met a closing owner is aborted, not failed.
func (o *Owner) compact(ctx context.Context, plan func([]mergeCandidate) []mergeTask) error {
	metrics := o.options.Metrics
	if metrics == nil {
		return o.compactTask(ctx, plan, func() {})
	}
	var started time.Time
	began := false
	err := o.compactTask(ctx, plan, func() {
		began = true
		started = time.Now()
		metrics.MergeStarted()
	})
	if !began {
		return err
	}
	switch {
	case err == nil:
		metrics.MergeFinished(time.Since(started))
	case errors.Is(err, ErrStaleCompaction), errors.Is(err, ErrOwnerClosed),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		metrics.MergeAborted()
	default:
		metrics.MergeFailed()
	}
	return err
}
