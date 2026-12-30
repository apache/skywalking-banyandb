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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index/internal/nativeice"
)

// ErrExternalSegmentState reports an invalid receiver lifecycle transition.
var ErrExternalSegmentState = errors.New("native: invalid external segment state")

const externalStatusFailed = "failed"

// ExternalSegmentStreamer receives one complete immutable native ICE segment.
// Chunks are staged in a temporary file until CompleteSegment validates and
// atomically introduces the segment into the owner's next publication root.
type ExternalSegmentStreamer interface {
	StartSegment() error
	WriteChunk([]byte) error
	CompleteSegment() error
	Status() string
	BytesReceived() uint64
}

//nolint:govet // lifecycle fields are grouped by ownership and synchronization role.
type externalSegmentStreamer struct {
	owner      *Owner
	mu         sync.Mutex
	file       fs.File
	path       string
	bytes      uint64
	status     string
	started    bool
	completing bool
	done       chan struct{}
}

// EnableExternalSegments creates a native segment receiver. It does not
// publish a root until CompleteSegment succeeds.
func (o *Owner) EnableExternalSegments() (ExternalSegmentStreamer, error) {
	if o == nil || o.options.Path == "" || o.persistQ == nil {
		return nil, ErrPersistenceConfiguration
	}
	if err := o.validateLease(); err != nil {
		o.recordRefusal(err)
		return nil, fmt.Errorf("validate native root lease: %w", err)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.closing {
		return nil, ErrOwnerClosed
	}
	streamer := &externalSegmentStreamer{owner: o, status: "idle", done: make(chan struct{})}
	o.externalMu.Lock()
	o.external[streamer] = struct{}{}
	o.externalMu.Unlock()
	return streamer, nil
}

// recordRefusal reports a segment the owner did not take, once per segment: a
// failed chunk leaves the segment unusable, so the steps after it return
// ErrExternalSegmentState, which is also what a wrong call order returns.
func (s *externalSegmentStreamer) recordRefusal(err error) {
	if errors.Is(err, ErrExternalSegmentState) {
		return
	}
	s.owner.recordRefusal(err)
}

func (s *externalSegmentStreamer) StartSegment() error {
	err := s.startSegment()
	s.recordRefusal(err)
	return err
}

func (s *externalSegmentStreamer) startSegment() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.completing {
		return fmt.Errorf("start external segment: %w", ErrExternalSegmentState)
	}
	s.owner.mu.Lock()
	if s.owner.closed || s.owner.closing {
		s.owner.mu.Unlock()
		return ErrOwnerClosed
	}
	if err := s.owner.validateLease(); err != nil {
		s.owner.mu.Unlock()
		return fmt.Errorf("validate native root lease: %w", err)
	}
	if mkdirErr := fileSystem.MkdirAll(s.owner.options.Path, 0o750); mkdirErr != nil {
		s.owner.mu.Unlock()
		return fmt.Errorf("create native external staging directory: %w", mkdirErr)
	}
	stagedPath := filepath.Join(s.owner.options.Path, fmt.Sprintf("%s%d-%d", externalStagingPrefix, os.Getpid(), externalStagingSequence.Add(1)))
	file, createErr := fileSystem.CreateFile(stagedPath, 0o600)
	if createErr != nil {
		s.owner.mu.Unlock()
		return fmt.Errorf("stage external segment: %w", createErr)
	}
	s.file, s.path, s.bytes = file, stagedPath, 0
	s.done = make(chan struct{})
	s.started, s.status = true, "receiving"
	s.owner.externalMu.Lock()
	s.owner.external[s] = struct{}{}
	s.owner.externalMu.Unlock()
	s.owner.mu.Unlock()
	return nil
}

func (s *externalSegmentStreamer) WriteChunk(chunk []byte) error {
	err := s.writeChunk(chunk)
	s.recordRefusal(err)
	return err
}

func (s *externalSegmentStreamer) writeChunk(chunk []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started || s.completing || s.status != "receiving" || s.file == nil {
		return fmt.Errorf("write external segment: %w", ErrExternalSegmentState)
	}
	written, writeErr := s.file.Write(chunk)
	s.bytes += uint64(written)
	if writeErr != nil {
		s.status = externalStatusFailed
		return fmt.Errorf("write external segment: %w", writeErr)
	}
	if written != len(chunk) {
		s.status = externalStatusFailed
		return io.ErrShortWrite
	}
	return nil
}

func (s *externalSegmentStreamer) CompleteSegment() error {
	s.mu.Lock()
	if !s.started || s.completing || s.status != "receiving" || s.file == nil {
		s.mu.Unlock()
		return fmt.Errorf("complete external segment: %w", ErrExternalSegmentState)
	}
	s.completing = true
	file, stagedPath := s.file, s.path
	s.mu.Unlock()
	defer close(s.done)

	// Closing a written pkg/fs file fsyncs it before the descriptor is released.
	closeErr := file.Close()
	if closeErr == nil {
		closeErr = s.owner.introduceExternalSegment(context.Background(), stagedPath)
	}
	s.mu.Lock()
	s.file, s.path, s.started, s.completing = nil, "", false, false
	if closeErr != nil {
		s.status = externalStatusFailed
	} else {
		s.status = "complete"
	}
	s.mu.Unlock()
	if closeErr != nil {
		s.recordRefusal(closeErr)
		_ = fileSystem.DeleteFile(stagedPath)
		s.owner.removeExternalStreamer(s)
		return closeErr
	}
	s.owner.removeExternalStreamer(s)
	return nil
}

func (s *externalSegmentStreamer) abort() {
	s.mu.Lock()
	if s.completing {
		done := s.done
		s.mu.Unlock()
		<-done
		return
	}
	file, path := s.file, s.path
	s.file, s.path, s.started, s.completing, s.status = nil, "", false, false, externalStatusFailed
	s.mu.Unlock()
	if file != nil {
		_ = file.Close()
	}
	if path != "" {
		_ = fileSystem.DeleteFile(path)
	}
}

// externalStagingSequence names staged external segments uniquely within this
// process; the root lease keeps other processes out of the directory.
var externalStagingSequence atomic.Uint64

func (o *Owner) removeExternalStreamer(streamer *externalSegmentStreamer) {
	o.externalMu.Lock()
	delete(o.external, streamer)
	o.externalMu.Unlock()
}

func (o *Owner) abortExternalStreamers() {
	o.externalMu.Lock()
	streamers := make([]*externalSegmentStreamer, 0, len(o.external))
	for streamer := range o.external {
		streamers = append(streamers, streamer)
	}
	o.externalMu.Unlock()
	for _, streamer := range streamers {
		streamer.abort()
		o.removeExternalStreamer(streamer)
	}
}

func (s *externalSegmentStreamer) Status() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

func (s *externalSegmentStreamer) BytesReceived() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bytes
}

func (o *Owner) introduceExternalSegment(ctx context.Context, stagedPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	queue := o.persistQ
	if queue == nil || o.options.Path == "" {
		return ErrPersistenceConfiguration
	}
	segmentReader, openErr := nativeice.OpenSegmentFile(stagedPath)
	if openErr != nil {
		return fmt.Errorf("validate external native segment: %w", openErr)
	}
	identifiers := make([][]byte, 0)
	var visitErr error
	if o.options.ExternalDedup != ExternalDedupNone {
		visitErr = segmentReader.VisitTerms(ctx, identifierField, func(identifier []byte) bool {
			identifiers = append(identifiers, bytes.Clone(identifier))
			return true
		})
	}
	metadata := segmentReader.SnapshotMetadata()
	closeErr := segmentReader.Close()
	if visitErr != nil {
		return fmt.Errorf("enumerate external native identifiers: %w", visitErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close external native segment: %w", closeErr)
	}
	if len(metadata.Segments) != 1 {
		return fmt.Errorf("external native segment has invalid metadata: %w", ErrCorrupt)
	}
	segmentMetadata := metadata.Segments[0]

	// Opening the staged file (and, inside it, warming the identifier
	// filter) depends only on the file, so it runs before taking o.mu, the
	// same as a merge's compacted output and a batch's encoded segment: real
	// CPU work for a large payload must not stall every concurrent
	// admission and read view. The segment identifier is a placeholder (0)
	// until publish, assigned below under the lock once admission is known
	// to succeed, same as every other segment-construction path.
	external, segmentErr := newSegmentFromFile(stagedPath, segmentMetadata, 0)
	if segmentErr != nil {
		return fmt.Errorf("open external native segment: %w", segmentErr)
	}

	// Introduction does not exclude garbage collection, exactly as Batch does
	// not. Collection only deletes segment files below the highest segment
	// ID it saw when it started that neither the durable manifest nor the
	// root it pinned references. The ID assigned below is newer than any it
	// saw, and the staged file is not a "<id>.seg" name, so nothing this
	// introduces can be collected.
	o.mu.Lock()
	if o.closed || o.closing {
		o.mu.Unlock()
		external.release()
		return ErrOwnerClosed
	}
	if o.durabilityFault != nil {
		fault := o.durabilityFault
		o.mu.Unlock()
		external.release()
		return fault
	}
	if err := o.validateLease(); err != nil {
		o.mu.Unlock()
		external.release()
		return fmt.Errorf("validate native root lease: %w", err)
	}
	if o.root.generation == ^uint64(0) || o.nextSegmentID == ^uint64(0) {
		o.mu.Unlock()
		external.release()
		return fmt.Errorf("external native segment identifiers exhausted: %w", ErrInvalidDocument)
	}
	handle := external.(*memorySegment).handle
	handle.id, handle.publishedIn = o.nextSegmentID, o.root.generation+1
	next := &publishedRoot{generation: o.root.generation + 1, segments: append([]rootSegment(nil), o.root.segments...), nextNumber: o.root.nextNumber}
	next.refs.Store(1)
	for _, current := range next.segments {
		current.retain()
	}
	external, maskErr := o.maskExternalDuplicates(next.segments, external, identifiers)
	if maskErr != nil {
		releaseSegments(next.segments)
		external.release()
		o.mu.Unlock()
		return maskErr
	}
	next.segments = append(next.segments, external)
	next.nextNumber += external.Len()
	old := o.root
	o.root = next
	o.roots[next] = struct{}{}
	o.nextSegmentID++
	o.syncStateLocked()
	old.release()
	o.pruneRootsLocked()
	o.schedulePersistLocked(queue, nil, false)
	o.mu.Unlock()
	o.requestMaintenance()
	return nil
}

// maskExternalDuplicates applies OwnerOptions.ExternalDedup to one incoming
// external segment against the existing segments it is about to join. It
// returns the (possibly replaced) external segment the caller should append;
// existing is mutated in place for ExternalDedupPreferIncoming. It must run
// under o.mu: liveness checks consult o.admittedIdentifiers/admittedSegments
// through candidateSegmentIndicesLocked, never decoding a stored document.
//
// ExternalDedupNone leaves every segment untouched. ExternalDedupPreferIncoming
// masks the existing live copy of each incoming identifier, so the incoming
// document wins. ExternalDedupKeepExisting masks an incoming document whose
// identifier is already live elsewhere, in the incoming segment's own
// deletion bitmap, leaving every existing segment untouched.
func (o *Owner) maskExternalDuplicates(existing []rootSegment, external rootSegment, identifiers [][]byte) (rootSegment, error) {
	switch o.options.ExternalDedup {
	case ExternalDedupNone:
		return external, nil
	case ExternalDedupPreferIncoming:
		masks := make(deletionMasks)
		for _, identifier := range identifiers {
			for index := range existing {
				changed, err := masks.delete(existing, index, identifier)
				if err != nil {
					return external, err
				}
				if changed {
					// The existing copy just stopped being live: a cached
					// positive InsertIfAbsent decision for it is now stale.
					o.presenceCache.invalidate(identifier)
				}
			}
		}
		return external, nil
	case ExternalDedupKeepExisting:
		incoming, masks := []rootSegment{external}, make(deletionMasks)
		for _, identifier := range identifiers {
			live, err := o.identifierLiveLocked(existing, identifier)
			if err != nil {
				return incoming[0], err
			}
			if !live {
				continue
			}
			if _, err = masks.delete(incoming, 0, identifier); err != nil {
				return incoming[0], err
			}
		}
		return incoming[0], nil
	default:
		return external, fmt.Errorf("external dedup mode %d: %w", o.options.ExternalDedup, ErrInvalidDocument)
	}
}

// identifierLiveLocked reports whether identifier has a live posting in any
// of segments. It probes only the admission-indexed candidates plus every
// segment the index does not cover -- the same bounded set InsertIfAbsent
// uses (candidateSegmentIndicesLocked) -- and checks posting membership only,
// never decoding a stored document.
func (o *Owner) identifierLiveLocked(segments []rootSegment, identifier []byte) (bool, error) {
	for _, index := range o.candidateSegmentIndicesLocked(segments, identifier) {
		memSeg, ok := segments[index].(*memorySegment)
		if !ok {
			return false, fmt.Errorf("check external dedup liveness: unsupported segment type %T", segments[index])
		}
		live, err := memSeg.hasLivePosting(identifier)
		if err != nil {
			return false, err
		}
		if live {
			return true, nil
		}
	}
	return false, nil
}
