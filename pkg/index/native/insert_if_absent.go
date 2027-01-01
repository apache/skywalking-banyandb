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
)

// maxUnlockedAdmissionRounds bounds how often an InsertIfAbsent admission searches again, without o.mu, what was published
// while it searched. Later rounds hold o.mu, so other writers cannot put an admission off forever.
const maxUnlockedAdmissionRounds = 8

// presence is what an admission knows about a candidate.
type presence uint8

const (
	// presenceUnknown: the candidate has to be searched in every segment that can hold it.
	presenceUnknown presence = iota
	// presenceNone: no segment holds a live copy.
	presenceNone
	// presenceOutdated: a live copy lacks a field of the candidate, which replaces it.
	presenceOutdated
	// presenceCovered: a live copy has every field of the candidate, which is skipped.
	presenceCovered
)

// insertIfAbsentAdmission is the state of one InsertIfAbsent batch between its first look at the root and its publication.
type insertIfAbsentAdmission struct {
	candidates []insertIfAbsentCandidate
	presence   []presence
	// covers holds the copy that covers each covered candidate.
	covers []liveCopy
	// encoded lists the candidates prepared.segment holds.
	encoded  []int
	prepared preparedBatch
	// searchedUpTo is the generation up to which all candidates with a known presence are searched.
	searchedUpTo uint64
}

// liveCopy is a live copy of a candidate.
type liveCopy struct {
	// fields holds the field names of the segment. It is nil if the copy is only known from the presence cache, which doesn't
	// tell where it is.
	fields    map[string]struct{}
	segmentID uint64
	document  uint64
	// publishedIn is the generation that published the copy, or a later one if other documents were merged with it.
	publishedIn uint64
}

// segmentSearch is one candidate and the segments to look for it in.
type segmentSearch struct {
	holders   []*memorySegment
	unindexed []*memorySegment
	candidate int
}

// batchInsertIfAbsent implements Batch for BatchInsertIfAbsent. Presence is
// resolved before any document is encoded, so a batch whose documents are
// all already present publishes nothing: no new generation, no segment, and
// no persist wake. Only the documents admission actually admits are encoded,
// so a published segment never carries a masked, never-live document.
//
// Searching segments, which can read from disk, and encoding run outside
// o.mu, against a pinned root: with o.mu held, all writers would wait for the
// searches of each other. The root can advance meanwhile. So before it
// publishes, the admission looks at what is new since, under o.mu, and
// searches only that in another round. A document another admission
// concurrently admitted is therefore never admitted twice.
func (o *Owner) batchInsertIfAbsent(ctx context.Context, batch Batch) error {
	candidates, prepareErr := prepareInsertIfAbsentCandidates(batch)
	if prepareErr != nil {
		return finishCallback(batch.PersistentCallback, prepareErr)
	}
	queue := o.persistQ
	admission := &insertIfAbsentAdmission{
		candidates: candidates, presence: make([]presence, len(candidates)), covers: make([]liveCopy, len(candidates)),
	}
	o.mu.Lock()
	if err := o.settleAdmissionLocked(ctx, admission, queue, batch.PersistentCallback != nil); err != nil {
		o.mu.Unlock()
		admission.prepared.release()
		return finishCallback(batch.PersistentCallback, err)
	}
	if len(admission.encoded) == 0 && len(batch.Deletes) == 0 {
		return o.finishUnchangedLocked(queue, admission, batch.PersistentCallback)
	}
	return o.finishPreparedBatchLocked(queue, admission.toPublish(batch.Deletes), batch.PersistentCallback, func() {
		// The admitted documents are now live with exactly their own
		// field sets: cache that so a repeat InsertIfAbsent of the same
		// identifier and field set -- the common series-index write
		// pattern -- hits the cache instead of rescanning segments.
		for _, index := range admission.encoded {
			o.presenceCache.store(candidates[index].document.Identifier, candidates[index].fields, o.root.generation)
		}
	})
}

// settleAdmissionLocked searches until the presence of every candidate is known for the current root and the candidates to
// admit are encoded. It is called and returns with o.mu held. It releases o.mu for the searches, up to
// maxUnlockedAdmissionRounds times.
func (o *Owner) settleAdmissionLocked(ctx context.Context, admission *insertIfAbsentAdmission, queue *persistenceQueue, durable bool) error {
	for round := 0; ; round++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := o.admitChecksLocked(queue, durable); err != nil {
			return err
		}
		searches, err := o.planSearchesLocked(admission)
		if err != nil {
			return err
		}
		if len(searches) == 0 && admission.isEncoded() {
			return nil
		}
		if round == maxUnlockedAdmissionRounds {
			return admission.searchAndEncode(searches, o.options.IdentifierDocValues)
		}
		if err = o.searchWithoutLock(admission, searches); err != nil {
			return err
		}
	}
}

// searchWithoutLock runs the searches and encodes the candidates to admit against the current root, which it pins. It is
// called and returns with o.mu held, and releases it in between.
func (o *Owner) searchWithoutLock(admission *insertIfAbsentAdmission, searches []segmentSearch) error {
	root := o.root
	o.pinAdmissionLocked(root)
	o.mu.Unlock()
	err := admission.searchAndEncode(searches, o.options.IdentifierDocValues)
	if err == nil && admissionSearchedHook != nil {
		admissionSearchedHook()
	}
	o.mu.Lock()
	o.unpinAdmissionLocked(root)
	return err
}

// admissionSearchedHook runs after each search without o.mu. Only tests set it, to publish something at that moment.
var admissionSearchedHook func()

// finishUnchangedLocked ends a batch whose documents are all present and that deletes nothing. It publishes nothing rather
// than a root whose only change is a bumped generation and, for a wholly in-memory owner, an empty segment. Another batch can
// have published the documents just now, so the callback waits until they are durable. A copy that was merged with newer
// documents counts as published with them: the wait can then be longer than needed, but never too short. It is called with
// o.mu held and releases it.
func (o *Owner) finishUnchangedLocked(queue *persistenceQueue, admission *insertIfAbsentAdmission, callback func(error)) error {
	var publishedIn uint64
	for index := range admission.covers {
		publishedIn = max(publishedIn, admission.covers[index].publishedIn)
	}
	if callback != nil && publishedIn > o.durable.Load() {
		o.addPendingCallback(callback, publishedIn)
		queue.requestPersist()
		o.mu.Unlock()
		return nil
	}
	o.mu.Unlock()
	return finishCallback(callback, nil)
}

// pinAdmissionLocked keeps the segments of root open until unpinAdmissionLocked, also if the owner is closed.
func (o *Owner) pinAdmissionLocked(root *publishedRoot) {
	if o.admissionPins == nil {
		o.admissionPins = make(map[*publishedRoot]int64)
	}
	o.admissionPins[root]++
	root.refs.Add(1)
	o.activeOps++
}

func (o *Owner) unpinAdmissionLocked(root *publishedRoot) {
	o.admissionPins[root]--
	if o.admissionPins[root] == 0 {
		delete(o.admissionPins, root)
	}
	root.release()
	o.activeOps--
	o.stateCond.Broadcast()
	o.collectKeptForAdmissionsLocked()
}

// collectKeptForAdmissionsLocked requests another garbage collection once no admission searches the files the last one kept
// for them.
func (o *Owner) collectKeptForAdmissionsLocked() {
	if o.keptForAdmissions && len(o.admissionPins) == 0 {
		o.requestGarbageCollection()
	}
}

// admissionSegmentsLocked returns the IDs of the segments admissions are searching.
func (o *Owner) admissionSegmentsLocked() map[uint64]struct{} {
	ids := make(map[uint64]struct{})
	for root := range o.admissionPins {
		for _, current := range root.segments {
			if segment, ok := current.(*memorySegment); ok {
				ids[segment.handle.id] = struct{}{}
			}
		}
	}
	return ids
}

// planSearchesLocked brings the admission up to the current root as far as that takes no search, and returns the searches
// that are left. Without any left, every presence is known and holds for the current root.
//
// A candidate without a live copy, or with an outdated one, can only have got one in a segment published since. An outdated
// copy stays outdated if it is merged: what the merge adds are field names of other documents, not the missing field. A covered
// candidate can have lost its copy: it is searched again unless the presence cache, which drops the identifiers of removed
// documents, or the copy itself shows that it is still live.
func (o *Owner) planSearchesLocked(admission *insertIfAbsentAdmission) ([]segmentSearch, error) {
	root := &admissionRoot{owner: o, searchedUpTo: admission.searchedUpTo}
	var searches []segmentSearch
	for index := range admission.candidates {
		if state := admission.presence[index]; state == presenceUnknown || state == presenceCovered {
			if o.isCoveredLocked(&admission.candidates[index], &admission.covers[index], root) {
				admission.presence[index] = presenceCovered
				continue
			}
			admission.presence[index], admission.covers[index] = presenceUnknown, liveCopy{}
		}
		unknown := admission.presence[index] == presenceUnknown
		search, err := root.segmentsToSearch(admission.candidates[index].document.Identifier, unknown)
		if err != nil {
			return nil, err
		}
		search.candidate = index
		if len(search.holders)+len(search.unindexed) > 0 {
			searches = append(searches, search)
		} else if unknown {
			admission.presence[index] = presenceNone
		}
	}
	admission.searchedUpTo = o.root.generation
	return searches, nil
}

// isCoveredLocked reports whether the candidate has a live copy with all its fields, as far as that takes no search: the copy
// found by an earlier search is still live, or the presence cache knows one.
func (o *Owner) isCoveredLocked(candidate *insertIfAbsentCandidate, found *liveCopy, root *admissionRoot) bool {
	if root.isLive(found) {
		o.presenceCache.store(candidate.document.Identifier, found.fields, found.publishedIn)
		return true
	}
	publishedIn, cached := o.presenceCache.lookup(candidate.document.Identifier, candidate.fields)
	if cached {
		*found = liveCopy{publishedIn: publishedIn} // it can be another copy than the one that was found
	}
	return cached
}

// admissionRoot looks up segments of the owner's current root for one plan, with o.mu held. It lists them only when a
// candidate needs them: most batches hold known series, which the presence cache answers.
type admissionRoot struct {
	owner     *Owner
	positions map[uint64]int
	// unindexed holds the segments that admittedIdentifiers doesn't cover, and unindexedSince those of them published after
	// generation searchedUpTo.
	unindexed      []*memorySegment
	unindexedSince []*memorySegment
	searchedUpTo   uint64
	listed         bool
}

func (r *admissionRoot) segmentByID(segmentID uint64) *memorySegment {
	if r.positions == nil {
		r.positions = segmentPositions(r.owner.root.segments)
	}
	if position, found := r.positions[segmentID]; found {
		return r.owner.root.segments[position].(*memorySegment)
	}
	return nil
}

// isLive reports whether a copy that a search found is still live.
func (r *admissionRoot) isLive(found *liveCopy) bool {
	if found.fields == nil {
		return false
	}
	segment := r.segmentByID(found.segmentID)
	if segment == nil {
		return false
	}
	_, deleted := segment.deleted[found.document]
	return !deleted
}

func (r *admissionRoot) listUnindexed() error {
	if r.listed {
		return nil
	}
	r.listed = true
	for _, current := range r.owner.root.segments {
		segment, ok := current.(*memorySegment)
		if !ok {
			return fmt.Errorf("resolve insert-if-absent: unsupported segment type %T", current)
		}
		if _, indexed := r.owner.admittedSegments[segment.handle.id]; indexed {
			continue
		}
		r.unindexed = append(r.unindexed, segment)
		if segment.handle.publishedIn > r.searchedUpTo {
			r.unindexedSince = append(r.unindexedSince, segment)
		}
	}
	return nil
}

// segmentsToSearch returns the segments that can hold identifier: all of them, or those published after searchedUpTo.
func (r *admissionRoot) segmentsToSearch(identifier []byte, all bool) (segmentSearch, error) {
	if err := r.listUnindexed(); err != nil {
		return segmentSearch{}, err
	}
	search := segmentSearch{unindexed: r.unindexedSince}
	if all {
		search.unindexed = r.unindexed
	}
	for _, segmentID := range r.owner.admittedIdentifiers[string(identifier)] {
		if segment := r.segmentByID(segmentID); segment != nil && (all || segment.handle.publishedIn > r.searchedUpTo) {
			search.holders = append(search.holders, segment)
		}
	}
	return search, nil
}

// searchAndEncode runs the searches and encodes the candidates to admit. It only reads immutable segments.
func (a *insertIfAbsentAdmission) searchAndEncode(searches []segmentSearch, identifierDocValues bool) error {
	for index := range searches {
		if err := a.search(&searches[index]); err != nil {
			return err
		}
	}
	if a.isEncoded() {
		return nil
	}
	a.prepared.release()
	a.prepared, a.encoded = preparedBatch{}, nil
	encoded := a.toAdmit()
	admitted := make([]insertIfAbsentCandidate, 0, len(encoded))
	for _, index := range encoded {
		admitted = append(admitted, a.candidates[index])
	}
	prepared, err := prepareAbsentBatch(admitted, identifierDocValues)
	if err != nil {
		return err
	}
	a.prepared, a.encoded = prepared, encoded
	return nil
}

func (a *insertIfAbsentAdmission) search(search *segmentSearch) error {
	candidate := &a.candidates[search.candidate]
	if a.presence[search.candidate] == presenceUnknown {
		a.presence[search.candidate] = presenceNone
	}
	for _, segments := range [][]*memorySegment{search.holders, search.unindexed} {
		for _, segment := range segments {
			document, live, err := segment.livePosting(candidate.document.Identifier)
			if err != nil {
				return err
			}
			if !live {
				continue
			}
			fields, err := segment.handle.fieldNames()
			if err != nil {
				return err
			}
			if fieldSetContainsAll(fields, candidate.fields) {
				a.presence[search.candidate] = presenceCovered
				a.covers[search.candidate] = liveCopy{
					fields: fields, segmentID: segment.handle.id, document: document, publishedIn: segment.handle.publishedIn,
				}
				return nil
			}
			a.presence[search.candidate] = presenceOutdated
		}
	}
	return nil
}

// toAdmit returns the candidates that have to be written, as far as their presence is known.
func (a *insertIfAbsentAdmission) toAdmit() []int {
	var indices []int
	for index, state := range a.presence {
		if state == presenceNone || state == presenceOutdated {
			indices = append(indices, index)
		}
	}
	return indices
}

func (a *insertIfAbsentAdmission) isEncoded() bool {
	return slices.Equal(a.encoded, a.toAdmit())
}

// toPublish returns the encoded batch with its deletes: the explicit ones, and the identifiers of the outdated copies.
func (a *insertIfAbsentAdmission) toPublish(explicitDeletes [][]byte) preparedBatch {
	prepared := a.prepared
	prepared.deletes, prepared.explicitDeletes = slices.Clone(explicitDeletes), len(explicitDeletes)
	for index, state := range a.presence {
		if state == presenceOutdated {
			prepared.deletes = append(prepared.deletes, a.candidates[index].document.Identifier)
		}
	}
	return prepared
}
