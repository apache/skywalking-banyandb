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
	// pinned is the root being searched without o.mu.
	pinned     *publishedRoot
	candidates []insertIfAbsentCandidate
	presence   []presence
	// covers holds, for each covered candidate that was searched, the copy that covers it.
	covers []liveCopy
	// encoded lists the candidates prepared.segment holds.
	encoded  []int
	prepared preparedBatch
	// searchedBelow is the segment ID all candidates with a known presence are searched up to.
	searchedBelow uint64
}

// liveCopy is where a search found a live copy of a candidate.
type liveCopy struct {
	// fields holds the field names of the segment. It is nil if there is no copy.
	fields    map[string]struct{}
	segmentID uint64
	document  uint64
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
	for round := 0; ; round++ {
		o.mu.Lock()
		o.unpinAdmissionLocked(admission)
		err := ctx.Err()
		if err == nil {
			err = o.admitChecksLocked(queue, batch.PersistentCallback != nil)
		}
		var searches []segmentSearch
		if err == nil {
			searches, err = o.planSearchesLocked(admission)
		}
		if err == nil && (len(searches) > 0 || !admission.isEncoded()) {
			if round < maxUnlockedAdmissionRounds {
				o.pinAdmissionLocked(admission)
				o.mu.Unlock()
				err = admission.searchAndEncode(searches, o.options.IdentifierDocValues)
				if err == nil {
					if admissionSearchedHook != nil {
						admissionSearchedHook()
					}
					continue
				}
				o.mu.Lock()
				o.unpinAdmissionLocked(admission)
			} else {
				err = admission.searchAndEncode(searches, o.options.IdentifierDocValues)
			}
		}
		if err != nil {
			o.mu.Unlock()
			admission.prepared.release()
			return finishCallback(batch.PersistentCallback, err)
		}
		if len(admission.encoded) == 0 && len(batch.Deletes) == 0 {
			// Nothing admitted and nothing explicitly deleted: publish
			// nothing rather than a root whose only change is a bumped
			// generation and, for a wholly in-memory owner, an empty segment.
			if batch.PersistentCallback != nil && o.root.generation > o.durable.Load() {
				// Another batch can have published the documents just now, so
				// they are not durable before the root is.
				o.schedulePersistLocked(queue, batch.PersistentCallback, false)
				o.mu.Unlock()
				return nil
			}
			o.mu.Unlock()
			return finishCallback(batch.PersistentCallback, nil)
		}
		return o.finishPreparedBatchLocked(queue, admission.toPublish(batch.Deletes), batch.PersistentCallback, func() {
			// The admitted documents are now live with exactly their own
			// field sets: cache that so a repeat InsertIfAbsent of the same
			// identifier and field set -- the common series-index write
			// pattern -- hits the cache instead of rescanning segments.
			for _, index := range admission.encoded {
				o.presenceCache.store(candidates[index].document.Identifier, candidates[index].fields)
			}
		})
	}
}

// admissionSearchedHook runs after each search without o.mu. Only tests set it, to publish something at that moment.
var admissionSearchedHook func()

// pinAdmissionLocked keeps the segments of the current root open until unpinAdmissionLocked, also if the owner is closed.
func (o *Owner) pinAdmissionLocked(admission *insertIfAbsentAdmission) {
	if o.admissionPins == nil {
		o.admissionPins = make(map[*publishedRoot]int64)
	}
	admission.pinned = o.root
	o.admissionPins[o.root]++
	o.root.refs.Add(1)
	o.activeOps++
}

func (o *Owner) unpinAdmissionLocked(admission *insertIfAbsentAdmission) {
	root := admission.pinned
	if root == nil {
		return
	}
	admission.pinned = nil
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
	// The segments are listed only for a candidate that needs them: most batches hold known series the presence cache answers.
	var unindexed, unindexedSince []*memorySegment
	listed := false
	listUnindexed := func() error {
		if listed {
			return nil
		}
		listed = true
		for _, current := range o.root.segments {
			segment, ok := current.(*memorySegment)
			if !ok {
				return fmt.Errorf("resolve insert-if-absent: unsupported segment type %T", current)
			}
			if _, indexed := o.admittedSegments[segment.handle.id]; indexed {
				continue
			}
			unindexed = append(unindexed, segment)
			if segment.handle.newestID() >= admission.searchedBelow {
				unindexedSince = append(unindexedSince, segment)
			}
		}
		return nil
	}
	var positions map[uint64]int
	segmentByID := func(segmentID uint64) *memorySegment {
		if positions == nil {
			positions = segmentPositions(o.root.segments)
		}
		if position, found := positions[segmentID]; found {
			return o.root.segments[position].(*memorySegment)
		}
		return nil
	}
	var searches []segmentSearch
	for index := range admission.candidates {
		candidate := &admission.candidates[index]
		since, all := admission.searchedBelow, false
		if state := admission.presence[index]; state == presenceUnknown || state == presenceCovered {
			covered := o.presenceCache.lookup(candidate.document.Identifier, candidate.fields)
			if found := admission.covers[index]; !covered && found.fields != nil {
				if segment := segmentByID(found.segmentID); segment != nil {
					_, deleted := segment.deleted[found.document]
					covered = !deleted
				}
				if covered {
					o.presenceCache.store(candidate.document.Identifier, found.fields)
				}
			}
			if covered {
				admission.presence[index] = presenceCovered
				continue
			}
			admission.presence[index], admission.covers[index] = presenceUnknown, liveCopy{}
			since, all = 0, true
		}
		if err := listUnindexed(); err != nil {
			return nil, err
		}
		search := segmentSearch{candidate: index, unindexed: unindexedSince}
		if all {
			search.unindexed = unindexed
		}
		for _, segmentID := range o.admittedIdentifiers[string(candidate.document.Identifier)] {
			if segmentID < since {
				continue
			}
			if segment := segmentByID(segmentID); segment != nil {
				search.holders = append(search.holders, segment)
			}
		}
		if len(search.holders)+len(search.unindexed) > 0 {
			searches = append(searches, search)
		} else if admission.presence[index] == presenceUnknown {
			admission.presence[index] = presenceNone
		}
	}
	admission.searchedBelow = o.nextSegmentID
	return searches, nil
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
				a.covers[search.candidate] = liveCopy{fields: fields, segmentID: segment.handle.id, document: document}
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
	prepared.deletes = slices.Clone(explicitDeletes)
	for index, state := range a.presence {
		if state == presenceOutdated {
			prepared.deletes = append(prepared.deletes, a.candidates[index].document.Identifier)
		}
	}
	return prepared
}
