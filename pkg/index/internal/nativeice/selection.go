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

package nativeice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"

	roaringpkg "github.com/RoaringBitmap/roaring"
	"github.com/blevesearch/vellum"
	"github.com/klauspost/compress/s2"

	"github.com/apache/skywalking-banyandb/pkg/filter"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

const (
	maxSelectionTermCount      = 1 << 16
	maxSelectionTermLength     = 64 << 10
	selectionPostingBatchSize  = 1024
	selectionDecodeReadSize    = 32 << 10
	maxFrequencyChunkCount     = 1 << 20
	maxFrequencyCompressedSize = 16 << 20
	maxFrequencyDecodedSize    = 64 << 20
	fstValueEncodingMask       = uint64(0xc000000000000000)
	fstValueEncodingOneHit     = uint64(0x8000000000000000)
	fstValueDocumentMask       = uint64(0x000000007fffffff)
)

// maxSelectionDictionarySize bounds the heap copy of a dictionary read from a file. Only tests change it, to cross the
// bound without encoding a dictionary of that size.
var maxSelectionDictionarySize uint64 = 64 << 20

// ErrInvalidSelection is the sentinel reported when a caller asks for a term
// selection the reader will not serve: one that names no field, that carries
// more terms than the reader's configured term-count bound, or that carries a
// term longer than its configured term-length bound.
//
// It is deliberately distinct from ErrCorrupt. Nothing on disk is damaged; the
// request itself lies outside the bounds BDB-NIDX-SPEC-001 revision 0.2
// READ-002 requires the reader to hold, so no dictionary is opened and no
// posting is decoded. Callers classify with errors.Is.
var ErrInvalidSelection = errors.New("nativeice: invalid term selection")

type termSelection struct {
	field string
	terms [][]byte
}

// VisitSelectedDocuments streams the pinned generation's live documents whose
// field records any of terms to visit, one at a time, in ascending segment and
// local document order.
//
// Terms are resolved exactly against the field's term dictionary: they are
// compared as raw bytes, with no analysis, no normalization and no range,
// prefix or wildcard expansion. A term the dictionary does not hold selects
// nothing rather than failing. The documents the terms' postings select are
// unioned, the pinned snapshot's deletion masks are removed from that union,
// and each surviving document is handed to visit exactly once however many of
// the terms selected it. An empty term set selects no document and is not an
// error.
//
// Selection precedes stored-field decoding: a document the selection does not
// hold has its stored bytes left unread, so a generation holding a damaged
// document still serves a selection that excludes it.
//
// The StoredDocument handed to visit is borrowed exactly as in
// VisitLiveDocuments: it, and every name and value it yields, stay valid only
// until visit returns. At most one document plus the reader's configured decode
// buffers, the selected field's dictionary and the unioned postings are
// resident at a time.
//
// A selection that names no field, or whose term count or term length exceeds
// the reader's configured bounds, is rejected with an error wrapping
// ErrInvalidSelection before any document is visited. The walk stops and
// returns ctx.Err() when ctx is canceled while postings are decoded or unioned,
// or between two documents. It stops and returns visit's error when visit
// fails. A dictionary, posting record or stored record that violates the ICE
// v3 grammar, or that would require decoding past a configured bound, stops the
// walk with an error wrapping ErrCorrupt.
func (r *Reader) VisitSelectedDocuments(ctx context.Context, field string, terms [][]byte, visit func(StoredDocument) error) error {
	if useErr := r.use(); useErr != nil {
		return useErr
	}
	defer r.endUse()
	selection := termSelection{field: field, terms: terms}
	if selectionErr := validateSelection(selection); selectionErr != nil {
		return selectionErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if len(selection.terms) == 0 {
		return nil
	}
	for segmentIndex := range r.segments {
		storedReader, readerErr := r.storedReader(segmentIndex)
		if readerErr != nil {
			return readerErr
		}
		if visitErr := walkSelectedStoredSegment(ctx, storedReader, r.segments[segmentIndex].record, selection, visit); visitErr != nil {
			return visitErr
		}
	}
	return nil
}

func validateSelection(selection termSelection) error {
	if selection.field == "" {
		return fmt.Errorf("selection has no field: %w", ErrInvalidSelection)
	}
	if len(selection.terms) > maxSelectionTermCount {
		return fmt.Errorf("selection has %d terms, limit is %d: %w", len(selection.terms), maxSelectionTermCount, ErrInvalidSelection)
	}
	for termIndex, term := range selection.terms {
		if len(term) > maxSelectionTermLength {
			return fmt.Errorf("selection term %d has %d bytes, limit is %d: %w", termIndex, len(term), maxSelectionTermLength, ErrInvalidSelection)
		}
	}
	return nil
}

func walkSelectedStoredSegment(
	ctx context.Context,
	storedReader *storedSegmentReader,
	record segmentRecord,
	selection termSelection,
	visit func(StoredDocument) error,
) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	// The stored reader owns reusable chunk and field-name buffers. Keep the
	// complete selection walk under its operation lock so cached readers retain
	// the same non-concurrent operation contract as the previous per-call reader.
	storedReader.walkMu.Lock()
	defer storedReader.walkMu.Unlock()
	selected, selectedErr := storedReader.selectedDocuments(ctx, selection)
	if selectedErr != nil {
		return selectedErr
	}
	if selected.IsEmpty() {
		return nil
	}
	deleted, deletionErr := deletedDocuments(record)
	if deletionErr != nil {
		return deletionErr
	}
	return storedReader.visitSelected(ctx, selected, deleted, visit)
}

func (s *storedSegmentReader) selectedDocuments(ctx context.Context, selection termSelection) (*roaringpkg.Bitmap, error) {
	selected := roaringpkg.New()
	dictionary, dictionaryErr := s.dictionary(selection.field)
	if dictionaryErr != nil {
		return nil, dictionaryErr
	}
	if dictionary == nil {
		return selected, nil
	}
	lookups := newTermLookups(dictionary)
	defer lookups.close()
	for _, term := range selection.terms {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		postingsOffset, exists, lookupErr := lookups.get(term)
		if lookupErr != nil {
			return nil, lookupError(s.path, lookupErr)
		}
		if !exists {
			continue
		}
		if postingsErr := s.unionPostings(ctx, selected, postingsOffset); postingsErr != nil {
			return nil, postingsErr
		}
	}
	return selected, nil
}

func loadTermDictionary(data []byte) (dictionary *vellum.FST, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			dictionary = nil
			err = fmt.Errorf("term dictionary decoder panicked: %v", recovered)
		}
	}()
	return vellum.Load(data)
}

func lookupTermPosting(dictionary termIndex, term []byte) (postingOffset uint64, exists bool, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			postingOffset = 0
			exists = false
			err = fmt.Errorf("term dictionary lookup panicked: %v", recovered)
		}
	}()
	return dictionary.Get(term)
}

func (s *storedSegmentReader) dictionaryOffset(field string) (uint64, bool, error) {
	for fieldID, fieldName := range s.fieldNames {
		if fieldName != field {
			continue
		}
		indexOffset := s.footer.fieldsIndexOffset + uint64(fieldID)*fieldsIndexAddressByteWidth
		var addressData [fieldsIndexAddressByteWidth]byte
		if readErr := s.readInto(indexOffset, addressData[:]); readErr != nil {
			return 0, false, readErr
		}
		offset := binary.BigEndian.Uint64(addressData[:])
		if offset >= s.footer.fieldsIndexOffset {
			return 0, false, corruptError("segment %q has a field record outside its section", s.path)
		}
		dictionaryOffset, offsetErr := s.readUvarint(&offset, s.footer.fieldsIndexOffset)
		if offsetErr != nil {
			return 0, false, offsetErr
		}
		return dictionaryOffset, true, nil
	}
	return 0, false, nil
}

// dictionary returns field's term dictionary, or nil for a field without
// terms. An admitted segment's dictionary is loaded whole: it borrows the
// payload already in memory. A persisted segment's is read in place, state
// by state (pagedFST), so it keeps only the dictionary's top page in the
// heap; see the policy note on storedSegmentReader.
func (s *storedSegmentReader) dictionary(field string) (termIndex, error) {
	if cached, found := s.dictionaries.Load(field); found {
		return cached.(termIndex), nil
	}
	var index termIndex
	if _, payload := s.file.(*byteSegmentFile); payload {
		fst, _, loadErr := s.loadDictionary(field)
		if loadErr != nil || fst == nil {
			return nil, loadErr
		}
		index = newVellumIndex(fst)
	} else {
		base, length, found, locateErr := s.locateDictionary(field)
		if locateErr != nil || !found {
			return nil, locateErr
		}
		paged, openErr := openPagedFST(s.file, s.path, base, length)
		if openErr != nil {
			return nil, openErr
		}
		index = paged
	}
	cached, keepErr := s.keep(&s.dictionaries, field, index)
	if keepErr != nil {
		return nil, keepErr
	}
	return cached.(termIndex), nil
}

// locateDictionary returns the file offset and length of field's FST bytes.
func (s *storedSegmentReader) locateDictionary(field string) (uint64, uint64, bool, error) {
	dictionaryOffset, found, offsetErr := s.dictionaryOffset(field)
	if offsetErr != nil || !found || dictionaryOffset == 0 {
		return 0, 0, false, offsetErr
	}
	if dictionaryOffset >= s.footer.docValueOffset {
		return 0, 0, false, corruptError("segment %q has a term dictionary outside its section", s.path)
	}
	cursor := dictionaryOffset
	length, lengthErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if lengthErr != nil {
		return 0, 0, false, lengthErr
	}
	// The section bound is the only limit: a dictionary is read in place (or
	// borrowed from an admitted payload), so its size costs no heap, and the
	// writer and merger emit whatever length the field's terms require.
	if length > s.footer.docValueOffset-cursor {
		return 0, 0, false, corruptError("segment %q has a term dictionary beyond its section", s.path)
	}
	return cursor, length, true, nil
}

func (s *storedSegmentReader) loadDictionary(field string) (*vellum.FST, uint64, error) {
	base, length, found, locateErr := s.locateDictionary(field)
	if locateErr != nil || !found {
		return nil, 0, locateErr
	}
	data, dataErr := s.readDictionaryBytes(base, length)
	if dataErr != nil {
		return nil, 0, dataErr
	}
	dictionary, loadErr := loadTermDictionary(data)
	if loadErr != nil {
		return nil, 0, corruptError("decode term dictionary in segment %q", s.path, loadErr)
	}
	return dictionary, length, nil
}

// smallSegmentTermSetDocuments bounds the segments that keep an exact
// in-memory term set per field. Exact-term lookups fan out to every live
// segment (an upsert probes every segment for the identifier it replaces),
// and while a burst of single-document writes is pending merge most of those
// segments are tiny; a map probe answers "not here" for them without walking
// an FST.
const smallSegmentTermSetDocuments = 64

// maxBloomFilterTerms bounds the dictionaries larger segments summarize in a
// bloom filter (about 2 bytes per term, so at most about 2 MiB per filter),
// and with it the one-time cost of building one on a field's first lookup.
// Larger dictionaries keep plain FST lookups. The bound matches the native
// merge planner's maxLiveCount, the live document count past which it
// retires a segment from merging, so it covers the merged segments
// compaction produces: those are exactly the segments every upsert probes
// for an identifier they almost never hold, and without a filter each probe
// walks the segment's identifier FST. It is a variable only so tests can
// lower it.
var maxBloomFilterTerms = 1 << 20

// maxSmallTermSetTerms and maxSmallTermSetBytes bound the exact term set a
// small segment retains per field; past either, termAbsent uses the bloom
// filter.
const (
	maxSmallTermSetTerms = 1 << 14
	maxSmallTermSetBytes = 1 << 20
)

// termAbsent reports whether term is certainly not in field's dictionary:
// exactly from a term set on small segments, probabilistically from a bloom
// filter on larger ones. It reports false (unknown) when neither applies.
func (s *storedSegmentReader) termAbsent(field string, term []byte) (bool, error) {
	if s.footer.documentCount > smallSegmentTermSetDocuments {
		return s.bloomTermAbsent(field, term)
	}
	var terms map[string]struct{}
	if cached, built := s.termSets.Load(field); built {
		terms = cached.(map[string]struct{})
	} else {
		var buildErr error
		if terms, buildErr = s.buildSmallTermSet(field); buildErr != nil {
			return false, buildErr
		}
	}
	if terms == nil {
		// The dictionary is too large to hold exactly; the bloom filter
		// summarizes it in a bounded size.
		return s.bloomTermAbsent(field, term)
	}
	_, present := terms[string(term)]
	return !present, nil
}

// termFilter is a field's retained bloom filter; a nil filter records a
// dictionary too large to summarize.
type termFilter struct {
	bloom *filter.BloomFilter
}

func (s *storedSegmentReader) bloomTermAbsent(field string, term []byte) (bool, error) {
	var bloom *filter.BloomFilter
	if cached, built := s.termFilters.Load(field); built {
		bloom = cached.(*termFilter).bloom
	} else {
		var buildErr error
		if bloom, buildErr = s.buildTermBloom(field); buildErr != nil {
			return false, buildErr
		}
	}
	if bloom == nil {
		return false, nil
	}
	return !bloom.MightContain(term), nil
}

func (s *storedSegmentReader) buildTermBloom(field string) (*filter.BloomFilter, error) {
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil {
		return nil, dictionaryErr
	}
	var bloom *filter.BloomFilter
	switch {
	case dictionary == nil:
		bloom = filter.NewBloomFilter(1)
	case dictionary.Len() <= maxBloomFilterTerms:
		bloom = filter.NewBloomFilter(dictionary.Len())
		if visitErr := visitDictionaryTerms(dictionary, func(term []byte) { bloom.Add(term) }); visitErr != nil {
			return nil, visitErr
		}
	}
	cached, keepErr := s.keep(&s.termFilters, field, &termFilter{bloom: bloom})
	if keepErr != nil {
		return nil, keepErr
	}
	return cached.(*termFilter).bloom, nil
}

// visitDictionaryTerms calls visit with every term of dictionary in order.
func visitDictionaryTerms(dictionary termIndex, visit func(term []byte)) error {
	return visitDictionaryTermsUntil(dictionary, func(term []byte) bool {
		visit(term)
		return true
	})
}

// visitDictionaryTermsUntil calls visit with each term of dictionary in order
// until visit returns false.
func visitDictionaryTermsUntil(dictionary termIndex, visit func(term []byte) bool) error {
	iterator, iteratorErr := dictionary.Iterator(nil, nil)
	if iteratorErr != nil {
		if iteratorDone(iteratorErr) {
			return nil
		}
		return corruptError("iterate term dictionary", iteratorErr)
	}
	defer func() { _ = iterator.Close() }()
	for {
		term, value := iterator.Current()
		// Vellum reports the valid empty key as a nil slice; nil with a zero
		// value means the iterator is not positioned on an entry.
		if term == nil && value == 0 {
			return nil
		}
		if !visit(term) {
			return nil
		}
		if nextErr := iterator.Next(); nextErr != nil {
			if iteratorDone(nextErr) {
				return nil
			}
			return corruptError("iterate term dictionary", nextErr)
		}
	}
}

// buildSmallTermSet returns the field's exact term set, or a nil map, kept as
// the answer, when the dictionary exceeds maxSmallTermSetTerms terms or
// maxSmallTermSetBytes term bytes: a dictionary is no longer capped, so the
// retained heap copy is bounded here instead.
func (s *storedSegmentReader) buildSmallTermSet(field string) (map[string]struct{}, error) {
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil {
		return nil, dictionaryErr
	}
	terms := make(map[string]struct{})
	if dictionary != nil {
		if dictionary.Len() > maxSmallTermSetTerms {
			terms = nil
		} else {
			termBytes := 0
			if visitErr := visitDictionaryTermsUntil(dictionary, func(term []byte) bool {
				termBytes += len(term)
				if termBytes > maxSmallTermSetBytes {
					terms = nil
					return false
				}
				terms[string(term)] = struct{}{}
				return true
			}); visitErr != nil {
				return nil, visitErr
			}
		}
	}
	cached, keepErr := s.keep(&s.termSets, field, terms)
	if keepErr != nil {
		return nil, keepErr
	}
	return cached.(map[string]struct{}), nil
}

// iteratorDone mirrors Reader.Terms: vellum ends iteration, including over an
// empty dictionary, with ErrIteratorDone or an error naming the iterator.
func iteratorDone(err error) bool {
	return errors.Is(err, vellum.ErrIteratorDone) || strings.Contains(strings.ToLower(err.Error()), "iterator")
}

// readDictionaryBytes returns the dictionary's bytes. An admitted payload is
// borrowed without a copy, so only the heap copy of a file-backed read is
// bounded, by maxSelectionDictionarySize.
func (s *storedSegmentReader) readDictionaryBytes(offset, length uint64) ([]byte, error) {
	if length > uint64(^uint(0)>>1) {
		return nil, corruptError("segment %q term dictionary length overflows int", s.path)
	}
	if memory, ok := s.file.(*byteSegmentFile); ok {
		if offset > uint64(len(memory.data)) || length > uint64(len(memory.data))-offset {
			return nil, corruptError("segment %q dictionary read exceeds file bounds", s.path)
		}
		return memory.data[int(offset):int(offset+length)], nil
	}
	if length > maxSelectionDictionarySize {
		return nil, corruptError("segment %q requested an oversized term dictionary", s.path)
	}
	data := make([]byte, int(length))
	if readErr := s.readInto(offset, data); readErr != nil {
		return nil, readErr
	}
	return data, nil
}

func (s *storedSegmentReader) fieldStats(field string) (uint64, uint64, bool, error) {
	s.fieldStatsMu.RLock()
	if cached, found := s.fieldStatsCache[field]; found {
		s.fieldStatsMu.RUnlock()
		return cached.documents, cached.frequency, cached.found, nil
	}
	s.fieldStatsMu.RUnlock()
	documents, frequency, found, statsErr := s.fieldStatsUncached(field)
	if statsErr != nil {
		return 0, 0, false, statsErr
	}
	if s.released() {
		return documents, frequency, found, nil
	}
	s.fieldStatsMu.Lock()
	if s.fieldStatsCache == nil {
		s.fieldStatsCache = make(map[string]cachedFieldStats)
	}
	s.fieldStatsCache[field] = cachedFieldStats{documents: documents, frequency: frequency, found: found}
	s.fieldStatsMu.Unlock()
	return documents, frequency, found, nil
}

func (s *storedSegmentReader) fieldStatsUncached(field string) (uint64, uint64, bool, error) {
	for fieldID, fieldName := range s.fieldNames {
		if fieldName != field {
			continue
		}
		indexOffset := s.footer.fieldsIndexOffset + uint64(fieldID)*fieldsIndexAddressByteWidth
		var addressData [fieldsIndexAddressByteWidth]byte
		if readErr := s.readInto(indexOffset, addressData[:]); readErr != nil {
			return 0, 0, false, readErr
		}
		offset := binary.BigEndian.Uint64(addressData[:])
		if offset >= s.footer.fieldsIndexOffset {
			return 0, 0, false, corruptError("segment %q has a field record outside its section", s.path)
		}
		if _, offsetErr := s.readUvarint(&offset, s.footer.fieldsIndexOffset); offsetErr != nil {
			return 0, 0, false, offsetErr
		}
		nameLength, nameLengthErr := s.readUvarint(&offset, s.footer.fieldsIndexOffset)
		if nameLengthErr != nil || nameLength > s.footer.fieldsIndexOffset-offset {
			if nameLengthErr != nil {
				return 0, 0, false, nameLengthErr
			}
			return 0, 0, false, corruptError("segment %q has an invalid field name", s.path)
		}
		offset += nameLength
		documentCount, documentErr := s.readUvarint(&offset, s.footer.fieldsIndexOffset)
		if documentErr != nil {
			return 0, 0, false, documentErr
		}
		frequency, frequencyErr := s.readUvarint(&offset, s.footer.fieldsIndexOffset)
		if frequencyErr != nil {
			return 0, 0, false, frequencyErr
		}
		return documentCount, frequency, true, nil
	}
	return 0, 0, false, nil
}

func (s *storedSegmentReader) termFrequencies(field string, term []byte) ([]TermFrequency, error) {
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil || dictionary == nil {
		return nil, dictionaryErr
	}
	postingOffset, found, lookupErr := lookupTermPosting(dictionary, term)
	if lookupErr != nil || !found {
		return nil, lookupErr
	}
	if postingOffset&fstValueEncodingMask == fstValueEncodingOneHit {
		documentNumber := postingOffset & fstValueDocumentMask
		if documentNumber >= s.footer.documentCount {
			return nil, corruptError("segment %q has an out-of-range single-hit posting", s.path)
		}
		return []TermFrequency{{DocumentNumber: documentNumber, Frequency: 1}}, nil
	}
	if postingOffset&fstValueEncodingMask != 0 {
		return nil, corruptError("segment %q has an unsupported posting encoding", s.path)
	}
	if postingOffset >= s.footer.docValueOffset {
		return nil, corruptError("segment %q has a posting outside its section", s.path)
	}
	cursor := postingOffset
	frequencyOffset, frequencyErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if frequencyErr != nil {
		return nil, frequencyErr
	}
	locationOffset, locationErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if locationErr != nil {
		return nil, locationErr
	}
	if locationOffset > 0 && frequencyOffset > 0 {
		if locationOffset > ^uint64(0)-frequencyOffset {
			return nil, corruptError("segment %q has an overflowing posting detail offset", s.path)
		}
		locationOffset += frequencyOffset
	}
	if frequencyOffset > postingOffset || locationOffset > postingOffset {
		return nil, corruptError("segment %q has a posting detail offset outside its section", s.path)
	}
	postingsLength, lengthErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if lengthErr != nil || postingsLength > s.maxPostingsLength() || postingsLength > s.footer.docValueOffset-cursor {
		if lengthErr != nil {
			return nil, lengthErr
		}
		return nil, corruptError("segment %q has an oversized posting bitmap", s.path)
	}
	postingsData, dataErr := s.readPostingBytes(cursor, postingsLength)
	if dataErr != nil {
		return nil, dataErr
	}
	postings, decodeErr := decodePostingBitmap(context.Background(), postingsData)
	if decodeErr != nil {
		return nil, corruptError("decode posting bitmap in segment %q", s.path, decodeErr)
	}
	if postings.GetCardinality() > s.footer.documentCount {
		return nil, corruptError("segment %q has a posting bitmap with too many documents", s.path)
	}
	for _, document := range postings.ToArray() {
		if uint64(document) >= s.footer.documentCount {
			return nil, corruptError("segment %q has an out-of-range posting document", s.path)
		}
	}
	result := make([]TermFrequency, 0, postings.GetCardinality())
	if frequencyOffset == 0 {
		for _, document := range postings.ToArray() {
			result = append(result, TermFrequency{DocumentNumber: uint64(document), Frequency: 1})
		}
		return result, nil
	}
	return s.decodeICEFrequencyStream(frequencyOffset, postingOffset, postings)
}

func (s *storedSegmentReader) termDocumentCounts(field string, terms [][]byte) ([]uint64, error) {
	counts := make([]uint64, len(terms))
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil || dictionary == nil {
		return counts, dictionaryErr
	}
	lookups := newTermLookups(dictionary)
	defer lookups.close()
	for termIndex, term := range terms {
		postingOffset, found, lookupErr := lookups.get(term)
		if lookupErr != nil {
			return nil, lookupError(s.path, lookupErr)
		}
		if !found {
			continue
		}
		count, countErr := s.postingCount(postingOffset)
		if countErr != nil {
			return nil, countErr
		}
		counts[termIndex] = count
	}
	return counts, nil
}

func (s *storedSegmentReader) termExists(field string, term []byte) (bool, error) {
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil || dictionary == nil {
		return false, dictionaryErr
	}
	_, found, lookupErr := lookupTermPosting(dictionary, term)
	if lookupErr != nil {
		return false, lookupError(s.path, lookupErr)
	}
	return found, nil
}

func (s *storedSegmentReader) termDocumentsBatch(field string, terms [][]byte) ([][]uint64, error) {
	result := make([][]uint64, len(terms))
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil || dictionary == nil {
		return result, dictionaryErr
	}
	lookups := newTermLookups(dictionary)
	defer lookups.close()
	for termIndex, term := range terms {
		postingOffset, found, lookupErr := lookups.get(term)
		if lookupErr != nil {
			return nil, lookupError(s.path, lookupErr)
		}
		if found {
			postingDocuments, postingErr := s.postingDocuments(postingOffset)
			if postingErr != nil {
				return nil, postingErr
			}
			result[termIndex] = postingDocuments
		}
	}
	return result, nil
}

func (s *storedSegmentReader) postingDocuments(postingOffset uint64) ([]uint64, error) {
	switch postingOffset & fstValueEncodingMask {
	case fstValueEncodingOneHit:
		documentNumber := postingOffset & fstValueDocumentMask
		if documentNumber >= s.footer.documentCount {
			return nil, corruptError("segment %q has an out-of-range single-hit posting", s.path)
		}
		return []uint64{documentNumber}, nil
	case 0:
		break
	default:
		return nil, corruptError("segment %q has an unsupported posting encoding", s.path)
	}
	if postingOffset >= s.footer.docValueOffset {
		return nil, corruptError("segment %q has a posting outside its section", s.path)
	}
	cursor := postingOffset
	frequencyOffset, frequencyErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if frequencyErr != nil {
		return nil, frequencyErr
	}
	locationOffset, locationErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if locationErr != nil {
		return nil, locationErr
	}
	if locationOffset > 0 && frequencyOffset > 0 {
		if locationOffset > ^uint64(0)-frequencyOffset {
			return nil, corruptError("segment %q has an overflowing posting detail offset", s.path)
		}
		locationOffset += frequencyOffset
	}
	if frequencyOffset > postingOffset || locationOffset > postingOffset {
		return nil, corruptError("segment %q has a posting detail offset outside its section", s.path)
	}
	postingsLength, lengthErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if lengthErr != nil {
		return nil, lengthErr
	}
	if postingsLength > s.maxPostingsLength() || postingsLength > s.footer.docValueOffset-cursor {
		return nil, corruptError("segment %q has an oversized posting bitmap", s.path)
	}
	if postingsLength > uint64(^uint(0)>>1) {
		return nil, corruptError("segment %q posting bitmap length overflows int", s.path)
	}
	postingsData := make([]byte, int(postingsLength))
	if readErr := s.readInto(cursor, postingsData); readErr != nil {
		return nil, readErr
	}
	postings, decodeErr := decodePostingBitmap(context.Background(), postingsData)
	if decodeErr != nil {
		return nil, corruptError("decode posting bitmap in segment %q", s.path, decodeErr)
	}
	if postings.GetCardinality() > s.footer.documentCount {
		return nil, corruptError("segment %q has a posting bitmap with too many documents", s.path)
	}
	documents := postings.ToArray()
	result := make([]uint64, len(documents))
	for documentIndex, document := range documents {
		if uint64(document) >= s.footer.documentCount {
			return nil, corruptError("segment %q has an out-of-range posting document", s.path)
		}
		result[documentIndex] = uint64(document)
	}
	return result, nil
}

func (s *storedSegmentReader) visitTermPostings(field string, terms [][]byte, visit func([]byte, []uint64, []TermFrequency) error) error {
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil || dictionary == nil {
		return dictionaryErr
	}

	if terms == nil {
		iterator, iteratorErr := dictionary.Iterator(nil, nil)
		if iteratorErr != nil {
			if errors.Is(iteratorErr, vellum.ErrIteratorDone) || strings.Contains(strings.ToLower(iteratorErr.Error()), "iterator") {
				return nil
			}
			return corruptError("iterate term dictionary", iteratorErr)
		}
		defer func() { _ = iterator.Close() }()
		for {
			term, value := iterator.Current()
			if term == nil && value == 0 {
				return nil
			}
			termCopy := append([]byte(nil), term...)
			termDocuments, termFrequencies, postingErr := s.postingValues(value)
			if postingErr != nil {
				return postingErr
			}
			if visitErr := visit(termCopy, termDocuments, termFrequencies); visitErr != nil {
				return visitErr
			}
			nextErr := iterator.Next()
			if nextErr != nil {
				if errors.Is(nextErr, vellum.ErrIteratorDone) || strings.Contains(strings.ToLower(nextErr.Error()), "iterator") {
					return nil
				}
				return corruptError("iterate term dictionary", nextErr)
			}
		}
	}

	lookups := newTermLookups(dictionary)
	defer lookups.close()
	for _, term := range terms {
		postingOffset, found, lookupErr := lookups.get(term)
		if lookupErr != nil {
			return lookupError(s.path, lookupErr)
		}
		if !found {
			continue
		}
		termDocuments, termFrequencies, postingErr := s.postingValues(postingOffset)
		if postingErr != nil {
			return postingErr
		}
		if visitErr := visit(term, termDocuments, termFrequencies); visitErr != nil {
			return visitErr
		}
	}
	return nil
}

func (s *storedSegmentReader) termPosting(field string, term []byte) (TermPosting, bool, error) {
	if absent, absentErr := s.termAbsent(field, term); absentErr != nil || absent {
		return TermPosting{}, false, absentErr
	}
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil || dictionary == nil {
		return TermPosting{}, false, dictionaryErr
	}
	return s.termPostingFrom(dictionary, term)
}

func (s *storedSegmentReader) termPostingFrom(dictionary termIndex, term []byte) (TermPosting, bool, error) {
	postingOffset, found, lookupErr := lookupTermPosting(dictionary, term)
	if lookupErr != nil {
		return TermPosting{}, false, lookupError(s.path, lookupErr)
	}
	if !found {
		return TermPosting{}, false, nil
	}
	if postingOffset&fstValueEncodingMask == fstValueEncodingOneHit {
		documentNumber := postingOffset & fstValueDocumentMask
		if documentNumber >= s.footer.documentCount {
			return TermPosting{}, false, corruptError("segment %q has an out-of-range single-hit posting", s.path)
		}
		return TermPosting{OneHit: true, DocumentNumber: documentNumber}, true, nil
	}
	if postingOffset&fstValueEncodingMask != 0 {
		return TermPosting{}, false, corruptError("segment %q has an unsupported posting encoding", s.path)
	}
	documents, frequencies, bitmap, postingErr := s.postingValuesAndBitmap(postingOffset)
	if postingErr != nil {
		return TermPosting{}, false, postingErr
	}
	return TermPosting{Bitmap: bitmap, Documents: documents, Frequencies: frequencies}, true, nil
}

func (s *storedSegmentReader) postingValues(postingOffset uint64) ([]uint64, []TermFrequency, error) {
	documents, frequencies, _, postingErr := s.postingValuesAndBitmap(postingOffset)
	return documents, frequencies, postingErr
}

func (s *storedSegmentReader) postingValuesAndBitmap(postingOffset uint64) ([]uint64, []TermFrequency, *roaringpkg.Bitmap, error) {
	if postingOffset&fstValueEncodingMask == fstValueEncodingOneHit {
		documentNumber := postingOffset & fstValueDocumentMask
		if documentNumber >= s.footer.documentCount {
			return nil, nil, nil, corruptError("segment %q has an out-of-range single-hit posting", s.path)
		}
		return []uint64{documentNumber}, []TermFrequency{{DocumentNumber: documentNumber, Frequency: 1}}, nil, nil
	}
	frequencyOffset, postings, decodeErr := s.decodePostingAt(postingOffset)
	if decodeErr != nil {
		return nil, nil, nil, decodeErr
	}
	documents := postings.ToArray()
	result := make([]uint64, len(documents))
	for documentIndex, document := range documents {
		result[documentIndex] = uint64(document)
	}
	if frequencyOffset == 0 {
		frequencies := make([]TermFrequency, len(documents))
		for documentIndex, document := range documents {
			frequencies[documentIndex] = TermFrequency{DocumentNumber: uint64(document), Frequency: 1}
		}
		return result, frequencies, postings, nil
	}
	frequencies, frequencyDecodeErr := s.decodeICEFrequencyStream(frequencyOffset, postingOffset, postings)
	if frequencyDecodeErr != nil {
		return nil, nil, nil, frequencyDecodeErr
	}
	return result, frequencies, postings, nil
}

// decodePostingAt validates and decodes the document bitmap of a general
// (non one-hit) posting, returning the offset of its frequency stream (zero
// when the posting has none) without decoding that stream.
//
//nolint:contextcheck // Legacy context-free maintenance path.
func (s *storedSegmentReader) decodePostingAt(postingOffset uint64) (uint64, *roaringpkg.Bitmap, error) {
	return s.decodePostingAtContext(context.Background(), postingOffset)
}

func (s *storedSegmentReader) decodePostingAtContext(ctx context.Context, postingOffset uint64) (uint64, *roaringpkg.Bitmap, error) {
	if postingOffset&fstValueEncodingMask != 0 {
		return 0, nil, corruptError("segment %q has an unsupported posting encoding", s.path)
	}
	if postingOffset >= s.footer.docValueOffset {
		return 0, nil, corruptError("segment %q has a posting outside its section", s.path)
	}
	cursor := postingOffset
	frequencyOffset, frequencyErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if frequencyErr != nil {
		return 0, nil, frequencyErr
	}
	locationOffset, locationErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if locationErr != nil {
		return 0, nil, locationErr
	}
	if locationOffset > 0 && frequencyOffset > 0 {
		if locationOffset > ^uint64(0)-frequencyOffset {
			return 0, nil, corruptError("segment %q has an overflowing posting detail offset", s.path)
		}
		locationOffset += frequencyOffset
	}
	if frequencyOffset > postingOffset || locationOffset > postingOffset {
		return 0, nil, corruptError("segment %q has a posting detail offset outside its section", s.path)
	}
	postingsLength, lengthErr := s.readUvarint(&cursor, s.footer.docValueOffset)
	if lengthErr != nil {
		return 0, nil, lengthErr
	}
	if postingsLength > s.maxPostingsLength() || postingsLength > s.footer.docValueOffset-cursor {
		return 0, nil, corruptError("segment %q has an oversized posting bitmap", s.path)
	}
	if err := query.ReserveAllocation(ctx, postingsLength*16+4096); err != nil {
		return 0, nil, err
	}
	postingsData, dataErr := s.readPostingBytes(cursor, postingsLength)
	if dataErr != nil {
		return 0, nil, dataErr
	}
	postings, decodeErr := decodePostingBitmap(ctx, postingsData)
	if decodeErr != nil {
		return 0, nil, corruptError("decode posting bitmap in segment %q", s.path, decodeErr)
	}
	if postings.GetCardinality() > s.footer.documentCount {
		return 0, nil, corruptError("segment %q has a posting bitmap with too many documents", s.path)
	}
	if !postings.IsEmpty() && uint64(postings.Maximum()) >= s.footer.documentCount {
		return 0, nil, corruptError("segment %q has an out-of-range posting document", s.path)
	}
	return frequencyOffset, postings, nil
}

func (s *storedSegmentReader) termPostingBitmapContext(ctx context.Context, field string, term []byte) (*roaringpkg.Bitmap, bool, error) {
	if absent, absentErr := s.termAbsent(field, term); absentErr != nil || absent {
		return nil, false, absentErr
	}
	dictionary, dictionaryErr := s.dictionary(field)
	if dictionaryErr != nil || dictionary == nil {
		return nil, false, dictionaryErr
	}
	postingOffset, found, lookupErr := lookupTermPosting(dictionary, term)
	if lookupErr != nil {
		return nil, false, lookupError(s.path, lookupErr)
	}
	if !found {
		return nil, false, nil
	}
	if postingOffset&fstValueEncodingMask == fstValueEncodingOneHit {
		documentNumber := postingOffset & fstValueDocumentMask
		if documentNumber >= s.footer.documentCount || documentNumber > math.MaxUint32 {
			return nil, false, corruptError("segment %q has an out-of-range single-hit posting", s.path)
		}
		if err := query.ReserveAllocation(ctx, 512); err != nil {
			return nil, false, err
		}
		return roaringpkg.BitmapOf(uint32(documentNumber)), true, nil
	}
	_, postings, decodeErr := s.decodePostingAtContext(ctx, postingOffset)
	if decodeErr != nil {
		return nil, false, decodeErr
	}
	return postings, true, nil
}

func (s *storedSegmentReader) decodeICEFrequencyStream(frequencyOffset, postingOffset uint64, postings *roaringpkg.Bitmap) ([]TermFrequency, error) {
	if frequencyOffset >= postingOffset {
		return nil, corruptError("segment %q has an invalid frequency stream offset", s.path)
	}
	cursor := frequencyOffset
	chunkCount, countErr := s.readUvarint(&cursor, postingOffset)
	if countErr != nil {
		return nil, countErr
	}
	if chunkCount == 0 || chunkCount > maxFrequencyChunkCount {
		return nil, corruptError("segment %q has an invalid frequency chunk count", s.path)
	}
	chunkSize, chunkErr := nativeICEChunkSize(s.footer.chunkMode, postings.GetCardinality(), s.footer.documentCount)
	if chunkErr != nil {
		return nil, chunkErr
	}
	expectedChunks := (s.footer.documentCount-1)/chunkSize + 1
	if chunkCount != expectedChunks {
		return nil, corruptError("segment %q has %d frequency chunks, want %d", s.path, chunkCount, expectedChunks)
	}
	offsets := make([]uint64, int(chunkCount))
	var previous uint64
	for chunkIndex := range offsets {
		offset, offsetErr := s.readUvarint(&cursor, postingOffset)
		if offsetErr != nil {
			return nil, offsetErr
		}
		if offset < previous || offset > postingOffset-cursor {
			return nil, corruptError("segment %q has invalid frequency chunk offsets", s.path)
		}
		offsets[chunkIndex] = offset
		previous = offset
	}
	dataStart := cursor
	if dataStart > postingOffset || previous > postingOffset-dataStart {
		return nil, corruptError("segment %q has frequency chunk data outside its posting section", s.path)
	}
	documents := postings.ToArray()
	result := make([]TermFrequency, 0, len(documents))
	documentIndex := 0
	for chunkIndex, endOffset := range offsets {
		startOffset := uint64(0)
		if chunkIndex > 0 {
			startOffset = offsets[chunkIndex-1]
		}
		chunkDocuments := make([]uint32, 0)
		for documentIndex < len(documents) && uint64(documents[documentIndex])/chunkSize == uint64(chunkIndex) {
			chunkDocuments = append(chunkDocuments, documents[documentIndex])
			documentIndex++
		}
		if endOffset == startOffset {
			if len(chunkDocuments) != 0 {
				return nil, corruptError("segment %q has no frequency data for chunk %d", s.path, chunkIndex)
			}
			continue
		}
		compressedLength := endOffset - startOffset
		if compressedLength > maxFrequencyCompressedSize {
			return nil, corruptError("segment %q has an oversized frequency chunk", s.path)
		}
		compressed, readErr := s.readBytes(dataStart+startOffset, compressedLength)
		if readErr != nil {
			return nil, readErr
		}
		decoded, decodeErr := decodeICEFrequencyChunk(compressed)
		if decodeErr != nil {
			return nil, corruptError("decode frequency chunk in segment %q: %w", s.path, decodeErr)
		}
		if len(decoded) > maxFrequencyDecodedSize {
			return nil, corruptError("segment %q has an oversized decoded frequency chunk", s.path)
		}
		decoder := byteDecoder{payload: decoded}
		for _, document := range chunkDocuments {
			encodedFrequency, frequencyErr := decoder.uvarint()
			if frequencyErr != nil {
				return nil, frequencyErr
			}
			frequency := encodedFrequency >> 1
			if frequency == 0 {
				return nil, corruptError("segment %q has an invalid term frequency", s.path)
			}
			if _, normErr := decoder.uvarint(); normErr != nil {
				return nil, normErr
			}
			result = append(result, TermFrequency{DocumentNumber: uint64(document), Frequency: frequency})
		}
		if decoder.remaining() != 0 {
			return nil, corruptError("segment %q has trailing frequency bytes in chunk %d", s.path, chunkIndex)
		}
	}
	if documentIndex != len(documents) {
		return nil, corruptError("segment %q has postings outside its frequency chunks", s.path)
	}
	return result, nil
}

func decodeICEFrequencyChunk(compressed []byte) (decoded []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("frequency chunk decoder panicked: %v", recovered)
		}
	}()
	decodedLength, lengthErr := s2.DecodedLen(compressed)
	if lengthErr != nil {
		return nil, lengthErr
	}
	if decodedLength < 0 || decodedLength > maxFrequencyDecodedSize {
		return nil, fmt.Errorf("decoded frequency chunk length %d exceeds limit", decodedLength)
	}
	decoded, decodeErr := s2.Decode(nil, compressed)
	if decodeErr != nil {
		return nil, decodeErr
	}
	if len(decoded) != decodedLength {
		return nil, fmt.Errorf("decoded frequency chunk length %d, want %d", len(decoded), decodedLength)
	}
	return decoded, nil
}

func (s *storedSegmentReader) unionPostings(ctx context.Context, selected *roaringpkg.Bitmap, postingsOffset uint64) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	switch postingsOffset & fstValueEncodingMask {
	case fstValueEncodingOneHit:
		documentNumber := postingsOffset & fstValueDocumentMask
		if documentNumber >= s.footer.documentCount {
			return corruptError("segment %q has an out-of-range single-hit posting", s.path)
		}
		if err := query.ReserveAllocationOnce(ctx, selected, 1024+4*(selected.GetSizeInBytes()+128)); err != nil {
			return err
		}
		selected.Add(uint32(documentNumber))
		return nil
	case 0:
		return s.unionGeneralPostings(ctx, selected, postingsOffset)
	default:
		return corruptError("segment %q has an unsupported posting encoding", s.path)
	}
}

func (s *storedSegmentReader) unionGeneralPostings(ctx context.Context, selected *roaringpkg.Bitmap, postingsOffset uint64) error {
	if postingsOffset >= s.footer.docValueOffset {
		return corruptError("segment %q has a posting outside its section", s.path)
	}
	postingsCursor := postingsOffset
	freqOffset, freqErr := s.readUvarint(&postingsCursor, s.footer.docValueOffset)
	if freqErr != nil {
		return freqErr
	}
	locationOffset, locationErr := s.readUvarint(&postingsCursor, s.footer.docValueOffset)
	if locationErr != nil {
		return locationErr
	}
	if locationOffset > 0 && freqOffset > 0 {
		if locationOffset > ^uint64(0)-freqOffset {
			return corruptError("segment %q has an overflowing posting detail offset", s.path)
		}
		locationOffset += freqOffset
	}
	if freqOffset > postingsOffset || locationOffset > postingsOffset {
		return corruptError("segment %q has a posting detail offset outside its section", s.path)
	}
	postingsLength, lengthErr := s.readUvarint(&postingsCursor, s.footer.docValueOffset)
	if lengthErr != nil {
		return lengthErr
	}
	if postingsLength > s.maxPostingsLength() || postingsLength > s.footer.docValueOffset-postingsCursor {
		return corruptError("segment %q has an oversized posting bitmap", s.path)
	}
	if err := query.ReserveAllocation(ctx, postingsLength*16+4096); err != nil {
		return err
	}
	postingsData := make([]byte, int(postingsLength))
	if readErr := s.readInto(postingsCursor, postingsData); readErr != nil {
		return readErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	postings, unmarshalErr := decodePostingBitmap(ctx, postingsData)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if unmarshalErr != nil {
		return corruptError("decode posting bitmap in segment %q", s.path, unmarshalErr)
	}
	if postings.GetCardinality() > s.footer.documentCount {
		return corruptError("segment %q has a posting bitmap with too many documents", s.path)
	}
	return unionPostingBitmap(ctx, selected, postings, s.footer.documentCount, s.path)
}

func unionPostingBitmap(ctx context.Context, selected, postings *roaringpkg.Bitmap, documentCount uint64, path string) error {
	if err := query.ReserveAllocationOnce(ctx, selected, 8192+4*(selected.GetSizeInBytes()+postings.GetCardinality())); err != nil {
		return err
	}
	if err := query.ReserveAllocation(ctx, selectionPostingBatchSize*4); err != nil {
		return err
	}
	iterator := postings.ManyIterator()
	documentNumbers := make([]uint32, selectionPostingBatchSize)
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		batchSize := iterator.NextMany(documentNumbers)
		if batchSize == 0 {
			return nil
		}
		if uint64(documentNumbers[batchSize-1]) >= documentCount {
			return corruptError("segment %q has an out-of-range posting document", path)
		}
		selected.AddMany(documentNumbers[:batchSize])
	}
}

func decodePostingBitmap(ctx context.Context, data []byte) (postings *roaringpkg.Bitmap, err error) {
	postings = roaringpkg.New()
	defer func() {
		if recovered := recover(); recovered != nil {
			postings = nil
			err = fmt.Errorf("posting bitmap decoder panicked: %v", recovered)
		}
	}()
	reader := &contextByteReader{ctx: ctx, reader: bytes.NewReader(data)}
	if _, readErr := postings.ReadFrom(reader); readErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, readErr
	}
	return postings, nil
}

type contextByteReader struct {
	ctx    context.Context
	reader *bytes.Reader
}

func (r *contextByteReader) Read(data []byte) (int, error) {
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return 0, ctxErr
	}
	if len(data) > selectionDecodeReadSize {
		data = data[:selectionDecodeReadSize]
	}
	return r.reader.Read(data)
}

func (s *storedSegmentReader) visitSelected(ctx context.Context, selected, deleted *roaringpkg.Bitmap, visit func(StoredDocument) error) error {
	iterator := selected.Iterator()
	var chunk []byte
	var loadedChunk uint64
	chunkLoaded := false
	for iterator.HasNext() {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		documentNumber := uint64(iterator.Next())
		if documentNumber >= s.footer.documentCount {
			return corruptError("segment %q selected an out-of-range document", s.path)
		}
		if deleted.Contains(uint32(documentNumber)) {
			continue
		}
		chunkIndex := documentNumber / storedDocumentsPerChunk
		if !chunkLoaded || loadedChunk != chunkIndex {
			loadedChunk = chunkIndex
			chunkLoaded = true
			var chunkErr error
			chunk, chunkErr = s.loadChunk(chunkIndex)
			if chunkErr != nil {
				return chunkErr
			}
		}
		document, documentErr := s.decodeDocument(documentNumber, chunk)
		if documentErr != nil {
			return documentErr
		}
		if visitErr := visit(document); visitErr != nil {
			return visitErr
		}
	}
	return nil
}

// OpenPromotedSegment opens the file an admitted segment was persisted to,
// as OpenSnapshotSegment does, for an owner promoting the segment's handle
// to it. promotion is the one that followed the segment's payload through
// PublishSnapshot. When the file opened is the very file written there, the
// new Reader takes over the term filters and term sets the admitted Reader
// already built rather than rebuilding them from the file; otherwise it
// adopts nothing, and its filters are built as for any segment.
func OpenPromotedSegment(path string, metadata SnapshotSegment, promotion *Promotion) (*Reader, error) {
	reader, openErr := OpenSnapshotSegment(path, metadata)
	if openErr != nil || promotion == nil || promotion.written == nil || promotion.source == nil {
		return reader, openErr
	}
	_ = reader.adoptTermFilters(promotion.written, promotion.source)
	return reader, nil
}

// adoptTermFilters copies source's term filters and term sets into r, whose
// one segment must be the file written -- identified by written -- from
// source's one in-memory segment. It takes a single snapshot of each of
// source's maps.
func (r *Reader) adoptTermFilters(written os.FileInfo, source *Reader) error {
	if useErr := r.use(); useErr != nil {
		return useErr
	}
	defer r.endUse()
	if useErr := source.use(); useErr != nil {
		return useErr
	}
	defer source.endUse()
	if len(r.segments) != 1 || len(source.segments) != 1 {
		return errAdoptDifferentSegment
	}
	if _, inMemory := source.segments[0].file.(*byteSegmentFile); !inMemory || source.segments[0].size != r.segments[0].size {
		return errAdoptDifferentSegment
	}
	file, ok := r.segments[0].file.(*fsSegmentFile)
	if !ok {
		return errAdoptDifferentSegment
	}
	if sameErr := file.sameAs(written); sameErr != nil {
		return errors.Join(errAdoptDifferentSegment, sameErr)
	}
	from, fromErr := source.storedReader(0)
	if fromErr != nil {
		return fromErr
	}
	to, toErr := r.storedReader(0)
	if toErr != nil {
		return toErr
	}
	if from.footer != to.footer {
		return errAdoptDifferentSegment
	}
	type entry struct{ field, value any }
	var filters, termSets []entry
	from.termFilters.Range(func(field, filter any) bool {
		filters = append(filters, entry{field, filter})
		return true
	})
	from.termSets.Range(func(field, terms any) bool {
		termSets = append(termSets, entry{field, terms})
		return true
	})
	for _, adopted := range filters {
		to.termFilters.LoadOrStore(adopted.field, adopted.value)
	}
	for _, adopted := range termSets {
		to.termSets.LoadOrStore(adopted.field, adopted.value)
	}
	return nil
}

var errAdoptDifferentSegment = errors.New("nativeice: adopting term filters from a different segment")

// PrepareTermFilter eagerly builds field's absent-term filter (the exact
// term set on a small segment, the bloom filter on a larger one) for this
// reader's one segment, so the first exact lookup against field after the
// segment is published does not pay to build it lazily. It is a no-op for a
// reader spanning more than one segment (a merged read view, not a single
// freshly constructed or reopened segment), since those callers build their
// own per-segment readers and warm each individually.
func (r *Reader) PrepareTermFilter(field string) error {
	if useErr := r.use(); useErr != nil {
		return useErr
	}
	defer r.endUse()
	if len(r.segments) != 1 {
		return nil
	}
	storedReader, err := r.storedReader(0)
	if err != nil {
		return err
	}
	_, err = storedReader.termAbsent(field, nil)
	return err
}
