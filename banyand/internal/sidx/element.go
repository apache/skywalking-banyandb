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

// Package sidx provides secondary index functionality for BanyanDB, including
// element management, pooling, and sorting capabilities for efficient data storage
// and retrieval operations.
package sidx

import (
	"bytes"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
)

// tag represents an individual tag (not tag family like stream).
type tag struct {
	name      string
	value     []byte
	valueArr  [][]byte
	valueType pbv1.ValueType
}

// elements is a collection of elements optimized for batch operations.
type elements struct {
	seriesIDs []common.SeriesID // Pooled slice
	userKeys  []int64           // Pooled slice (replaces timestamps)
	data      [][]byte          // Pooled slice of slices
	tags      [][]*tag          // Pooled slice of tag pointer slices
}

// reset clears tag for reuse.
func (t *tag) reset() {
	t.name = ""
	t.value = nil
	t.valueArr = nil
	t.valueType = pbv1.ValueTypeUnknown
}

// reserveArrayRows accounts for the element slices and the matcher's typed values
// before either is built. The decoded rows themselves are covered by the block charge.
func reserveArrayRows(td *tagData, reserve func(uint64) error) error {
	if td.valueType != pbv1.ValueTypeStrArr && td.valueType != pbv1.ValueTypeInt64Arr {
		return nil
	}
	for i, src := range td.tmpBytes {
		if len(src) == 0 {
			continue
		}
		// Each []byte header occupies 24 bytes and each converted int64 occupies 8.
		count := len(src) / 8
		size := uint64(count) * (24 + 8)
		if td.valueType == pbv1.ValueTypeStrArr {
			// Escaped delimiters make this a conservative upper bound. Include the
			// string headers and copied text, plus the unescape buffer when needed.
			count = bytes.Count(src, []byte{encoding.EntityDelimiter})
			size = uint64(count)*(24+16) + uint64(len(src))
			if bytes.IndexByte(src, encoding.Escape) >= 0 {
				size += uint64(len(src))
			}
		}
		if err := reserve(size); err != nil {
			return err
		}
		td.values[i].valueArr = make([][]byte, 0, count)
	}
	return nil
}

func unmarshalTag(dest [][]byte, src []byte, valueType pbv1.ValueType) ([][]byte, error) {
	if valueType == pbv1.ValueTypeInt64Arr {
		for i := 0; i < len(src); i += 8 {
			dest = append(dest, src[i:i+8])
		}
		return dest, nil
	}
	if valueType == pbv1.ValueTypeStrArr {
		var (
			end  int
			next int
			err  error
		)
		buf := src
		if bytes.IndexByte(src, encoding.Escape) >= 0 {
			buf = bytes.Clone(src)
		}
		for idx := 0; idx < len(buf); idx = next {
			end, next, err = encoding.UnmarshalVarArray(buf, idx)
			if err != nil {
				return nil, err
			}
			dest = append(dest, buf[idx:end])
		}
		return dest, nil
	}
	dest = append(dest, src)
	return dest, nil
}

// reset elements collection for pooling.
func (e *elements) reset() {
	e.seriesIDs = e.seriesIDs[:0]
	e.userKeys = e.userKeys[:0]
	// Reset data slices
	for i := range e.data {
		e.data[i] = nil
	}
	e.data = e.data[:0]
	// Reset tag slices and release tag pointers to pool
	for i := range e.tags {
		for j := range e.tags[i] {
			releaseTag(e.tags[i][j])
		}
		e.tags[i] = e.tags[i][:0]
	}
	e.tags = e.tags[:0]
}

// size returns the size of the tag in bytes.
func (t *tag) size() int {
	size := len(t.name) + 1 // +1 for valueType
	if t.valueArr != nil {
		for _, v := range t.valueArr {
			size += len(v)
		}
	} else {
		size += len(t.value)
	}
	return size
}

// size returns the total size of all elements.
func (e *elements) size() int {
	size := len(e.seriesIDs) * 8
	size += len(e.userKeys) * 8
	for i := range e.data {
		size += len(e.data[i])
	}
	for i := range e.tags {
		for j := range e.tags[i] {
			size += e.tags[i][j].size()
		}
	}
	return size
}

// Implement sort.Interface for elements.
func (e *elements) Len() int {
	return len(e.seriesIDs)
}

func (e *elements) Less(i, j int) bool {
	if e.seriesIDs[i] != e.seriesIDs[j] {
		return e.seriesIDs[i] < e.seriesIDs[j]
	}
	return e.userKeys[i] < e.userKeys[j] // Pure numerical comparison
}

func (e *elements) Swap(i, j int) {
	e.seriesIDs[i], e.seriesIDs[j] = e.seriesIDs[j], e.seriesIDs[i]
	e.userKeys[i], e.userKeys[j] = e.userKeys[j], e.userKeys[i]
	e.data[i], e.data[j] = e.data[j], e.data[i]
	e.tags[i], e.tags[j] = e.tags[j], e.tags[i]
}

var (
	elementsPool = pool.Register[*elements]("sidx-elements")
	tagPool      = pool.Register[*tag]("sidx-tag")
)

// generateElements gets elements collection from pool.
func generateElements() *elements {
	v := elementsPool.Get()
	if v == nil {
		return &elements{}
	}
	return v
}

// releaseElements returns elements to pool after reset.
func releaseElements(e *elements) {
	if e == nil {
		return
	}
	e.reset()
	elementsPool.Put(e)
}

// generateTag gets a tag from pool.
func generateTag() *tag {
	v := tagPool.Get()
	if v == nil {
		return &tag{}
	}
	return v
}

// releaseTag returns tag to pool after reset.
func releaseTag(t *tag) {
	if t == nil {
		return
	}
	t.reset()
	tagPool.Put(t)
}

// mustAppend adds a new element to the collection.
func (e *elements) mustAppend(seriesID common.SeriesID, userKey int64, data []byte, tags []Tag) {
	e.seriesIDs = append(e.seriesIDs, seriesID)
	e.userKeys = append(e.userKeys, userKey)

	// Copy data
	dataCopy := make([]byte, len(data))
	copy(dataCopy, data)
	e.data = append(e.data, dataCopy)

	// Convert and copy tags using generateTag()
	elementTags := make([]*tag, 0, len(tags))
	for _, t := range tags {
		newTag := generateTag()
		newTag.name = t.Name
		if t.ValueArr != nil {
			newTag.valueArr = make([][]byte, len(t.ValueArr))
			for i, v := range t.ValueArr {
				newTag.valueArr[i] = append(newTag.valueArr[i][:0], v...)
			}
		} else {
			newTag.value = append(newTag.value[:0], t.Value...)
		}
		newTag.valueType = t.ValueType
		elementTags = append(elementTags, newTag)
	}
	e.tags = append(e.tags, elementTags)
}
