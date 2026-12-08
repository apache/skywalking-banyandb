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

package document

import (
	"bytes"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
)

// SegResult is one segment's search result and the position the merge has reached in it.
type SegResult struct {
	SortedValues [][]byte
	storage.SeriesData
	I int
}

// MultiValueRow returns the multi-value fields of one row, or nil when the search kept none.
func (sr *SegResult) MultiValueRow(row int) map[string][][]byte {
	if sr.MultiValueFields == nil {
		return nil
	}
	return sr.MultiValueFields[row]
}

// MultiValues returns the values of one multi-value field at one row.
func (sr *SegResult) MultiValues(row int, field string) [][]byte {
	return sr.MultiValueRow(row)[field]
}

// Remove drops the row at i from the result and the merge position.
func (sr *SegResult) Remove(i int) {
	if sr.MultiValueFields != nil {
		sr.MultiValueFields = append(sr.MultiValueFields[:i], sr.MultiValueFields[i+1:]...)
	}
	sr.SeriesList = append(sr.SeriesList[:i], sr.SeriesList[i+1:]...)
	if sr.Fields != nil {
		sr.Fields = append(sr.Fields[:i], sr.Fields[i+1:]...)
	}
	sr.Timestamps = append(sr.Timestamps[:i], sr.Timestamps[i+1:]...)
	sr.Versions = append(sr.Versions[:i], sr.Versions[i+1:]...)
	if sr.TimestampSet != nil {
		sr.TimestampSet = append(sr.TimestampSet[:i], sr.TimestampSet[i+1:]...)
	}
	if sr.VersionSet != nil {
		sr.VersionSet = append(sr.VersionSet[:i], sr.VersionSet[i+1:]...)
	}
	if sr.SortedValues != nil {
		sr.SortedValues = append(sr.SortedValues[:i], sr.SortedValues[i+1:]...)
	}
}

// SegResultHeap is a heap of segment results ordered by the current row.
type SegResultHeap struct {
	Results  []*SegResult
	SortDesc bool
}

func (h *SegResultHeap) Len() int { return len(h.Results) }

func (h *SegResultHeap) Less(i, j int) bool {
	if i >= len(h.Results) || j >= len(h.Results) {
		return false
	}
	if h.Results[i] == nil || h.Results[j] == nil {
		return false
	}
	if h.Results[i].I >= len(h.Results[i].SeriesList) || h.Results[j].I >= len(h.Results[j].SeriesList) {
		return false
	}

	if h.Results[i].SortedValues == nil || h.Results[j].SortedValues == nil {
		if h.SortDesc {
			return h.Results[i].SeriesList[h.Results[i].I].ID > h.Results[j].SeriesList[h.Results[j].I].ID
		}
		return h.Results[i].SeriesList[h.Results[i].I].ID < h.Results[j].SeriesList[h.Results[j].I].ID
	}

	if h.Results[i].I >= len(h.Results[i].SortedValues) || h.Results[j].I >= len(h.Results[j].SortedValues) {
		if h.SortDesc {
			return h.Results[i].SeriesList[h.Results[i].I].ID > h.Results[j].SeriesList[h.Results[j].I].ID
		}
		return h.Results[i].SeriesList[h.Results[i].I].ID < h.Results[j].SeriesList[h.Results[j].I].ID
	}

	cmp := bytes.Compare(h.Results[i].SortedValues[h.Results[i].I], h.Results[j].SortedValues[h.Results[j].I])
	if h.SortDesc {
		return cmp > 0
	}
	return cmp < 0
}

func (h *SegResultHeap) Swap(i, j int) { h.Results[i], h.Results[j] = h.Results[j], h.Results[i] }

func (h *SegResultHeap) Push(x interface{}) {
	h.Results = append(h.Results, x.(*SegResult))
}

func (h *SegResultHeap) Pop() interface{} {
	old := h.Results
	n := len(old)
	x := old[n-1]
	h.Results = old[0 : n-1]
	return x
}
