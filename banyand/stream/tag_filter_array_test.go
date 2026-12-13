// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package stream

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/posting"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

// testHavingFilter mirrors logicalstream's HAVING node: an AND of eq nodes, one
// per element, so a block is skipped as soon as any element is reported absent.
type testHavingFilter struct {
	name   string
	values []string
}

func (f testHavingFilter) String() string {
	return "having(" + f.name + ", [" + strings.Join(f.values, ",") + "])"
}

func (testHavingFilter) Execute(_ index.GetSearcher, _ common.SeriesID, _ *index.RangeOpts) (posting.List, posting.List, error) {
	return nil, nil, nil
}

func (f testHavingFilter) ShouldSkip(tagFamilyFilters index.FilterOp) (bool, error) {
	for _, v := range f.values {
		if !tagFamilyFilters.Eq(f.name, v) {
			return true, nil
		}
	}
	return false, nil
}

// buildStrArrMemPart writes one block of series 1 whose indexed string-array
// tag holds the given rows.
func buildStrArrMemPart(rows [][]string) *memPart {
	tagFamilies := make([][]tagValues, len(rows))
	timestamps := make([]int64, len(rows))
	elementIDs := make([]uint64, len(rows))
	for i, row := range rows {
		arr := make([][]byte, len(row))
		for j, v := range row {
			arr[j] = []byte(v)
		}
		tagFamilies[i] = []tagValues{{
			tag: "default",
			values: []*tagValue{
				{tag: "arrTag", valueType: pbv1.ValueTypeStrArr, valueArr: arr, indexed: true},
			},
		}}
		timestamps[i] = int64(i + 1)
		elementIDs[i] = uint64(i + 1)
	}
	mp := generateMemPart()
	mp.reset()
	bsw := generateBlockWriter()
	bsw.MustInitForMemPart(mp)
	bsw.MustWriteElements(1, timestamps, elementIDs, tagFamilies)
	bsw.Flush(&mp.partMetadata, &mp.tagType)
	releaseBlockWriter(bsw)
	return mp
}

func Test_partIter_blockFilterHavingOnStrArrTag(t *testing.T) {
	// Few distinct arrays: the tag column is dictionary encoded and no bloom
	// filter is written.
	lowCardinality := [][]string{{"a", "b"}, {"b", "c"}, {"a", "b"}, {"c"}}
	// More than 256 distinct arrays: the column falls back to plain encoding
	// and a bloom filter over the elements is written.
	highCardinality := make([][]string, 300)
	for i := range highCardinality {
		highCardinality[i] = []string{"a", fmt.Sprintf("v%d", i)}
	}

	tests := []struct {
		name     string
		rows     [][]string
		values   []string
		wantSkip bool
	}{
		{name: "dictionary: one element present", rows: lowCardinality, values: []string{"a"}},
		{name: "dictionary: all elements of one row", rows: lowCardinality, values: []string{"b", "c"}},
		{name: "dictionary: element absent", rows: lowCardinality, values: []string{"z"}, wantSkip: true},
		{name: "bloom: element present", rows: highCardinality, values: []string{"v7"}},
		{name: "bloom: element absent", rows: highCardinality, values: []string{"zzz"}, wantSkip: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := testHavingFilter{name: "arrTag", values: tt.values}
			verifyPart := func(p *part) {
				defer p.close()
				bma := generateBlockMetadataArray()
				defer releaseBlockMetadataArray(bma)
				pi := partIter{}
				pi.init(bma, p, []common.SeriesID{1}, 0, int64(len(tt.rows)+1), filter)
				yielded := 0
				for pi.nextBlock() {
					yielded++
				}
				require.NoError(t, pi.error())
				if tt.wantSkip {
					require.Zero(t, yielded, "block should be skipped")
				} else {
					require.Equal(t, 1, yielded, "block holding a matching row was skipped")
				}
			}

			mp := buildStrArrMemPart(tt.rows)
			verifyPart(openMemPart(mp))

			tmpDir, defFn := test.Space(require.New(t))
			defer defFn()
			fileSystem := fs.NewLocalFileSystem()
			mp.mustFlush(fileSystem, partPath(tmpDir, 1))
			releaseMemPart(mp)
			verifyPart(mustOpenFilePart(1, tmpDir, fileSystem))
		})
	}
}
