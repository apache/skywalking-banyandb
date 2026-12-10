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

package sidx

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

// TestMergePartsDropsLegacyBinaryTagColumn merges an old-format part, written while trace
// binary tags were still copied into the sidx, with a new part that has no binary column.
// Issue apache/skywalking#14282 says old binary columns "disappear naturally as merges
// rewrite parts": the merged part must keep every row and its non-binary tags, and must not
// carry the binary column any more.
func TestMergePartsDropsLegacyBinaryTagColumn(t *testing.T) {
	oldPart := generateElements()
	oldPart.mustAppend(1, 100, []byte("old1"), []Tag{
		{Name: "service", Value: []byte("svc-old1"), ValueType: pbv1.ValueTypeStr},
		{Name: "data", Value: []byte{0x01, 0x02}, ValueType: pbv1.ValueTypeBinaryData},
	})
	oldPart.mustAppend(1, 300, []byte("old2"), []Tag{
		{Name: "service", Value: []byte("svc-old2"), ValueType: pbv1.ValueTypeStr},
		{Name: "data", Value: []byte{0x03, 0x04}, ValueType: pbv1.ValueTypeBinaryData},
	})
	newPart := generateElements()
	newPart.mustAppend(1, 200, []byte("new1"), []Tag{
		{Name: "service", Value: []byte("svc-new1"), ValueType: pbv1.ValueTypeStr},
	})
	newPart.mustAppend(1, 400, []byte("new2"), []Tag{
		{Name: "service", Value: []byte("svc-new2"), ValueType: pbv1.ValueTypeStr},
	})

	var pp []*partWrapper
	tmpPath, defFn := test.Space(require.New(t))
	defer func() {
		for _, pw := range pp {
			pw.release()
		}
		defFn()
	}()
	for _, es := range []*elements{oldPart, newPart} {
		mp := GenerateMemPart()
		mp.mustInitFromElements(es)
		pp = append(pp, newPartWrapper(mp, openMemPart(mp)))
	}

	closeCh := make(chan struct{})
	defer close(closeCh)
	s := &sidx{pm: protector.Nop{}}
	merged, mergeErr := s.mergeParts(fs.NewLocalFileSystem(), closeCh, pp, 1, tmpPath, nil)
	require.NoError(t, mergeErr)
	defer merged.release()

	for tagName := range merged.p.tagMetadata {
		require.NotEqual(t, "data", decodeTypedTag(tagName),
			"the merged part must not keep the legacy binary column %q", tagName)
	}

	pmi := &partMergeIter{}
	pmi.mustInitFromPart(merged.p)
	reader := &blockReader{}
	reader.init([]*partMergeIter{pmi})
	decoder := generateTagValuesDecoder()
	defer releaseTagValuesDecoder(decoder)

	var userKeys []int64
	var data, services []string
	for reader.nextBlockMetadata() {
		reader.loadBlockData(decoder)
		b := &reader.block.block
		for tagName, td := range b.tags {
			require.NotEqual(t, pbv1.ValueTypeBinaryData, td.valueType,
				"merged block must not carry the binary column %q", tagName)
		}
		_, hasBinary := b.tags["data"]
		require.False(t, hasBinary, "the legacy binary column must disappear when the merge rewrites the part")
		service, hasService := b.tags["service"]
		require.True(t, hasService)
		userKeys = append(userKeys, b.userKeys...)
		for i := range b.userKeys {
			data = append(data, string(b.data[i]))
			services = append(services, string(service.values[i].value))
		}
	}
	require.NoError(t, reader.error())
	require.Equal(t, []int64{100, 200, 300, 400}, userKeys)
	require.Equal(t, []string{"old1", "new1", "old2", "new2"}, data)
	require.Equal(t, []string{"svc-old1", "svc-new1", "svc-old2", "svc-new2"}, services)
}
