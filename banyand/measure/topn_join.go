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

package measure

import (
	"bytes"
	"cmp"
	"slices"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
	"github.com/apache/skywalking-banyandb/pkg/pool"
)

// maxPooledTopNEntries bounds the scratch that a merge keeps for the next one.
const maxPooledTopNEntries = 1 << 13

// topNVersions tells how recent the entries of a TopN value are.
type topNVersions struct {
	// entries has the version of each entry of a joined value, whose entries come from several rows.
	entries []int64
	// row is the version of all the entries of a value that is not joined.
	row int64
}

func (v topNVersions) at(i int) int64 {
	if i < len(v.entries) {
		return v.entries[i]
	}
	return v.row
}

// joinTopNValues joins two stored rankings of one group and window into one of at most topN entries, and returns the
// version of each of its entries. The newest value of an entity wins. It compares and copies the entities in their
// stored form, because a compaction doesn't need their tags.
func joinTopNValues(
	left, right []byte, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder,
	leftVersions, rightVersions topNVersions, fieldType databasev1.FieldType,
) ([]byte, []int64, error) {
	if fieldType == databasev1.FieldType_FIELD_TYPE_FLOAT {
		return joinRankings(topNJoinerFloatPool, left, right, topN, sort, decoder, leftVersions, rightVersions)
	}
	return joinRankings(topNJoinerIntPool, left, right, topN, sort, decoder, leftVersions, rightVersions)
}

type rankedEntity[K streaming.TopSortKey] struct {
	val     K
	entity  []byte
	version int64
}

// topNJoiner is the reusable scratch of a join. Its entries and keys view the decoder's buffer.
type topNJoiner[K streaming.TopSortKey] struct {
	positions map[string]int
	entries   []rankedEntity[K]
}

// add adds the entries of a ranking. An entry replaces one of the same entity unless it is older.
func (j *topNJoiner[K]) add(value *TopNValue[K], versions topNVersions) {
	for i := len(value.values) - 1; i >= 0; i-- {
		entry := rankedEntity[K]{entity: value.entityValuesBuf[i], val: value.values[i], version: versions.at(i)}
		key := convert.BytesToString(entry.entity)
		if pos, ok := j.positions[key]; ok {
			if entry.version >= j.entries[pos].version {
				j.entries[pos] = entry
			}
			continue
		}
		j.positions[key] = len(j.entries)
		j.entries = append(j.entries, entry)
	}
}

// best returns the best entries, at most limit, the worst of them first.
func (j *topNJoiner[K]) best(limit int, sort modelv1.Sort) []rankedEntity[K] {
	slices.SortFunc(j.entries, func(a, b rankedEntity[K]) int {
		if sort != modelv1.Sort_SORT_DESC {
			a, b = b, a
		}
		if c := cmp.Compare(a.val, b.val); c != 0 {
			return c
		}
		return bytes.Compare(a.entity, b.entity)
	})
	return j.entries[len(j.entries)-min(len(j.entries), limit):]
}

func joinRankings[K streaming.TopSortKey](
	joiners *pool.Synced[*topNJoiner[K]], left, right []byte, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder,
	leftVersions, rightVersions topNVersions,
) ([]byte, []int64, error) {
	joiner := generateTopNJoiner(joiners)
	defer releaseTopNJoiner(joiners, joiner)
	value, joined := GenerateTopNValue[K](), GenerateTopNValue[K]()
	defer ReleaseTopNValue(value)
	defer ReleaseTopNValue(joined)

	// The older row goes first, so that the newer one wins if the versions of an entity are equal.
	if leftVersions.row > rightVersions.row {
		left, right = right, left
		leftVersions, rightVersions = rightVersions, leftVersions
	}
	// Both rankings stay in the decoder's buffer until the result is written.
	decoder.Reset()
	hasValidData := false
	for _, side := range []struct {
		data     []byte
		versions topNVersions
	}{{data: left, versions: leftVersions}, {data: right, versions: rightVersions}} {
		value.Reset()
		if err := value.unmarshalEncodedEntities(side.data, decoder); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal a topN value, ignoring it")
			continue
		}
		if !hasValidData {
			joined.setMetadata(value.valueName, value.entityTagNames)
			hasValidData = true
		}
		joiner.add(value, side.versions)
	}
	if !hasValidData {
		return []byte{}, nil, nil
	}

	// Cut only now that each entity has its newest value: an entry that is cut earlier can't correct an older one.
	// Never write more entries than Unmarshal accepts.
	entries := joiner.best(min(max(int(topN), 1), maxTopNValuesCount), sort)
	versions := make([]int64, len(entries))
	joined.encodedEntities = true
	for i := range entries {
		joined.values = append(joined.values, entries[i].val)
		joined.entityValuesBuf = append(joined.entityValuesBuf, entries[i].entity)
		versions[i] = entries[i].version
	}
	data, err := joined.marshal(make([]byte, 0, max(len(left), len(right))))
	return data, versions, err
}

func generateTopNJoiner[K streaming.TopSortKey](joiners *pool.Synced[*topNJoiner[K]]) *topNJoiner[K] {
	if v := joiners.Get(); v != nil {
		return v
	}
	return &topNJoiner[K]{positions: make(map[string]int)}
}

func releaseTopNJoiner[K streaming.TopSortKey](joiners *pool.Synced[*topNJoiner[K]], j *topNJoiner[K]) {
	if len(j.entries) > maxPooledTopNEntries {
		*j = topNJoiner[K]{positions: make(map[string]int)}
	}
	// Drop the views of the decoder's buffer.
	clear(j.positions)
	clear(j.entries)
	j.entries = j.entries[:0]
	joiners.Put(j)
}

var (
	topNJoinerIntPool   = pool.Register[*topNJoiner[int64]]("measure-topNJoinerInt")
	topNJoinerFloatPool = pool.Register[*topNJoiner[float64]]("measure-topNJoinerFloat")
)
