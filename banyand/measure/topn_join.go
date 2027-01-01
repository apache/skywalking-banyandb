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
	"encoding/binary"
	"slices"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
	"github.com/apache/skywalking-banyandb/pkg/pool"
)

const (
	// maxPooledTopNEntries bounds the scratch that a merge keeps for the next one.
	maxPooledTopNEntries = 1 << 13
	// maxTopNSources bounds the sources whose rankings a joined value keeps apart. It is far above the number of liaisons
	// that rank one group, each of which adds another source to a window only when it restarts.
	maxTopNSources = 32
	// topNSourcesFormat is the first byte of the stored sources. Sources of an unknown format are ignored.
	topNSourcesFormat = 1
	// minTopNSourceSize is the least size of a stored source: its ID, its version and the number of its entries.
	minTopNSourceSize = 8 + 8 + 1
)

// topNSource is a snapshot of a ranking. id tells which window instance of which liaison it was taken of. It is 0 if that
// is not known, as for results written by older versions. Only results of groups that several liaisons rank have sources.
type topNSource struct {
	id      uint64
	version int64
	// entries is the number of entries the value has of the snapshot. They are next to each other, in the order of the
	// sources.
	entries int
}

func (s topNSource) sameSnapshot(other topNSource) bool {
	return s.id == other.id && s.version == other.version
}

// appendSources appends the stored form of the sources: the format, their number, and each of them.
func appendSources(dst []byte, sources []topNSource) []byte {
	if len(sources) == 0 {
		return dst
	}
	dst = append(dst, topNSourcesFormat)
	dst = binary.AppendUvarint(dst, uint64(len(sources)))
	for _, source := range sources {
		dst = binary.BigEndian.AppendUint64(dst, source.id)
		dst = binary.BigEndian.AppendUint64(dst, uint64(source.version))
		dst = binary.AppendUvarint(dst, uint64(source.entries))
	}
	return dst
}

// readSources appends the sources that appendSources has written for a value of valuesCount entries. It appends none if
// src is not that: then nothing but the version of the row is known about the entries.
func readSources(dst []topNSource, src []byte, valuesCount int) []topNSource {
	if len(src) == 0 || src[0] != topNSourcesFormat {
		return dst
	}
	src = src[1:]
	count, n := binary.Uvarint(src)
	if n <= 0 || count > uint64(len(src)-n)/minTopNSourceSize {
		return dst
	}
	src = src[n:]
	sources := dst
	for range count {
		if len(src) < minTopNSourceSize {
			return dst
		}
		entries, size := binary.Uvarint(src[16:])
		if size <= 0 || entries > uint64(valuesCount) {
			return dst
		}
		sources = append(sources, topNSource{
			id: binary.BigEndian.Uint64(src), version: int64(binary.BigEndian.Uint64(src[8:])), entries: int(entries),
		})
		valuesCount -= int(entries)
		src = src[16+size:]
	}
	if len(src) > 0 || valuesCount > 0 {
		return dst
	}
	return sources
}

// MergeTopNBinaryValues joins two stored rankings of one group and window.
//
// A snapshot holds the complete ranking of its source, so the newest one of a source replaces the others: an entity it
// doesn't mention has left the ranking. This says nothing about the entities of another source. An entity which several
// sources have, because it moved between liaisons or a liaison restarted, keeps its newest value.
//
// The ranking of each source is kept whole. Cutting the joined one would drop entries that are needed again once a newer
// snapshot of another source holds worse values. So the number of entries depends on the number of sources, which is
// maxTopNSources at most, and not on the number of results that are joined. Entries whose source is not known are cut to
// the best topN. A query doesn't cut them: it passes MaxTopNValuesCount, which bounds any result.
//
// It compares and copies the entities in their stored form, because a merge doesn't need their tags.
func MergeTopNBinaryValues(
	left, right []byte, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder,
	leftVersion, rightVersion int64, fieldType databasev1.FieldType,
) ([]byte, error) {
	if fieldType == databasev1.FieldType_FIELD_TYPE_FLOAT {
		return joinRankings(topNJoinerFloatPool, left, right, topN, sort, decoder, leftVersion, rightVersion)
	}
	return joinRankings(topNJoinerIntPool, left, right, topN, sort, decoder, leftVersion, rightVersion)
}

// topNRun has the entries that one side of a join holds of a source. The slices view the decoded value.
type topNRun[K streaming.TopSortKey] struct {
	values   []K
	entities [][]byte
	// dropped marks the entries that are not part of the result.
	dropped []bool
	// topNSource counts the entries which are not dropped.
	topNSource
	side int
	// replaced tells that there is a newer snapshot of the source.
	replaced bool
}

func (r *topNRun[K]) drop(i int) {
	if !r.dropped[i] {
		r.dropped[i] = true
		r.entries--
	}
}

// topNPosition is the place of an entry.
type topNPosition struct {
	run   int32
	entry int32
}

// topNJoiner is the reusable scratch of a join. All of it but sources and dropped views the decoded values.
type topNJoiner[K streaming.TopSortKey] struct {
	positions map[string]topNPosition
	runs      []topNRun[K]
	ranked    []topNPosition
	sources   []topNSource
	dropped   []bool
	sort      modelv1.Sort
}

// add adds the runs of a side. The entities of a side are unique.
func (j *topNJoiner[K]) add(side int, value *TopNValue[K], rowVersion int64) {
	sources := value.sources
	if len(sources) == 0 {
		sources = []topNSource{{version: rowVersion, entries: len(value.values)}}
	}
	first := 0
	for _, source := range sources {
		end, marks := first+source.entries, len(j.dropped)
		j.dropped = append(j.dropped, make([]bool, source.entries)...)
		j.runs = append(j.runs, topNRun[K]{
			topNSource: source, side: side, values: value.values[first:end], entities: value.entityValuesBuf[first:end],
			dropped: j.dropped[marks:],
		})
		first = end
	}
}

// sortRuns puts the snapshots of a source next to each other, the newest one last.
func (j *topNJoiner[K]) sortRuns() {
	slices.SortFunc(j.runs, func(a, b topNRun[K]) int {
		return cmp.Or(cmp.Compare(a.id, b.id), cmp.Compare(a.version, b.version), cmp.Compare(a.side, b.side))
	})
}

func (j *topNJoiner[K]) markReplaced() {
	for i := len(j.runs) - 2; i >= 0; i-- {
		run, next := &j.runs[i], &j.runs[i+1]
		run.replaced = run.id != 0 && run.id == next.id && (next.replaced || next.version > run.version)
	}
}

// dropOlder keeps the newest entry of each entity that both sides have. A replaced snapshot takes part as well: if it has
// the newest entry, the entity has left that ranking, and the older values of other sources are outdated too.
func (j *topNJoiner[K]) dropOlder() {
	var runs, entries [2]int
	var only [2]topNSource
	for i := range j.runs {
		runs[j.runs[i].side]++
		only[j.runs[i].side] = j.runs[i].topNSource
	}
	// Two snapshots of one source need no comparison, because the newer one replaces the other.
	compared := func(run *topNRun[K]) bool {
		other := 1 - run.side
		return runs[other] > 1 || runs[other] == 1 && (run.id == 0 || run.id != only[other].id || run.version == only[other].version)
	}
	for i := range j.runs {
		if compared(&j.runs[i]) {
			entries[j.runs[i].side] += len(j.runs[i].values)
		}
	}
	if entries[0] == 0 || entries[1] == 0 {
		return
	}
	indexed := 0
	if entries[1] < entries[0] {
		indexed = 1
	}
	for i := range j.runs {
		if run := &j.runs[i]; run.side == indexed && compared(run) {
			for e, entity := range run.entities {
				j.positions[convert.BytesToString(entity)] = topNPosition{run: int32(i), entry: int32(e)}
			}
		}
	}
	for i := range j.runs {
		run := &j.runs[i]
		if run.side == indexed || !compared(run) {
			continue
		}
		for e, entity := range run.entities {
			position, ok := j.positions[convert.BytesToString(entity)]
			if !ok {
				continue
			}
			other := &j.runs[position.run]
			if j.compareAge(run, e, other, int(position.entry)) > 0 {
				other.drop(int(position.entry))
			} else {
				run.drop(e)
			}
		}
	}
}

// compareAge is positive if the entry of a is newer than the one of b. Equal versions don't tell, then the rest makes the
// choice independent of the order of the joins.
func (j *topNJoiner[K]) compareAge(a *topNRun[K], aEntry int, b *topNRun[K], bEntry int) int {
	return cmp.Or(cmp.Compare(a.version, b.version), j.compareRank(a.values[aEntry], b.values[bEntry]), cmp.Compare(a.id, b.id))
}

// compareRank is positive if a ranks before b.
func (j *topNJoiner[K]) compareRank(a, b K) int {
	if j.sort != modelv1.Sort_SORT_DESC {
		a, b = b, a
	}
	return cmp.Compare(a, b)
}

// limitSources drops the identity of the sources with the oldest snapshots, if there are too many.
func (j *topNJoiner[K]) limitSources() {
	j.sources = j.sources[:0]
	for i := range j.runs {
		if run := &j.runs[i]; run.id != 0 && !run.replaced && (i == 0 || !run.sameSnapshot(j.runs[i-1].topNSource)) {
			j.sources = append(j.sources, run.topNSource)
		}
	}
	excess := len(j.sources) - maxTopNSources
	if excess <= 0 {
		return
	}
	byAge := func(a, b topNSource) int { return cmp.Or(cmp.Compare(a.version, b.version), cmp.Compare(a.id, b.id)) }
	slices.SortFunc(j.sources, byAge)
	for i := range j.runs {
		if run := &j.runs[i]; !run.replaced && byAge(run.topNSource, j.sources[excess-1]) <= 0 {
			run.id = 0
		}
	}
	j.sortRuns()
}

// cut keeps the best entries, of all or only of those whose source is not known.
func (j *topNJoiner[K]) cut(limit int, all bool) {
	entries := 0
	for i := range j.runs {
		if run := &j.runs[i]; !run.replaced && (all || run.id == 0) {
			entries += run.entries
		}
	}
	if entries <= limit {
		return
	}
	j.ranked = slices.Grow(j.ranked[:0], entries)
	for i := range j.runs {
		if run := &j.runs[i]; !run.replaced && (all || run.id == 0) {
			for e, dropped := range run.dropped {
				if !dropped {
					j.ranked = append(j.ranked, topNPosition{run: int32(i), entry: int32(e)})
				}
			}
		}
	}
	slices.SortFunc(j.ranked, func(a, b topNPosition) int {
		left, right := &j.runs[a.run], &j.runs[b.run]
		return cmp.Or(j.compareRank(right.values[b.entry], left.values[a.entry]), bytes.Compare(left.entities[a.entry], right.entities[b.entry]))
	})
	for _, position := range j.ranked[limit:] {
		j.runs[position.run].drop(int(position.entry))
	}
}

// moveTo moves the remaining entries and their sources to value. An identified source stays even if it has no entry left:
// it still replaces the older snapshots that are not joined yet.
func (j *topNJoiner[K]) moveTo(value *TopNValue[K], rowVersion int64) {
	value.encodedEntities = true
	for i := range j.runs {
		run := &j.runs[i]
		if run.replaced || run.id == 0 && run.entries == 0 {
			continue
		}
		if last := len(value.sources) - 1; last >= 0 && value.sources[last].sameSnapshot(run.topNSource) {
			value.sources[last].entries += run.entries
		} else {
			value.sources = append(value.sources, run.topNSource)
		}
		if run.entries == len(run.values) {
			value.values = append(value.values, run.values...)
			value.entityValuesBuf = append(value.entityValuesBuf, run.entities...)
			continue
		}
		for e, dropped := range run.dropped {
			if !dropped {
				value.values = append(value.values, run.values[e])
				value.entityValuesBuf = append(value.entityValuesBuf, run.entities[e])
			}
		}
	}
	// The version of the row tells as much.
	if len(value.sources) == 1 && value.sources[0].sameSnapshot(topNSource{version: rowVersion}) {
		value.sources = value.sources[:0]
	}
}

// unchanged tells whether the result is just the value of the side.
func (j *topNJoiner[K]) unchanged(side int, value, joined *TopNValue[K]) bool {
	if len(joined.values) != len(value.values) || !slices.Equal(joined.sources, value.sources) {
		return false
	}
	for i := range j.runs {
		if run := &j.runs[i]; run.side != side && !run.replaced && run.entries > 0 {
			return false
		}
	}
	return true
}

func joinRankings[K streaming.TopSortKey](
	joiners *pool.Synced[*topNJoiner[K]], left, right []byte, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder,
	leftVersion, rightVersion int64,
) ([]byte, error) {
	joiner := generateTopNJoiner(joiners)
	defer releaseTopNJoiner(joiners, joiner)
	joiner.sort = sort
	values := [2]*TopNValue[K]{GenerateTopNValue[K](), GenerateTopNValue[K]()}
	defer ReleaseTopNValue(values[0])
	defer ReleaseTopNValue(values[1])
	joined := GenerateTopNValue[K]()
	defer ReleaseTopNValue(joined)

	// Both rankings stay in the decoder's buffer until the result is written.
	decoder.Reset()
	sides, versions := [2][]byte{left, right}, [2]int64{leftVersion, rightVersion}
	hasValidData := false
	for side, value := range values {
		if err := value.unmarshalEncodedEntities(sides[side], decoder); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal a topN value, ignoring it")
			continue
		}
		if !hasValidData {
			joined.setMetadata(value.valueName, value.entityTagNames)
			hasValidData = true
		}
		joiner.add(side, value, versions[side])
	}
	if !hasValidData {
		return []byte{}, nil
	}
	joiner.sortRuns()
	joiner.markReplaced()
	joiner.dropOlder()
	joiner.limitSources()
	joiner.cut(min(max(int(topN), 1), maxTopNValuesCount), false)
	joiner.cut(maxTopNValuesCount, true)
	joiner.moveTo(joined, max(leftVersion, rightVersion))
	for side, value := range values {
		if joiner.unchanged(side, value, joined) {
			return bytes.Clone(sides[side]), nil
		}
	}
	return joined.marshal(make([]byte, 0, (len(left)+len(right))*len(joined.values)/max(len(joiner.dropped), 1)+64))
}

func generateTopNJoiner[K streaming.TopSortKey](joiners *pool.Synced[*topNJoiner[K]]) *topNJoiner[K] {
	if v := joiners.Get(); v != nil {
		return v
	}
	return &topNJoiner[K]{positions: make(map[string]topNPosition)}
}

func releaseTopNJoiner[K streaming.TopSortKey](joiners *pool.Synced[*topNJoiner[K]], j *topNJoiner[K]) {
	// There is a mark for each entry of both sides, so nothing else in the scratch is larger.
	if cap(j.dropped) > maxPooledTopNEntries {
		*j = topNJoiner[K]{positions: make(map[string]topNPosition)}
	}
	// Drop the views of the decoded values.
	clear(j.positions)
	clear(j.runs)
	j.runs = j.runs[:0]
	j.dropped = j.dropped[:0]
	joiners.Put(j)
}

var (
	topNJoinerIntPool   = pool.Register[*topNJoiner[int64]]("measure-topNJoinerInt")
	topNJoinerFloatPool = pool.Register[*topNJoiner[float64]]("measure-topNJoinerFloat")
)
