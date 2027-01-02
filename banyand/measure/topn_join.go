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

const (
	// maxPooledTopNEntries bounds the scratch that a merge keeps for the next one.
	maxPooledTopNEntries = 1 << 13
	// maxTopNRankings bounds the rankings that a joined row tells apart. It is far above the number of liaisons that rank
	// a group. Each of them adds another one to a window only when it restarts.
	maxTopNRankings = 64
)

// TopNRanking tells which liaison ranked some entries of a TopN result, and when. It is only stored for the groups that
// several liaisons can rank.
type TopNRanking struct {
	// ID identifies the window state the entries were ranked in. It is empty if that is not known.
	ID string `json:"id,omitempty"`
	// Version is the version of the result the entries come from. It is 0 in a row which is not joined: then the row has
	// only this ranking, and its version.
	Version int64 `json:"version,omitempty"`
	// Entries is the number of entries the ranking has in the row. They are next to each other, in the order of the rankings.
	Entries int `json:"entries,omitempty"`
}

// topNRow is a stored TopN result.
type topNRow struct {
	rankings []TopNRanking
	data     []byte
	version  int64
}

// joinTopNValues joins two stored results of one group and window into one of at most topN entries, and returns the
// rankings its entries belong to.
//
// A result has the whole ranking of its liaison, so a newer one of the same ranking replaces the older one: an entity it
// doesn't have has left the ranking. Different rankings are merged, and an entity in several of them keeps its newest value.
//
// It compares and copies the entities in their stored form, because a merge doesn't need their tags.
func joinTopNValues(
	left, right topNRow, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder, fieldType databasev1.FieldType,
) ([]byte, []TopNRanking, error) {
	if fieldType == databasev1.FieldType_FIELD_TYPE_FLOAT {
		return joinRankings(topNJoinerFloatPool, left, right, topN, sort, decoder)
	}
	return joinRankings(topNJoinerIntPool, left, right, topN, sort, decoder)
}

// topNRun has the entries of a ranking in a row. The slices view the decoded value. An entry without an entity is dropped.
type topNRun[K streaming.TopSortKey] struct {
	values   []K
	entities [][]byte
	TopNRanking
	replaced bool
}

type topNPosition struct {
	run   int32
	entry int32
}

// topNJoiner is the reusable scratch of a join. Its runs and keys view the decoded values.
type topNJoiner[K streaming.TopSortKey] struct {
	positions map[string]topNPosition
	runs      []topNRun[K]
	ranked    []topNPosition
}

// add adds the runs of a row.
func (j *topNJoiner[K]) add(value *TopNValue[K], row topNRow) {
	rankings, entries := row.rankings, 0
	for _, ranking := range rankings {
		entries += max(ranking.Entries, 0)
	}
	switch {
	case len(rankings) == 1 && rankings[0].Version == 0:
		rankings = []TopNRanking{{ID: rankings[0].ID, Version: row.version, Entries: len(value.values)}}
	case entries != len(value.values):
		rankings = []TopNRanking{{Version: row.version, Entries: len(value.values)}}
	}
	first := 0
	for _, ranking := range rankings {
		end := first + max(ranking.Entries, 0)
		j.runs = append(j.runs, topNRun[K]{TopNRanking: ranking, values: value.values[first:end], entities: value.entityValuesBuf[first:end]})
		first = end
	}
}

// dropReplaced drops the runs for which there is a newer one of the same ranking.
func (j *topNJoiner[K]) dropReplaced() {
	for i := range j.runs {
		run := &j.runs[i]
		run.replaced = run.ID != "" && slices.ContainsFunc(j.runs, func(other topNRun[K]) bool {
			return other.ID == run.ID && other.Version > run.Version
		})
	}
	j.runs = slices.DeleteFunc(j.runs, func(run topNRun[K]) bool { return run.replaced })
}

// dropOlder keeps the newest entry of each entity, and returns the number of entities.
func (j *topNJoiner[K]) dropOlder() int {
	for r := range j.runs {
		run := &j.runs[r]
		for e, entity := range run.entities {
			key := convert.BytesToString(entity)
			if kept, ok := j.positions[key]; ok {
				other := &j.runs[kept.run]
				if run.Version < other.Version {
					run.entities[e] = nil
					continue
				}
				other.entities[kept.entry] = nil
			}
			j.positions[key] = topNPosition{run: int32(r), entry: int32(e)}
		}
	}
	return len(j.positions)
}

// cut keeps the best entries, at most limit.
func (j *topNJoiner[K]) cut(limit int, sort modelv1.Sort) {
	for r := range j.runs {
		for e, entity := range j.runs[r].entities {
			if entity != nil {
				j.ranked = append(j.ranked, topNPosition{run: int32(r), entry: int32(e)})
			}
		}
	}
	slices.SortFunc(j.ranked, func(a, b topNPosition) int {
		left, right := &j.runs[a.run], &j.runs[b.run]
		byValue := cmp.Compare(right.values[b.entry], left.values[a.entry])
		if sort != modelv1.Sort_SORT_DESC {
			byValue = -byValue
		}
		if byValue != 0 {
			return byValue
		}
		return bytes.Compare(left.entities[a.entry], right.entities[b.entry])
	})
	for _, position := range j.ranked[limit:] {
		j.runs[position.run].entities[position.entry] = nil
	}
}

// limitRankings forgets which ranking the oldest runs belong to, if there are too many.
func (j *topNJoiner[K]) limitRankings() {
	if len(j.runs) <= maxTopNRankings {
		return
	}
	slices.SortStableFunc(j.runs, func(a, b topNRun[K]) int { return cmp.Compare(b.Version, a.Version) })
	oldest := j.runs[maxTopNRankings-1:]
	for i := range oldest {
		oldest[i].TopNRanking = TopNRanking{Version: oldest[0].Version}
	}
}

// moveTo appends the remaining entries to value and returns their rankings. A known ranking stays even without an entry,
// because it still replaces the older results that are not joined yet.
func (j *topNJoiner[K]) moveTo(value *TopNValue[K]) []TopNRanking {
	rankings := make([]TopNRanking, 0, min(len(j.runs), maxTopNRankings))
	for r := range j.runs {
		run := &j.runs[r]
		first := len(value.values)
		for e, entity := range run.entities {
			if entity != nil {
				value.values = append(value.values, run.values[e])
				value.entityValuesBuf = append(value.entityValuesBuf, entity)
			}
		}
		entries := len(value.values) - first
		if entries == 0 && (run.ID == "" || slices.ContainsFunc(rankings, func(other TopNRanking) bool { return other.ID == run.ID })) {
			continue
		}
		if run.ID == "" {
			if last := len(rankings) - 1; last >= 0 && rankings[last].ID == "" && rankings[last].Version == run.Version {
				rankings[last].Entries += entries
				continue
			}
		}
		rankings = append(rankings, TopNRanking{ID: run.ID, Version: run.Version, Entries: entries})
	}
	return rankings
}

func joinRankings[K streaming.TopSortKey](
	joiners *pool.Synced[*topNJoiner[K]], left, right topNRow, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder,
) ([]byte, []TopNRanking, error) {
	joiner := generateTopNJoiner(joiners)
	defer releaseTopNJoiner(joiners, joiner)
	values := [2]*TopNValue[K]{GenerateTopNValue[K](), GenerateTopNValue[K]()}
	defer ReleaseTopNValue(values[0])
	defer ReleaseTopNValue(values[1])
	joined := GenerateTopNValue[K]()
	defer ReleaseTopNValue(joined)

	// Both results stay in the decoder's buffer until the joined one is written.
	decoder.Reset()
	hasValidData := false
	for i, row := range [2]topNRow{left, right} {
		if err := values[i].unmarshalEncodedEntities(row.data, decoder); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal a topN value, ignoring it")
			continue
		}
		if !hasValidData {
			joined.setMetadata(values[i].valueName, values[i].entityTagNames)
			hasValidData = true
		}
		joiner.add(values[i], row)
	}
	if !hasValidData {
		return []byte{}, nil, nil
	}
	joiner.dropReplaced()
	// Cut only now that each entity has its newest value. Never write more entries than Unmarshal accepts.
	if limit := min(max(int(topN), 1), maxTopNValuesCount); joiner.dropOlder() > limit {
		joiner.cut(limit, sort)
	}
	joiner.limitRankings()
	joined.encodedEntities = true
	rankings := joiner.moveTo(joined)
	data, err := joined.marshal(make([]byte, 0, max(len(left.data), len(right.data))))
	return data, rankings, err
}

// cutTopNValue returns the best entries of a stored value, at most limit.
func cutTopNValue[K streaming.TopSortKey](joiners *pool.Synced[*topNJoiner[K]], data []byte, limit int, sort modelv1.Sort) ([]byte, error) {
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	value := GenerateTopNValue[K]()
	defer ReleaseTopNValue(value)
	if err := value.unmarshalEncodedEntities(data, decoder); err != nil {
		return nil, err
	}
	if len(value.values) <= limit {
		return data, nil
	}
	joiner := generateTopNJoiner(joiners)
	defer releaseTopNJoiner(joiners, joiner)
	joiner.add(value, topNRow{})
	joiner.cut(limit, sort)
	kept := GenerateTopNValue[K]()
	defer ReleaseTopNValue(kept)
	kept.setMetadata(value.valueName, value.entityTagNames)
	kept.encodedEntities = true
	joiner.moveTo(kept)
	return kept.marshal(nil)
}

func generateTopNJoiner[K streaming.TopSortKey](joiners *pool.Synced[*topNJoiner[K]]) *topNJoiner[K] {
	if v := joiners.Get(); v != nil {
		return v
	}
	return &topNJoiner[K]{positions: make(map[string]topNPosition)}
}

func releaseTopNJoiner[K streaming.TopSortKey](joiners *pool.Synced[*topNJoiner[K]], j *topNJoiner[K]) {
	if max(len(j.positions), len(j.ranked)) > maxPooledTopNEntries {
		*j = topNJoiner[K]{positions: make(map[string]topNPosition)}
	}
	// Drop the views of the decoded values.
	clear(j.positions)
	clear(j.runs)
	j.runs, j.ranked = j.runs[:0], j.ranked[:0]
	joiners.Put(j)
}

var (
	topNJoinerIntPool   = pool.Register[*topNJoiner[int64]]("measure-topNJoinerInt")
	topNJoinerFloatPool = pool.Register[*topNJoiner[float64]]("measure-topNJoinerFloat")
)
