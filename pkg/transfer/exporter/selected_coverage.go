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

package exporter

import (
	"errors"
	"fmt"
	"time"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
)

// NativeLogScope is what a collection of native logs asks for: the rows of a stream in
// [Begin, End) of every producer in every level. The entity of the stream is the producer and
// then the level.
type NativeLogScope struct {
	Begin     time.Time
	End       time.Time
	Group     string
	Stream    string
	Producers []string
	Levels    []string
	MaxRows   uint64
	MaxBytes  uint64
}

// maxTuples is the most tuples a node accepts, the rule of Selection.tuples in the protocol.
const maxTuples = 64

// Check refuses a scope no node would accept, before anything is asked of the cluster.
func (s *NativeLogScope) Check() error {
	switch {
	case s.Group == "" || s.Stream == "":
		return errors.New("no stream to collect from")
	case !fitsUnixNano(s.Begin) || !fitsUnixNano(s.End):
		// The nodes get the bounds as Unix nanoseconds. A bound outside that range would wrap
		// there, and a window that wrapped selects other rows than the ones asked for.
		return errors.New("a bound of the window is outside the years 1678 to 2261")
	case !s.Begin.Before(s.End):
		return errors.New("the start of the window is not before its end")
	case len(s.Producers) == 0 || len(s.Levels) == 0:
		return errors.New("no producer or no level to collect")
	case len(s.Producers)*len(s.Levels) > maxTuples:
		return fmt.Errorf("%d producers in %d levels are more than %d combinations", len(s.Producers), len(s.Levels), maxTuples)
	case s.MaxRows == 0 || s.MaxBytes == 0:
		return errors.New("a limit of zero")
	}
	// A value given twice makes two equal tuples, which every node refuses, after the session
	// exists.
	if producer, twice := repeated(s.Producers); twice {
		return fmt.Errorf("producer %q is given twice", producer)
	}
	if level, twice := repeated(s.Levels); twice {
		return fmt.Errorf("level %q is given twice", level)
	}
	return nil
}

// fitsUnixNano reports whether t is the same instant after it went through Unix nanoseconds.
func fitsUnixNano(t time.Time) bool {
	return time.Unix(0, t.UnixNano()).Equal(t)
}

// repeated returns a value that values holds more than once, if there is one.
func repeated(values []string) (string, bool) {
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if _, found := seen[value]; found {
			return value, true
		}
		seen[value] = struct{}{}
	}
	return "", false
}

// selection is the scope as the nodes get it. The tuple of producer p and level l is number
// p*len(Levels)+l.
func (s *NativeLogScope) selection() *transferv1.Selection {
	str := func(v string) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: v}}}
	}
	sel := &transferv1.Selection{Begin: s.Begin.UnixNano(), End: s.End.UnixNano(), Group: s.Group, Stream: s.Stream}
	for _, producer := range s.Producers {
		for _, level := range s.Levels {
			sel.Tuples = append(sel.Tuples, &transferv1.EntityTuple{Values: []*modelv1.TagValue{str(producer), str(level)}})
		}
	}
	return sel
}

// incompleteUnitOverhead is what an incomplete unit costs in the manifest beside the names of its
// node and its segment, in bytes and rounded up.
const incompleteUnitOverhead = 160

// nativeLogEntry tells from the units of the plan that may hold selected rows, read or not, what
// the files prove. metadata is asked before a unit is listed.
func nativeLogEntry(scope *NativeLogScope, tool string, snapshot manifest.NativeLogSnapshot, units []selectedUnit,
	metadata *allowance.Allowance,
) (*manifest.NativeLog, error) {
	entry := &manifest.NativeLog{
		Version: manifest.NativeLogVersion, Tool: tool, FieldsEncoding: "base64", Snapshot: snapshot,
		Scope: manifest.NativeLogScope{
			Group: scope.Group, Stream: scope.Stream, Start: rfc3339(scope.Begin), End: rfc3339(scope.End),
			Producers: scope.Producers, Levels: scope.Levels,
		},
		Limits:         manifest.NativeLogLimits{MaxRows: scope.MaxRows, MaxBytes: scope.MaxBytes},
		ResultCoverage: manifest.CoverageComplete, IncompleteUnits: []manifest.IncompleteUnit{},
	}
	rows := make([]uint64, len(scope.Producers)*len(scope.Levels))
	begin, end := scope.Begin.UnixNano(), scope.End.UnixNano()
	covered := end
	for _, su := range units {
		for i, n := range su.result.GetTupleRows() {
			rows[i] += n
		}
		switch su.result.GetStoppedBy() {
		case transferv1.Limit_LIMIT_ROWS:
			entry.StoppedBy = "rows"
		case transferv1.Limit_LIMIT_BYTES:
			entry.StoppedBy = "bytes"
		default:
		}
		reason, incomplete := incompleteReason(su.result)
		if !incomplete {
			continue
		}
		segment := su.unit.segment.GetUnit().GetSegmentSuffix()
		if err := metadata.Take(uint64(len(su.job.nodeID)+len(segment)) + incompleteUnitOverhead); err != nil {
			return nil, err
		}
		entry.IncompleteUnits = append(entry.IncompleteUnits, manifest.IncompleteUnit{StorageNode: su.job.nodeID, Segment: segment, Reason: reason})
		covered = min(covered, su.earliest)
	}
	if len(entry.IncompleteUnits) > 0 {
		// No row of an incomplete unit is before its earliest time, so every selected row of the
		// snapshots before the earliest of them all is in the files.
		entry.ResultCoverage = manifest.CoveragePartial
		entry.CoveredUntil = rfc3339(time.Unix(0, max(covered, begin)))
	}
	for p, producer := range scope.Producers {
		pc := manifest.ProducerCoverage{Producer: producer, State: manifest.ProducerUnknown, Rows: make(map[string]uint64, len(scope.Levels))}
		for l, level := range scope.Levels {
			n := rows[p*len(scope.Levels)+l]
			pc.Rows[level] = n
			if n > 0 {
				pc.State = manifest.ProducerObserved
			}
		}
		entry.ProducerCoverage = append(entry.ProducerCoverage, pc)
	}
	return entry, nil
}

// incompleteReason tells why a unit with result res, nil when it was not read, is not proven
// complete. A limit comes first: it left rows out for certain.
func incompleteReason(res *transferv1.SelectionResult) (reason manifest.IncompleteReason, incomplete bool) {
	switch {
	case res == nil:
		return manifest.ReasonNotCollected, true
	case res.GetStoppedBy() != transferv1.Limit_LIMIT_UNSPECIFIED:
		return manifest.ReasonLimit, true
	case res.GetUndecidableRows() > 0:
		return manifest.ReasonUndecidable, true
	default:
		return "", false
	}
}

// rfc3339 is t in UTC with the fraction it has.
func rfc3339(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
