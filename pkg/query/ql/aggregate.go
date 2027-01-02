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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package ql

import (
	"context"
	"fmt"
	"math"
	"unsafe"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// AggregateFunction identifies an aggregate over one named scalar column.
type AggregateFunction uint8

// Aggregate functions use SQL non-null counting and empty-input semantics.
const (
	AggregateCount AggregateFunction = iota
	AggregateSum
	AggregateMin
	AggregateMax
	AggregateAvg
	AggregateCountDistinct
)

// AggregateCall describes one aggregate input independently of output aliases.
type AggregateCall struct {
	Source       vectorized.ColumnDef
	Function     AggregateFunction
	Decimal      bool
	DecimalScale uint8
}

// AggregateOutput names one selected grouping key or aggregate call.
type AggregateOutput struct {
	Column    vectorized.ColumnDef
	Index     int
	IsGroup   bool
	Timestamp bool // Timestamp requests timestamp-tag encoding at final egress.
}

// AggregatePlan is an immutable recipe for complete local aggregation.
type AggregatePlan struct {
	GroupExpressions        *ExpressionPlan
	TimeBucketWidth         string // Resolved existing native width; empty means no bucket.
	GroupBy                 []vectorized.ColumnDef
	Calls                   []AggregateCall
	Outputs                 []AggregateOutput
	TimeBucketIndex         int  // GroupBy index of the bucket key when TimeBucketWidth is nonempty.
	SuppressBucketTimestamp bool // A lowered DATE_TRUNC key must not synthesize a response timestamp.
}

// outputBucket also controls which bucket metadata downstream DISTINCT can inherit.
func (p *AggregatePlan) outputBucket() (index int, width string) {
	if p.SuppressBucketTimestamp || p.TimeBucketWidth == "" || p.TimeBucketIndex < 0 || p.TimeBucketIndex >= len(p.GroupBy) {
		return -1, ""
	}
	return p.TimeBucketIndex, p.TimeBucketWidth
}

// AggregateStats separates retained group keys and fixed-width state from native input residency.
type AggregateStats struct {
	InputRows           uint64
	Groups              uint64
	GroupCapacity       uint64
	KeyBytes            uint64
	KeyCapacity         uint64
	StateBytes          uint64 // Used fixed-width state bytes for actual groups.
	StateCapacity       uint64 // Reserved fixed-width state capacity in bytes.
	StateLanes          uint64
	DistinctKeys        uint64 // Retained (group, value) pairs across distinct states.
	DistinctKeyBytes    uint64 // Used encoded distinct key bytes.
	DistinctKeyCapacity uint64 // Reserved distinct indexes, key arenas and scratch bytes.
}

type aggregateCallRef struct {
	state    int
	function AggregateFunction
}

type aggregateOperator struct {
	metrics          *groupMetrics
	source           vectorized.PullOperator
	tracker          *vectorized.MemoryTracker
	schema           *vectorized.BatchSchema
	output           *vectorized.RecordBatch
	bucketWidth      string
	states           []aggregateState
	calls            []aggregateCallRef
	outputs          []AggregateOutput
	groupValues      []aggregateValue
	groupReaders     []aggregateReader
	stateReaders     []aggregateReader
	groups           aggregateGroups
	stats            AggregateStats
	distinctLimit    uint64
	metadataBytes    int64
	outputBytes      int64
	outputValueBytes int64
	position         int
	complete         bool
	closed           bool
	sourceClosed     bool
	distinct         bool
	bucketIndex      int
}

// WrapAggregate takes source ownership, including on construction failure.
// It consumes every active input row before emitting synthesized groups, without native identity metadata.
func WrapAggregate(ctx context.Context, source vectorized.PullOperator, plan *AggregatePlan) (vectorized.PullOperator, error) {
	return WrapAggregateWithRegistry(ctx, source, plan, nil)
}

// WrapAggregateWithRegistry is like WrapAggregate but resolves group keys and aggregate inputs with functions.
func WrapAggregateWithRegistry(
	ctx context.Context, source vectorized.PullOperator, plan *AggregatePlan, functions *FunctionRegistry,
) (_ vectorized.PullOperator, err error) {
	if plan != nil && plan.GroupExpressions != nil {
		source, err = wrapGroupExpressions(ctx, source, plan, functions)
		if err != nil {
			return nil, err
		}
	}
	return wrapAggregate(ctx, source, plan, false)
}

func wrapAggregate(ctx context.Context, source vectorized.PullOperator, plan *AggregatePlan, distinct bool) (_ vectorized.PullOperator, err error) {
	metrics := &aggregateGroupMetrics
	if distinct {
		metrics = &distinctGroupMetrics
	}
	op := &aggregateOperator{source: source, distinct: distinct, metrics: metrics}
	defer func() {
		if err != nil {
			_ = op.Close()
		}
	}()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if source == nil || source.OutputSchema() == nil || plan == nil || len(plan.Outputs) == 0 {
		return nil, fmt.Errorf("aggregate requires a source schema, plan and output columns")
	}
	if err = op.prepare(ctx, plan); err != nil {
		return nil, err
	}
	return op, nil
}

func (o *aggregateOperator) prepare(ctx context.Context, plan *AggregatePlan) error {
	bytes, boundErr := rawDescriptorBound(len(plan.GroupBy)+len(plan.Calls)+len(plan.Outputs), 0, 0)
	if boundErr != nil {
		return boundErr
	}
	o.tracker = vectorized.QueryMemoryTracker(ctx, 256<<20)
	if err := o.reserve(bytes); err != nil {
		return err
	}
	o.metadataBytes = bytes
	o.groups = aggregateGroups{tracker: o.tracker, metrics: o.metrics}
	o.bucketIndex, o.bucketWidth = plan.outputBucket()
	if err := o.compileGroups(plan.GroupBy); err != nil {
		return err
	}
	if err := o.compileCalls(o.source.OutputSchema(), plan.Calls); err != nil {
		return err
	}
	return o.compileOutputs(plan)
}

func (o *aggregateOperator) compileGroups(keys []vectorized.ColumnDef) error {
	o.groupValues = make([]aggregateValue, len(keys))
	o.groupReaders = make([]aggregateReader, len(keys))
	for index, def := range keys {
		if !aggregateScalarType(def.Type) {
			return fmt.Errorf("aggregate grouping column %q has unsupported type %s", def.Name, def.Type)
		}
		reader, readerErr := newAggregateReader(o.source.OutputSchema(), def)
		if readerErr != nil {
			return readerErr
		}
		o.groupReaders[index] = reader
	}
	return nil
}

func (o *aggregateOperator) compileOutputs(plan *AggregatePlan) error {
	defs := make([]vectorized.ColumnDef, len(plan.Outputs))
	o.outputs = append([]AggregateOutput(nil), plan.Outputs...)
	for index, output := range o.outputs {
		expected, err := plan.outputType(output)
		if err != nil {
			return err
		}
		if output.Column.Type != expected {
			return fmt.Errorf("aggregate output %q has type %s; expected %s", output.Column.Name, output.Column.Type, expected)
		}
		if !output.IsGroup && plan.Calls[output.Index].Decimal && output.Column.Scale != plan.Calls[output.Index].DecimalScale {
			return fmt.Errorf("aggregate output %q has inconsistent decimal scale", output.Column.Name)
		}
		defs[index] = output.Column
		defs[index].Entity = false
	}
	if o.bucketIndex >= 0 {
		defs = append(defs, vectorized.ColumnDef{Name: "time", Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64})
	}
	o.schema = vectorized.NewBatchSchema(defs)
	return nil
}

func (p *AggregatePlan) outputType(output AggregateOutput) (vectorized.ColumnType, error) {
	if output.Column.Role != vectorized.RoleTag && output.Column.Role != vectorized.RoleField {
		return 0, fmt.Errorf("aggregate output %q must be a tag or field", output.Column.Name)
	}
	if output.IsGroup {
		if output.Index < 0 || output.Index >= len(p.GroupBy) {
			return 0, fmt.Errorf("aggregate group output index %d is absent", output.Index)
		}
		return p.GroupBy[output.Index].Type, nil
	}
	if output.Index < 0 || output.Index >= len(p.Calls) {
		return 0, fmt.Errorf("aggregate call output index %d is absent", output.Index)
	}
	return aggregateOutputType(p.Calls[output.Index]), nil
}

func (o *aggregateOperator) compileCalls(schema *vectorized.BatchSchema, calls []AggregateCall) error {
	o.calls = make([]aggregateCallRef, len(calls))
	type stateKey struct {
		source   vectorized.ColumnDef
		distinct bool
		decimal  bool
	}
	bySource := make(map[stateKey]int)
	for index, call := range calls {
		if call.Function > AggregateCountDistinct || !aggregateScalarType(call.Source.Type) {
			return fmt.Errorf("unsupported aggregate function or source type for %q", call.Source.Name)
		}
		if call.Function != AggregateCount && call.Function != AggregateCountDistinct &&
			call.Source.Type != vectorized.ColumnTypeInt64 && call.Source.Type != vectorized.ColumnTypeFloat64 {
			return fmt.Errorf("aggregate on %q requires a numeric column", call.Source.Name)
		}
		def := call.Source
		def.Entity = false
		if call.Decimal && (call.Function != AggregateSum || def.Type != vectorized.ColumnTypeInt64 || call.DecimalScale > 18) {
			return fmt.Errorf("decimal aggregation requires SUM of int64 with scale 0 to 18")
		}
		key := stateKey{source: def, distinct: call.Function == AggregateCountDistinct, decimal: call.Decimal}
		state, exists := bySource[key]
		if !exists {
			reader, err := newAggregateReader(schema, def)
			if err != nil {
				return err
			}
			state = len(o.states)
			bySource[key] = state
			entry := aggregateState{source: def, decimal: call.Decimal}
			if key.distinct {
				bytes, boundErr := groupAllocationBytes(int64(unsafe.Sizeof(aggregateGroups{})))
				if boundErr != nil {
					return boundErr
				}
				if reserveErr := o.reserve(bytes); reserveErr != nil {
					return reserveErr
				}
				o.metadataBytes += bytes
				entry.distinct = &aggregateGroups{tracker: o.tracker, metrics: o.metrics}
			}
			o.states = append(o.states, entry)
			o.stateReaders = append(o.stateReaders, reader)
		}
		o.states[state].require(call.Function)
		o.calls[index] = aggregateCallRef{state: state, function: call.Function}
	}
	return nil
}

func aggregateOutputType(call AggregateCall) vectorized.ColumnType {
	if call.Decimal {
		return vectorized.ColumnTypeDecimal
	}
	switch call.Function {
	case AggregateCount, AggregateCountDistinct:
		return vectorized.ColumnTypeInt64
	case AggregateAvg:
		return vectorized.ColumnTypeFloat64
	default:
		return call.Source.Type
	}
}

// AggregateStatistics returns the structural state of a local aggregate, including after Close.
func AggregateStatistics(source vectorized.PullOperator) (AggregateStats, bool) {
	for current := source; current != nil; current = operatorSource(current) {
		if op, ok := current.(*aggregateOperator); ok && !op.distinct {
			return op.statistics(), true
		}
	}
	return AggregateStats{}, false
}

func (o *aggregateOperator) statistics() AggregateStats {
	stats := o.stats
	if o.closed {
		return stats
	}
	stats.Groups = uint64(len(o.groups.keys))
	stats.GroupCapacity = uint64(o.groups.capacity)
	stats.KeyBytes = uint64(o.groups.keyBytes)
	stats.KeyCapacity = uint64(o.groups.tableBytes + o.groups.keyReserved + o.groups.scratchBytes)
	for index := range o.states {
		stats.StateLanes += uint64(o.states[index].lanes())
		if keys := o.states[index].distinct; keys != nil {
			stats.DistinctKeys += uint64(len(keys.keys))
			stats.DistinctKeyBytes += uint64(keys.keyBytes)
			stats.DistinctKeyCapacity += uint64(keys.tableBytes + keys.keyReserved + keys.scratchBytes)
		}
	}
	stats.StateBytes = stats.Groups * stats.StateLanes * 8
	stats.StateCapacity = stats.GroupCapacity * stats.StateLanes * 8
	return stats
}

func (o *aggregateOperator) OutputSchema() *vectorized.BatchSchema { return o.schema }

func (o *aggregateOperator) Init(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		_ = o.Close()
		return err
	}
	if o.closed {
		return fmt.Errorf("aggregate is closed")
	}
	if err := o.source.Init(ctx); err != nil {
		_ = o.Close()
		return err
	}
	return nil
}

func (o *aggregateOperator) closeSource() error {
	if o.sourceClosed || o.source == nil {
		return nil
	}
	o.sourceClosed = true
	return o.source.Close()
}

func (o *aggregateOperator) Close() error {
	if o.closed {
		return nil
	}
	o.stats = o.statistics()
	o.closed = true
	o.groups.close()
	for index := range o.states {
		if o.states[index].distinct != nil {
			o.states[index].distinct.close()
		}
		o.states[index] = aggregateState{}
	}
	o.states = nil
	o.groupValues, o.groupReaders, o.stateReaders = nil, nil, nil
	o.output, o.schema, o.outputs, o.calls = nil, nil, nil, nil
	o.release(o.metadataBytes + o.outputBytes + o.outputValueBytes + int64(o.stats.StateCapacity))
	o.metadataBytes, o.outputBytes, o.outputValueBytes = 0, 0, 0
	return o.closeSource()
}

func (o *aggregateOperator) reserve(bytes int64) error {
	if err := o.tracker.Reserve(bytes); err != nil {
		return err
	}
	o.metrics.reserve(bytes)
	return nil
}

func (o *aggregateOperator) release(bytes int64) {
	if bytes != 0 && o.tracker != nil {
		o.tracker.Release(bytes)
		o.metrics.release(bytes)
	}
}

func (o *aggregateOperator) NextBatch(ctx context.Context) (_ *vectorized.RecordBatch, err error) {
	defer func() {
		if err != nil {
			_ = o.Close()
		}
	}()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if o.closed {
		return nil, nil
	}
	if !o.complete {
		if err = o.consumeAll(ctx); err != nil {
			return nil, err
		}
	}
	if o.position >= len(o.groups.keys) {
		return nil, nil
	}
	return o.emit(ctx)
}

func (o *aggregateOperator) consumeAll(ctx context.Context) error {
	if len(o.groupReaders) == 0 {
		if _, err := o.groupID(nil); err != nil {
			return err
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := o.source.NextBatch(ctx)
		if err != nil {
			return err
		}
		if batch == nil {
			break
		}
		if batch.Len > math.MaxUint16+1 || batch.Len < 0 {
			return fmt.Errorf("aggregate source batch has invalid row count %d", batch.Len)
		}
		if err = o.consumeBatch(ctx, batch); err != nil {
			return err
		}
		if o.distinctLimit != 0 && uint64(len(o.groups.keys)) >= o.distinctLimit {
			break
		}
	}
	// Source columns can borrow native decode buffers. Encoded grouping/distinct
	// keys and fixed-width states own their data; discard readers before egress.
	clear(o.groupValues)
	for index := range o.groupReaders {
		o.groupReaders[index].column = nil
	}
	for index := range o.stateReaders {
		o.stateReaders[index].column = nil
	}
	if err := o.closeSource(); err != nil {
		return err
	}
	o.complete = true
	o.metrics.execution(o.statistics())
	return nil
}

func (o *aggregateOperator) consumeBatch(ctx context.Context, batch *vectorized.RecordBatch) error {
	for index := range o.groupReaders {
		if err := o.groupReaders[index].bind(batch); err != nil {
			return err
		}
	}
	for index := range o.stateReaders {
		if err := o.stateReaders[index].bind(batch); err != nil {
			return err
		}
	}
	for position := 0; position < batch.ActiveLen(); position++ {
		if position%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		row := position
		if batch.Selection != nil {
			row = int(batch.Selection[position])
		}
		if row >= batch.Len {
			return fmt.Errorf("aggregate selection row %d exceeds batch length %d", row, batch.Len)
		}
		for index := range o.groupReaders {
			value, err := o.groupReaders[index].value(row)
			if err != nil {
				return err
			}
			value.timestamp = o.groupReaders[index].timestamp
			o.groupValues[index] = value
		}
		group, err := o.groupID(o.groupValues)
		if err != nil {
			return err
		}
		for index := range o.states {
			value, valueErr := o.stateReaders[index].value(row)
			if valueErr != nil {
				return valueErr
			}
			if updateErr := o.states[index].update(group, value); updateErr != nil {
				return updateErr
			}
		}
		o.stats.InputRows++
		if o.distinctLimit != 0 && uint64(len(o.groups.keys)) >= o.distinctLimit {
			break
		}
	}
	return nil
}
