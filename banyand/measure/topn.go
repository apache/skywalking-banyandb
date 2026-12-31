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
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"
	"go.uber.org/multierr"
	"golang.org/x/exp/slices"
	"google.golang.org/protobuf/types/known/timestamppb"

	apiData "github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/flow"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming/sources"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	timeBucketFormat         = "200601021504"
	resultPersistencyTimeout = 10 * time.Second
	maxFlushInterval         = time.Minute
	maxTopNValuesCount       = MaxTopNValuesCount
	topNWriteQueueCapacity   = 1024
)

// MaxTopNValuesCount is the sanity upper bound of the entries of one TopN value: 131072 elements is about 1MB
// per unmarshal, far above the TopN counters number. A merged TopN value must stay within it to be decodable.
const MaxTopNValuesCount = 1 << 17

var (
	_ io.Closer = (*topNProcessorManager)(nil)
	_ io.Closer = (*topNStreamingProcessor[int64])(nil)
	_ flow.Sink = (*topNStreamingProcessor[int64])(nil)
	_ io.Closer = (*topNStreamingProcessor[float64])(nil)
	_ flow.Sink = (*topNStreamingProcessor[float64])(nil)
)

func (sr *schemaRepo) inFlow(
	ctx context.Context,
	stm *databasev1.Measure,
	seriesID uint64,
	entityValues []*modelv1.TagValue,
	dp *measurev1.DataPointValue,
	spec *measurev1.DataPointSpec,
) {
	if p, _ := sr.topNProcessorMap.Load(getKey(stm.GetMetadata())); p != nil {
		p.(*topNProcessorManager).onMeasureWrite(ctx, seriesID, &measurev1.InternalWriteRequest{
			Request: &measurev1.WriteRequest{
				Metadata:      stm.GetMetadata(),
				DataPoint:     dp,
				MessageId:     uint64(time.Now().UnixNano()),
				DataPointSpec: spec,
			},
			EntityValues: entityValues,
		}, stm)
	}
}

func (sr *schemaRepo) getSteamingManager(ctx context.Context, source *commonv1.Metadata, pipeline queue.Client) (manager *topNProcessorManager) {
	key := getKey(source)
	// avoid creating a new manager if the repo is closing or the source group is closing
	if sr.ctx.Err() != nil || sr.isGroupClosing(source.GetGroup()) {
		return nil
	}
	sourceMeasure, ok := sr.loadMeasure(source)
	if !ok {
		m, _ := sr.topNProcessorMap.LoadOrStore(key, &topNProcessorManager{
			l:        sr.l,
			pipeline: pipeline,
			nodeID:   sr.nodeID,
			shardNum: sr.groupShardNum,
			liaison:  sr.role == databasev1.Role_ROLE_LIAISON,
		})
		manager = m.(*topNProcessorManager)
		return manager
	}

	if v, ok := sr.topNProcessorMap.Load(key); ok {
		pre := v.(*topNProcessorManager)
		pre.init(ctx, sourceMeasure.GetSchema())
		var modRevision int64
		pre.RLock()
		modRevision = pre.m.GetMetadata().GetModRevision()
		pre.RUnlock()
		if modRevision < sourceMeasure.schema.GetMetadata().GetModRevision() {
			// nolint:contextcheck // Close spawns cleanup goroutines that must
			// outlive the caller's ctx (which may already be canceled).
			defer pre.Close()
			manager = &topNProcessorManager{
				l:        sr.l,
				pipeline: pipeline,
				nodeID:   sr.nodeID,
				shardNum: sr.groupShardNum,
				liaison:  sr.role == databasev1.Role_ROLE_LIAISON,
			}
			manager.registeredTasks = append(manager.registeredTasks, pre.registeredTasks...)
		} else {
			return pre
		}
	}
	if manager == nil {
		manager = &topNProcessorManager{
			l:        sr.l,
			pipeline: pipeline,
			nodeID:   sr.nodeID,
			shardNum: sr.groupShardNum,
			liaison:  sr.role == databasev1.Role_ROLE_LIAISON,
		}
	}
	manager.init(ctx, sourceMeasure.GetSchema())
	sr.topNProcessorMap.Store(key, manager)
	return manager
}

// groupShardNum returns the shard number of a group, or 0 when the group is not loaded.
func (sr *schemaRepo) groupShardNum(group string) uint32 {
	g, ok := sr.LoadGroup(group)
	if !ok {
		return 0
	}
	return g.GetSchema().GetResourceOpts().GetShardNum()
}

// topNResultShard returns the shard that stores the TopN result series identified by entityValues. It is derived
// from the series identity exactly as partition.Locator.Locate derives it for any measure write, so that every
// window of one TopN series lands on the same shard, and therefore on the same data node.
func topNResultShard(entityValues []*modelv1.TagValue, shardNum uint32) (uint32, error) {
	if shardNum == 0 {
		return 0, errors.New("the shard number of the top-n result group is unknown")
	}
	evs := make(pbv1.EntityValues, 0, len(entityValues)+1)
	evs = append(evs, pbv1.EntityStrValue(TopNSchemaName))
	evs = append(evs, entityValues...)
	entity, err := evs.ToEntity()
	if err != nil {
		return 0, err
	}
	id, err := partition.ShardID(entity.Marshal(), shardNum)
	return uint32(id), err
}

func (sr *schemaRepo) stopSteamingManager(sourceMeasure *commonv1.Metadata) {
	key := getKey(sourceMeasure)
	if v, ok := sr.topNProcessorMap.Load(key); ok {
		v.(*topNProcessorManager).Close()
		sr.topNProcessorMap.Delete(key)
	}
}

// removeTopNAggregation tears down a single top-n aggregation, keeping the other
// aggregations on the same source measure alive. Only when the source measure has no
// aggregation left is the whole manager closed and dropped. Deleting one aggregation
// previously closed every sibling via stopSteamingManager.
func (sr *schemaRepo) removeTopNAggregation(sourceMeasure *commonv1.Metadata, topNSchema *databasev1.TopNAggregation) {
	if sourceMeasure == nil {
		return
	}
	key := getKey(sourceMeasure)
	v, ok := sr.topNProcessorMap.Load(key)
	if !ok {
		return
	}
	manager := v.(*topNProcessorManager)
	if manager.unregister(topNSchema) {
		if err := manager.Close(); err != nil {
			sr.l.Err(err).Msg("fail to close the emptied top-n manager")
		}
		sr.topNProcessorMap.Delete(key)
	}
}

type dataPointWithEntityValues struct {
	tagSpec logical.TagSpecRegistry
	*measurev1.DataPointValue
	fieldIndex   map[string]int
	entityValues []*modelv1.TagValue
	seriesID     uint64
}

func newDataPointWithEntityValues(
	dp *measurev1.DataPointValue,
	entityValues []*modelv1.TagValue,
	seriesID uint64,
	spec *measurev1.DataPointSpec,
	m *databasev1.Measure,
) *dataPointWithEntityValues {
	fieldIndex := buildFieldIndex(spec, m)
	tagSpec := buildTagSpecRegistryFromSpec(spec, m)
	return &dataPointWithEntityValues{
		DataPointValue: dp,
		entityValues:   entityValues,
		seriesID:       seriesID,
		tagSpec:        tagSpec,
		fieldIndex:     fieldIndex,
	}
}

func buildFieldIndex(spec *measurev1.DataPointSpec, m *databasev1.Measure) map[string]int {
	if spec != nil {
		fieldIndex := make(map[string]int, len(spec.GetFieldNames()))
		for i, fieldName := range spec.GetFieldNames() {
			fieldIndex[fieldName] = i
		}
		return fieldIndex
	}
	if m != nil {
		fieldIndex := make(map[string]int, len(m.GetFields()))
		for i, fieldSpec := range m.GetFields() {
			fieldIndex[fieldSpec.GetName()] = i
		}
		return fieldIndex
	}
	return make(map[string]int)
}

func buildTagSpecRegistryFromSpec(spec *measurev1.DataPointSpec, m *databasev1.Measure) logical.TagSpecRegistry {
	tagSpecMap := logical.TagSpecMap{}
	if spec != nil {
		for specFamilyIdx, specFamily := range spec.GetTagFamilySpec() {
			for specTagIdx, tagName := range specFamily.GetTagNames() {
				tagSpec := &databasev1.TagSpec{
					Name: tagName,
				}
				tagSpecMap.RegisterTag(specFamilyIdx, specTagIdx, tagSpec)
			}
		}
		return tagSpecMap
	}
	if m != nil {
		for specFamilyIdx, tagFamily := range m.GetTagFamilies() {
			for specTagIdx, tagSpec := range tagFamily.GetTags() {
				tagSpecMap.RegisterTag(specFamilyIdx, specTagIdx, tagSpec)
			}
		}
		return tagSpecMap
	}
	return tagSpecMap
}

func (dp *dataPointWithEntityValues) tagValue(tagName string) *modelv1.TagValue {
	if familyIdx, tagIdx, ok := dp.locateSpecTag(tagName); ok {
		if familyIdx < len(dp.GetTagFamilies()) {
			tagFamily := dp.GetTagFamilies()[familyIdx]
			if tagIdx < len(tagFamily.GetTags()) {
				return tagFamily.GetTags()[tagIdx]
			}
		}
		return pbv1.NullTagValue
	}
	return pbv1.NullTagValue
}

func (dp *dataPointWithEntityValues) locateSpecTag(tagName string) (int, int, bool) {
	if dp.tagSpec == nil {
		return 0, 0, false
	}
	tagSpecFound := dp.tagSpec.FindTagSpecByName(tagName)
	if tagSpecFound == nil {
		return 0, 0, false
	}
	familyIdx := tagSpecFound.TagFamilyIdx
	tagIdx := tagSpecFound.TagIdx
	if familyIdx < 0 || tagIdx < 0 {
		return 0, 0, false
	}
	return familyIdx, tagIdx, true
}

func (dp *dataPointWithEntityValues) intFieldValue(fieldName string, l *logger.Logger) int64 {
	if dp.fieldIndex == nil {
		return 0
	}
	fieldIdx, ok := dp.fieldIndex[fieldName]
	if !ok {
		return 0
	}
	if fieldIdx >= len(dp.GetFields()) {
		if l != nil {
			l.Warn().Str("fieldName", fieldName).
				Int("len", len(dp.GetFields())).
				Int("fieldIdx", fieldIdx).
				Msg("field index out of range")
		}
		return 0
	}
	field := dp.GetFields()[fieldIdx]
	if field.GetInt() == nil {
		return 0
	}
	return field.GetInt().GetValue()
}

func (dp *dataPointWithEntityValues) floatFieldValue(fieldName string, l *logger.Logger) float64 {
	if dp.fieldIndex == nil {
		return 0
	}
	fieldIdx, ok := dp.fieldIndex[fieldName]
	if !ok {
		return 0
	}
	if fieldIdx >= len(dp.GetFields()) {
		if l != nil {
			l.Warn().Str("fieldName", fieldName).
				Int("len", len(dp.GetFields())).
				Int("fieldIdx", fieldIdx).
				Msg("field index out of range")
		}
		return 0
	}
	field := dp.GetFields()[fieldIdx]
	if field.GetFloat() == nil {
		return 0
	}
	return field.GetFloat().GetValue()
}

func (dp *dataPointWithEntityValues) fieldValue(fieldName string, fieldType databasev1.FieldType, l *logger.Logger) interface{} {
	switch fieldType {
	case databasev1.FieldType_FIELD_TYPE_FLOAT:
		return dp.floatFieldValue(fieldName, l)
	default:
		return dp.intFieldValue(fieldName, l)
	}
}

type topNProcessor interface {
	In() chan<- flow.StreamRecord
	Setup(ctx context.Context) error
	Teardown(ctx context.Context) error
	Close() error
	Write(flow.StreamRecord)
	TopNSchema() *databasev1.TopNAggregation
}

type topNStreamingProcessor[K streaming.TopSortKey] struct {
	pipeline      queue.Client
	streamingFlow flow.Flow
	in            chan flow.StreamRecord
	writeStopCh   chan struct{}
	m             *databasev1.Measure
	errCh         <-chan error
	topNSchema    *databasev1.TopNAggregation
	l             *logger.Logger
	stopCh        chan struct{}
	src           chan interface{}
	shardNum      func(group string) uint32
	nodeID        string
	flow.ComponentState
	interval      time.Duration
	closeOnce     sync.Once
	writeMu       sync.Mutex
	sortDirection modelv1.Sort
	closed        bool
	// splitGroups tells that a group can span shards which other liaisons rank.
	splitGroups bool
}

func newTopNStreamingProcessor[K streaming.TopSortKey](
	m *databasev1.Measure,
	l *logger.Logger,
	interval time.Duration,
	topNSchema *databasev1.TopNAggregation,
	sortDirection modelv1.Sort,
	srcCh chan interface{},
	streamingFlow flow.Flow,
	pipeline queue.Client,
	nodeID string,
	shardNum func(group string) uint32,
) *topNStreamingProcessor[K] {
	return &topNStreamingProcessor[K]{
		m:             m,
		l:             l,
		interval:      interval,
		topNSchema:    topNSchema,
		sortDirection: sortDirection,
		src:           srcCh,
		in:            make(chan flow.StreamRecord),
		stopCh:        make(chan struct{}),
		writeStopCh:   make(chan struct{}),
		streamingFlow: streamingFlow,
		pipeline:      pipeline,
		nodeID:        nodeID,
		shardNum:      shardNum,
	}
}

func (t *topNStreamingProcessor[K]) In() chan<- flow.StreamRecord {
	return t.in
}

func (t *topNStreamingProcessor[K]) Setup(ctx context.Context) error {
	t.Add(1)
	run.GoOrDie(ctx, "measure.topn.processor-run", t.l, func(ctx context.Context) {
		t.run(ctx)
	})
	return nil
}

func (t *topNStreamingProcessor[K]) run(ctx context.Context) {
	defer t.Done()
	buf := make([]byte, 0, 64)
	for {
		select {
		case record, ok := <-t.in:
			if !ok {
				return
			}
			// nolint: contextcheck
			if err := t.writeStreamRecord(record, buf); err != nil {
				t.l.Err(err).Msg("fail to write stream record")
			}
		case <-ctx.Done():
			return
		}
	}
}

// Teardown is called by the Flow as a lifecycle hook.
// So we should not block on err channel within this method.
func (t *topNStreamingProcessor[K]) Teardown(_ context.Context) error {
	t.Wait()
	return nil
}

func (t *topNStreamingProcessor[K]) Close() error {
	t.closeOnce.Do(func() {
		close(t.writeStopCh)
	})
	t.writeMu.Lock()
	if t.closed {
		t.writeMu.Unlock()
		return nil
	}
	t.closed = true
	close(t.src)
	t.writeMu.Unlock()
	// close streaming flow
	err := t.streamingFlow.Close()
	// and wait for error channel close
	<-t.stopCh
	t.stopCh = nil
	return err
}

func (t *topNStreamingProcessor[K]) Write(record flow.StreamRecord) {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	if t.closed {
		return
	}
	select {
	case t.src <- record:
	case <-t.writeStopCh:
	}
}

func (t *topNStreamingProcessor[K]) TopNSchema() *databasev1.TopNAggregation {
	return t.topNSchema
}

func (t *topNStreamingProcessor[K]) writeStreamRecord(record flow.StreamRecord, buf []byte) error {
	tuplesGroups, ok := record.Data().(map[string][]*streaming.Tuple2[K])
	if !ok {
		return errors.New("invalid data type")
	}
	// down-sample the start of the timeWindow to a time-bucket
	eventTime := t.downSampleTimeBucket(record.TimestampMillis())
	publisher := t.pipeline.NewBatchPublisher(resultPersistencyTimeout)
	defer publisher.Close()

	topNValue := GenerateTopNValue[K]()
	defer ReleaseTopNValue(topNValue)
	var err error
	for group, tuples := range tuplesGroups {
		for i := range tuples {
			if e := t.l.Debug(); e.Enabled() {
				tuple := tuples[i]
				data := tuple.V2.Data().(flow.Data)
				e.
					Int("rankNums", i+1).
					Str("entityValues", fmt.Sprintf("%v", data[0])).
					Interface("value", data[2]).
					Time("eventTime", eventTime).
					Msgf("Write tuples %s %s", t.topNSchema.GetMetadata().GetName(), group)
			}
		}
		topNValue.Reset()
		topNValue.setMetadata(t.topNSchema.GetFieldName(), t.m.Entity.TagNames)
		// A group batch mixes tuples of several source shards. They are still aggregated into one row: rows of
		// one group and window share a series and a timestamp, so a row per source shard would overwrite each other.
		for _, tuple := range tuples {
			data := tuple.V2.Data().(flow.Data)
			topNValue.addValue(tuple.V1, data[0].([]*modelv1.TagValue))
		}

		var fieldType databasev1.FieldType
		var k K
		switch any(k).(type) {
		case float64:
			fieldType = databasev1.FieldType_FIELD_TYPE_FLOAT
		default:
			fieldType = databasev1.FieldType_FIELD_TYPE_INT
		}

		params := &TopNParameters{
			Limit:     int64(t.topNSchema.CountersNumber),
			FieldType: fieldType,
		}
		paramsStr := params.String()

		entityValues := []*modelv1.TagValue{
			{
				Value: &modelv1.TagValue_Str{
					Str: &modelv1.Str{
						Value: t.topNSchema.GetMetadata().GetName(),
					},
				},
			},
			{
				Value: &modelv1.TagValue_Int{
					Int: &modelv1.Int{
						Value: int64(t.sortDirection),
					},
				},
			},
			{
				Value: &modelv1.TagValue_Str{
					Str: &modelv1.Str{
						Value: group,
					},
				},
			},
			{
				Value: &modelv1.TagValue_Str{
					Str: &modelv1.Str{
						Value: paramsStr,
					},
				},
			},
		}
		shardNum := t.shardNum(t.topNSchema.GetMetadata().GetGroup())
		// The row is stored where its own series is located, not on the source shard of its last tuple, so that
		// all the windows of one group live on one data node and that node can aggregate them completely.
		shardID, shardErr := topNResultShard(entityValues, shardNum)
		if shardErr != nil {
			return fmt.Errorf("locate the shard of top-n result %s/%s: %w", t.topNSchema.GetMetadata().GetName(), group, shardErr)
		}
		// The tags in the block make a merge join the rows of this window instead of keeping the newest one. Only a group
		// which several liaisons can rank needs that. The others leave them out and don't pay for it.
		resultTags := &modelv1.TagFamilyForWrite{}
		if t.splitGroups && shardNum > 1 {
			resultTags.Tags = entityValues
		}
		buf = buf[:0]
		if buf, err = topNValue.marshal(buf); err != nil {
			return err
		}
		iwr := &measurev1.InternalWriteRequest{
			Request: &measurev1.WriteRequest{
				MessageId: uint64(time.Now().UnixNano()),
				Metadata:  &commonv1.Metadata{Name: TopNSchemaName, Group: t.topNSchema.GetMetadata().Group},
				DataPoint: &measurev1.DataPointValue{
					Timestamp:   timestamppb.New(eventTime),
					TagFamilies: []*modelv1.TagFamilyForWrite{resultTags},
					Fields: []*modelv1.FieldValue{
						{
							Value: &modelv1.FieldValue_BinaryData{
								BinaryData: bytes.Clone(buf),
							},
						},
					},
					Version: time.Now().UnixNano(),
				},
			},
			EntityValues: entityValues,
			ShardId:      shardID,
		}
		message := bus.NewBatchMessageWithNode(bus.MessageID(time.Now().UnixNano()), "local", iwr)
		_, err = publisher.Publish(context.TODO(), apiData.TopicMeasureWrite, message)
		if err != nil {
			return err
		}
	}
	return err
}

func (t *topNStreamingProcessor[K]) downSampleTimeBucket(eventTimeMillis int64) time.Time {
	return time.UnixMilli(eventTimeMillis - eventTimeMillis%t.interval.Milliseconds())
}

func (t *topNStreamingProcessor[K]) start(ctx context.Context) *topNStreamingProcessor[K] {
	flushInterval := t.interval
	if flushInterval > maxFlushInterval {
		flushInterval = maxFlushInterval
	}
	wf := t.streamingFlow.Window(streaming.NewTumblingTimeWindows(t.interval, flushInterval)).
		AllowedMaxWindows(int(t.topNSchema.GetLruSize()))
	t.errCh = streaming.TopN[K](wf,
		int(t.topNSchema.GetCountersNumber()),
		func(record flow.StreamRecord) K {
			return record.Data().(flow.Data)[2].(K)
		},
		streaming.WithKeyExtractor(func(record flow.StreamRecord) uint64 {
			return record.Data().(flow.Data)[3].(uint64)
		}),
		// A TopN aggregation without a field value sort runs one processor per direction, so each ranks by its own.
		orderBy(t.sortDirection),
		streaming.WithGroupKeyExtractor(func(record flow.StreamRecord) string {
			return record.Data().(flow.Data)[1].(string)
		}),
	).To(t).Open()
	run.Go(ctx, "measure.topn.error-handler", t.l, func(_ context.Context) {
		t.handleError()
	})
	return t
}

func orderBy(sort modelv1.Sort) streaming.TopNOption {
	if sort == modelv1.Sort_SORT_ASC {
		return streaming.OrderBy(streaming.ASC)
	}
	return streaming.OrderBy(streaming.DESC)
}

func (t *topNStreamingProcessor[K]) handleError() {
	for err := range t.errCh {
		t.l.Err(err).Str("topN", t.topNSchema.GetMetadata().GetName()).
			Msg("error occurred during flow setup or process")
	}
	// signal Close() that flow exited
	close(t.stopCh)
}

type topNWrite struct {
	request  *measurev1.InternalWriteRequest
	measure  *databasev1.Measure
	seriesID uint64
}

// topNProcessorManager manages multiple topNStreamingProcessor(s) belonging to a single measure.
type topNProcessorManager struct {
	pipeline        queue.Client
	l               *logger.Logger
	m               *databasev1.Measure
	inputCh         chan topNWrite
	stopCh          chan struct{}
	dispatcher      *run.Task
	shardNum        func(group string) uint32
	nodeID          string
	registeredTasks []*databasev1.TopNAggregation
	processorList   []topNProcessor
	sync.RWMutex
	enqueueMu sync.Mutex
	closed    bool
	// liaison tells that other liaisons may rank the other shards of the source measure.
	liaison bool
}

func (manager *topNProcessorManager) init(ctx context.Context, m *databasev1.Measure) {
	manager.Lock()
	defer manager.Unlock()
	if manager.closed {
		return
	}
	if manager.inputCh == nil {
		manager.inputCh = make(chan topNWrite, topNWriteQueueCapacity)
		manager.stopCh = make(chan struct{})
		manager.dispatcher = run.GoOrDie(ctx, "measure.topn.dispatcher", manager.l, manager.dispatchTopNWrites)
	}
	if manager.m != nil {
		return
	}
	manager.m = m
	for i := range manager.registeredTasks {
		if err := manager.start(ctx, manager.registeredTasks[i]); err != nil {
			manager.l.Err(err).Msg("fail to start processor")
		}
	}
}

func (manager *topNProcessorManager) Close() error {
	manager.Lock()
	if manager.closed {
		manager.Unlock()
		return nil
	}
	manager.closed = true
	processorList := manager.processorList
	manager.processorList = nil
	manager.registeredTasks = nil
	manager.m = nil
	stopCh := manager.stopCh
	dispatcher := manager.dispatcher
	manager.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	// Close all processors in parallel to avoid serial 5-second-per-flow timeouts.
	errCh := make(chan error, len(processorList))
	for _, processor := range processorList {
		p := processor
		run.Go(context.Background(), "measure.topn.processor-close", manager.l, func(_ context.Context) {
			errCh <- p.Close()
		})
	}
	var err error
	for range processorList {
		err = multierr.Append(err, <-errCh)
	}
	if dispatcher != nil {
		dispatcher.Wait()
	}
	return err
}

func (manager *topNProcessorManager) onMeasureWrite(
	ctx context.Context,
	seriesID uint64,
	request *measurev1.InternalWriteRequest,
	measure *databasev1.Measure,
) {
	manager.enqueueMu.Lock()
	defer manager.enqueueMu.Unlock()
	manager.RLock()
	if manager.closed {
		manager.RUnlock()
		return
	}
	if manager.m == nil {
		manager.RUnlock()
		manager.init(ctx, measure)
		manager.RLock()
		if manager.closed || manager.m == nil || manager.inputCh == nil {
			manager.RUnlock()
			return
		}
	}
	inputCh := manager.inputCh
	stopCh := manager.stopCh
	manager.RUnlock()
	input := topNWrite{
		seriesID: seriesID,
		request:  request,
		measure:  measure,
	}
	select {
	case inputCh <- input:
	case <-stopCh:
	}
}

func (manager *topNProcessorManager) dispatchTopNWrites(_ context.Context) {
	for {
		select {
		case <-manager.stopCh:
			return
		default:
		}
		select {
		case input := <-manager.inputCh:
			manager.dispatchTopNWrite(input)
		case <-manager.stopCh:
			return
		}
	}
}

func (manager *topNProcessorManager) dispatchTopNWrite(input topNWrite) {
	manager.RLock()
	if manager.closed {
		manager.RUnlock()
		return
	}
	processors := slices.Clone(manager.processorList)
	manager.RUnlock()
	dp := input.request.GetRequest().GetDataPoint()
	spec := input.request.GetRequest().GetDataPointSpec()
	for _, processor := range processors {
		dpWithEntity := newDataPointWithEntityValues(
			dp,
			input.request.GetEntityValues(),
			input.seriesID,
			spec,
			input.measure,
		)
		processor.Write(flow.NewStreamRecordWithTimestampPb(dpWithEntity, dp.GetTimestamp()))
	}
}

func (manager *topNProcessorManager) register(ctx context.Context, topNSchema *databasev1.TopNAggregation) {
	manager.Lock()
	if manager.closed {
		manager.Unlock()
		return
	}
	for i := range manager.registeredTasks {
		if manager.registeredTasks[i].GetMetadata().GetName() == topNSchema.GetMetadata().GetName() {
			if manager.registeredTasks[i].GetMetadata().GetModRevision() < topNSchema.GetMetadata().GetModRevision() {
				prev := manager.registeredTasks[i]
				prevProcessors := manager.removeProcessors(prev)
				if err := manager.start(ctx, topNSchema); err != nil {
					manager.l.Err(err).Msg("fail to start the new processor")
					manager.Unlock()
					return
				}
				manager.registeredTasks[i] = topNSchema
				manager.Unlock()
				manager.closeProcessors(prevProcessors, "fail to close the prev processor")
				return
			}
			manager.Unlock()
			return
		}
	}
	manager.registeredTasks = append(manager.registeredTasks, topNSchema)
	if err := manager.start(ctx, topNSchema); err != nil {
		manager.l.Err(err).Msg("fail to start processor")
	}
	manager.Unlock()
}

// groupByCoversShardingKey tells whether all the data points of a TopN group are on one shard, so that one liaison
// ranks the whole group. The shard comes from the sharding key, or from the entity if there is none.
func groupByCoversShardingKey(m *databasev1.Measure, topNSchema *databasev1.TopNAggregation) bool {
	shardingTags := m.GetShardingKey().GetTagNames()
	if len(shardingTags) == 0 {
		shardingTags = m.GetEntity().GetTagNames()
	}
	for _, tagName := range shardingTags {
		if !slices.Contains(topNSchema.GetGroupByTagNames(), tagName) {
			return false
		}
	}
	return true
}

func (manager *topNProcessorManager) start(ctx context.Context, topNSchema *databasev1.TopNAggregation) error {
	if manager.m == nil {
		return nil
	}
	interval, err := timestamp.ParseDuration(manager.m.Interval)
	if err != nil {
		return errors.Wrapf(err, "invalid interval %s for measure %s", manager.m.Interval, manager.m.GetMetadata().GetName())
	}
	sortDirections := make([]modelv1.Sort, 0, 2)
	if topNSchema.GetFieldValueSort() == modelv1.Sort_SORT_UNSPECIFIED {
		sortDirections = append(sortDirections, modelv1.Sort_SORT_ASC, modelv1.Sort_SORT_DESC)
	} else {
		sortDirections = append(sortDirections, topNSchema.GetFieldValueSort())
	}

	splitGroups := manager.liaison && !groupByCoversShardingKey(manager.m, topNSchema)
	processorList := make([]topNProcessor, len(sortDirections))
	for i, sortDirection := range sortDirections {
		srcCh := make(chan interface{})
		src, _ := sources.NewChannel(srcCh)
		name := strings.Join([]string{topNSchema.GetMetadata().Group, topNSchema.GetMetadata().Name, modelv1.Sort_name[int32(sortDirection)]}, "-")
		streamingFlow := streaming.New(name, src)

		filters, buildErr := manager.buildFilter(topNSchema.GetCriteria())
		if buildErr != nil {
			return buildErr
		}
		streamingFlow = streamingFlow.Filter(filters)

		mapper, fieldType, innerErr := manager.buildMapper(topNSchema.GetFieldName(), topNSchema.GetGroupByTagNames()...)
		if innerErr != nil {
			return innerErr
		}
		streamingFlow = streamingFlow.Map(mapper)

		if fieldType == databasev1.FieldType_FIELD_TYPE_FLOAT {
			processor := newTopNStreamingProcessor[float64](
				manager.m, manager.l, interval, topNSchema, sortDirection, srcCh, streamingFlow, manager.pipeline, manager.nodeID, manager.shardNum,
			)
			processor.splitGroups = splitGroups
			processorList[i] = processor.start(ctx)
		} else {
			processor := newTopNStreamingProcessor[int64](
				manager.m, manager.l, interval, topNSchema, sortDirection, srcCh, streamingFlow, manager.pipeline, manager.nodeID, manager.shardNum,
			)
			processor.splitGroups = splitGroups
			processorList[i] = processor.start(ctx)
		}
	}
	manager.processorList = append(manager.processorList, processorList...)
	return nil
}

// unregister removes a single top-n aggregation's registered task and processors while
// leaving sibling aggregations on the same source measure running. It returns true when
// no registered task remains, so the caller can drop the whole manager.
func (manager *topNProcessorManager) unregister(topNSchema *databasev1.TopNAggregation) (empty bool) {
	manager.Lock()
	if manager.closed {
		manager.Unlock()
		return true
	}
	manager.registeredTasks = slices.DeleteFunc(manager.registeredTasks, func(task *databasev1.TopNAggregation) bool {
		return task.GetMetadata().GetName() == topNSchema.GetMetadata().GetName()
	})
	removed := manager.removeProcessors(topNSchema)
	empty = len(manager.registeredTasks) == 0
	manager.Unlock()
	// Close outside the lock: processor.Close can block up to ~5s and would otherwise
	// stall onMeasureWrite readers; the processors are already detached from the manager.
	manager.closeProcessors(removed, "fail to close the removed top-n processor")
	return empty
}

func (manager *topNProcessorManager) closeProcessors(processors []topNProcessor, message string) {
	for _, processor := range processors {
		if err := processor.Close(); err != nil {
			manager.l.Err(err).Msg(message)
		}
	}
}

func (manager *topNProcessorManager) removeProcessors(topNSchema *databasev1.TopNAggregation) []topNProcessor {
	var processors []topNProcessor
	var newList []topNProcessor
	for i := range manager.processorList {
		if manager.processorList[i].TopNSchema().GetMetadata().GetName() == topNSchema.GetMetadata().GetName() {
			processors = append(processors, manager.processorList[i])
		} else {
			newList = append(newList, manager.processorList[i])
		}
	}
	manager.processorList = newList
	return processors
}

func (manager *topNProcessorManager) buildFilter(criteria *modelv1.Criteria) (flow.UnaryFunc[bool], error) {
	// if criteria is nil, we handle all incoming elements
	if criteria == nil {
		return func(_ context.Context, _ any) bool {
			return true
		}, nil
	}

	f, err := logical.BuildSimpleTagFilter(criteria)
	if err != nil {
		return nil, err
	}

	return func(_ context.Context, request any) bool {
		tffws := request.(*dataPointWithEntityValues).GetTagFamilies()
		tagSpec := request.(*dataPointWithEntityValues).tagSpec
		ok, matchErr := f.Match(logical.TagFamiliesForWrite(tffws), tagSpec)
		if matchErr != nil {
			manager.l.Err(matchErr).Msg("fail to match criteria")
			return false
		}
		return ok
	}, nil
}

func (manager *topNProcessorManager) buildMapper(fieldName string, groupByNames ...string) (flow.UnaryFunc[any], databasev1.FieldType, error) {
	fieldIdx := slices.IndexFunc(manager.m.GetFields(), func(spec *databasev1.FieldSpec) bool {
		return spec.GetName() == fieldName
	})
	if fieldIdx == -1 {
		manager.l.Warn().Str("fieldName", fieldName).Str("measure", manager.m.Metadata.GetName()).
			Msg("TopNAggregation references removed field which no longer exists in schema, ignoring this TopNAggregation")
		return nil, databasev1.FieldType_FIELD_TYPE_UNSPECIFIED, fmt.Errorf("field %s is not found in %s schema", fieldName, manager.m.Metadata.GetName())
	}
	fieldType := manager.m.GetFields()[fieldIdx].GetFieldType()
	// Validate that the field type is supported by TopN streaming (INT or FLOAT only)
	if fieldType != databasev1.FieldType_FIELD_TYPE_INT && fieldType != databasev1.FieldType_FIELD_TYPE_FLOAT {
		manager.l.Error().
			Str("fieldName", fieldName).
			Str("fieldType", fieldType.String()).
			Str("measure", manager.m.Metadata.GetName()).
			Msg("TopNAggregation field type must be INT or FLOAT")
		return nil, databasev1.FieldType_FIELD_TYPE_UNSPECIFIED,
			fmt.Errorf("field %s has unsupported type %s for TopNAggregation (must be INT or FLOAT)", fieldName, fieldType.String())
	}
	if len(groupByNames) == 0 {
		return func(_ context.Context, request any) any {
			dpWithEvs := request.(*dataPointWithEntityValues)
			return flow.Data{
				dpWithEvs.entityValues,
				"",
				dpWithEvs.fieldValue(fieldName, fieldType, manager.l),
				dpWithEvs.seriesID,
			}
		}, fieldType, nil
	}
	var removedTags []string
	for i := range groupByNames {
		_, _, tagSpec := pbv1.FindTagByName(manager.m.GetTagFamilies(), groupByNames[i])
		if tagSpec == nil {
			removedTags = append(removedTags, groupByNames[i])
		}
	}
	if len(removedTags) > 0 {
		if len(removedTags) == len(groupByNames) {
			manager.l.Warn().Strs("removedTags", removedTags).Str("measure", manager.m.Metadata.GetName()).
				Msg("TopNAggregation references removed tags which no longer exist in schema, all groupBy tags were removed")
			return nil, databasev1.FieldType_FIELD_TYPE_UNSPECIFIED, fmt.Errorf("all groupBy tags [%s] no longer exist in %s schema, TopNAggregation is invalid",
				strings.Join(removedTags, ", "), manager.m.Metadata.GetName())
		}
		manager.l.Warn().Strs("removedTags", removedTags).Str("measure", manager.m.Metadata.GetName()).
			Msg("TopNAggregation references removed tags which no longer exist in schema, ignoring these tags")
	}
	return func(_ context.Context, request any) any {
		dpWithEvs := request.(*dataPointWithEntityValues)
		groupValues := make([]string, 0, len(groupByNames))
		for i := range groupByNames {
			tagValue := dpWithEvs.tagValue(groupByNames[i])
			groupValues = append(groupValues, Stringify(tagValue))
		}
		return flow.Data{
			dpWithEvs.entityValues,
			GroupName(groupValues),
			dpWithEvs.fieldValue(fieldName, fieldType, manager.l),
			dpWithEvs.seriesID,
		}
	}, fieldType, nil
}

// Stringify converts a TagValue to a string.
func Stringify(tagValue *modelv1.TagValue) string {
	switch v := tagValue.GetValue().(type) {
	case *modelv1.TagValue_Str:
		return v.Str.GetValue()
	case *modelv1.TagValue_Int:
		return strconv.FormatInt(v.Int.GetValue(), 10)
	case *modelv1.TagValue_BinaryData:
		return base64.StdEncoding.EncodeToString(v.BinaryData)
	case *modelv1.TagValue_IntArray:
		return strings.Join(transform(v.IntArray.GetValue(), func(num int64) string {
			return strconv.FormatInt(num, 10)
		}), ",")
	case *modelv1.TagValue_StrArray:
		return strings.Join(v.StrArray.GetValue(), ",")
	default:
		return ""
	}
}

func transform[I, O any](input []I, mapper func(I) O) []O {
	output := make([]O, len(input))
	for i := range input {
		output[i] = mapper(input[i])
	}
	return output
}

// GenerateTopNValueInt returns a new TopNValue[int64] instance.
func GenerateTopNValueInt() *TopNValue[int64] {
	v := topNValueIntPool.Get()
	if v == nil {
		return &TopNValue[int64]{}
	}
	return v
}

// ReleaseTopNValueInt releases a TopNValue[int64] instance.
func ReleaseTopNValueInt(bi *TopNValue[int64]) {
	bi.Reset()
	topNValueIntPool.Put(bi)
}

// GenerateTopNValueFloat returns a new TopNValue[float64] instance.
func GenerateTopNValueFloat() *TopNValue[float64] {
	v := topNValueFloatPool.Get()
	if v == nil {
		return &TopNValue[float64]{}
	}
	return v
}

// ReleaseTopNValueFloat releases a TopNValue[float64] instance.
func ReleaseTopNValueFloat(bi *TopNValue[float64]) {
	bi.Reset()
	topNValueFloatPool.Put(bi)
}

var (
	topNValueIntPool   = pool.Register[*TopNValue[int64]]("measure-topNValue-int")
	topNValueFloatPool = pool.Register[*TopNValue[float64]]("measure-topNValue-float")
)

// GenerateTopNValue allocates a new TopNValue from the pool.
func GenerateTopNValue[K streaming.TopSortKey]() *TopNValue[K] {
	var k K
	switch any(k).(type) {
	case int64:
		return any(GenerateTopNValueInt()).(*TopNValue[K])
	case float64:
		return any(GenerateTopNValueFloat()).(*TopNValue[K])
	default:
		panic("unreachable: K is constrained to int64 | float64")
	}
}

// ReleaseTopNValue returns a TopNValue to the pool.
func ReleaseTopNValue[K streaming.TopSortKey](v *TopNValue[K]) {
	var k K
	switch any(k).(type) {
	case int64:
		ReleaseTopNValueInt(any(v).(*TopNValue[int64]))
	case float64:
		ReleaseTopNValueFloat(any(v).(*TopNValue[float64]))
	}
}

// TopNValue represents the topN value.
type TopNValue[K streaming.TopSortKey] struct {
	valueName       string
	entityTagNames  []string
	values          []K
	entities        [][]*modelv1.TagValue
	entityValues    [][]byte
	entityValuesBuf [][]byte
	buf             []byte
	intScratch      []int64
	firstValue      int64
	exponent        int16
	encodeType      encoding.EncodeType
}

func (t *TopNValue[K]) setMetadata(valueName string, entityTagNames []string) {
	t.valueName = valueName
	// Copy instead of aliasing: a pooled TopNValue keeps this backing array
	// across Reset, and a later Unmarshal appends into it, which would race
	// with and overwrite the caller's long-lived tag names.
	t.entityTagNames = append(t.entityTagNames[:0], entityTagNames...)
}

func (t *TopNValue[K]) addValue(value K, entityValues []*modelv1.TagValue) {
	entityValuesCopy := make([]*modelv1.TagValue, len(entityValues))
	copy(entityValuesCopy, entityValues)
	t.values = append(t.values, value)
	t.entities = append(t.entities, entityValuesCopy)
}

// Values returns the valueName, entityTagNames, values, and entities.
func (t *TopNValue[K]) Values() (string, []string, []K, [][]*modelv1.TagValue) {
	return t.valueName, t.entityTagNames, t.values, t.entities
}

// Reset resets the TopNValue.
func (t *TopNValue[K]) Reset() {
	t.valueName = ""
	t.entityTagNames = t.entityTagNames[:0]
	t.values = t.values[:0]
	for i := range t.entities {
		t.entities[i] = t.entities[i][:0]
	}
	t.entities = t.entities[:0]
	t.buf = t.buf[:0]
	t.intScratch = t.intScratch[:0]
	t.encodeType = encoding.EncodeTypeUnknown
	t.firstValue = 0
	t.exponent = 0
	t.entityValuesBuf = t.entityValuesBuf[:0]
	t.entityValues = t.entityValues[:0]
}

func (t *TopNValue[K]) resizeEntityValues(size int) [][]byte {
	entityValues := t.entityValues
	if n := size - cap(entityValues); n > 0 {
		entityValues = append(entityValues[:cap(entityValues)], make([][]byte, n)...)
	}
	t.entityValues = entityValues[:size]
	return t.entityValues
}

func (t *TopNValue[K]) resizeEntities(size, entitySize int) [][]*modelv1.TagValue {
	entities := t.entities
	if n := size - cap(t.entities); n > 0 {
		entities = append(entities[:cap(entities)], make([][]*modelv1.TagValue, n)...)
	}
	t.entities = entities[:size]
	for i := range t.entities {
		entity := t.entities[i]
		if n := entitySize - cap(entity); n > 0 {
			entity = append(entity[:cap(entity)], make([]*modelv1.TagValue, n)...)
		}
		t.entities[i] = entity[:0]
	}
	return t.entities
}

func (t *TopNValue[K]) marshal(dst []byte) ([]byte, error) {
	if len(t.values) == 0 {
		return nil, errors.New("values is empty")
	}
	var k K
	switch any(k).(type) {
	case float64:
		return t.marshalFloat64(dst)
	default:
		return t.marshalInt64(dst)
	}
}

func (t *TopNValue[K]) appendEntityValues(dst []byte) ([]byte, error) {
	evv := t.resizeEntityValues(len(t.entities))
	for i, tvv := range t.entities {
		ev := evv[i]
		ev, marshalErr := pbv1.MarshalTagValues(ev[:0], tvv)
		if marshalErr != nil {
			return nil, marshalErr
		}
		evv[i] = ev
	}
	return encoding.EncodeBytesBlock(dst, evv), nil
}

func (t *TopNValue[K]) marshalHeader(dst []byte) []byte {
	dst = encoding.EncodeBytes(dst, convert.StringToBytes(t.valueName))
	dst = encoding.VarUint64ToBytes(dst, uint64(len(t.entityTagNames)))
	for _, entityTagName := range t.entityTagNames {
		dst = encoding.EncodeBytes(dst, convert.StringToBytes(entityTagName))
	}
	return encoding.VarUint64ToBytes(dst, uint64(len(t.values)))
}

func (t *TopNValue[K]) marshalInt64(dst []byte) ([]byte, error) {
	dst = t.marshalHeader(dst)

	intValues := any(t.values).([]int64)
	t.buf, t.encodeType, t.firstValue = encoding.Int64ListToBytes(t.buf, intValues)
	dst = append(dst, byte(t.encodeType))
	dst = encoding.VarInt64ToBytes(dst, t.firstValue)
	dst = encoding.VarUint64ToBytes(dst, uint64(len(t.buf)))
	dst = append(dst, t.buf...)

	return t.appendEntityValues(dst)
}

func (t *TopNValue[K]) marshalFloat64(dst []byte) ([]byte, error) {
	dst = t.marshalHeader(dst)

	floatValues := any(t.values).([]float64)

	intValues, exponent, convErr := encoding.Float64ListToDecimalIntList(t.intScratch[:0], floatValues)
	if convErr != nil {
		// Lossless-fails fallback: raw IEEE-754, 8 bytes/value.
		dst = append(dst, byte(encoding.EncodeTypePlain))
		for _, f := range floatValues {
			dst = convert.AppendFloat64Bytes(dst, f)
		}

		return t.appendEntityValues(dst)
	}
	t.intScratch = intValues
	t.exponent = exponent

	t.buf, t.encodeType, t.firstValue = encoding.Int64ListToBytes(t.buf, intValues)
	dst = append(dst, byte(t.encodeType))
	dst = encoding.VarInt64ToBytes(dst, t.firstValue)
	dst = encoding.VarInt64ToBytes(dst, int64(t.exponent))
	dst = encoding.VarUint64ToBytes(dst, uint64(len(t.buf)))
	dst = append(dst, t.buf...)

	return t.appendEntityValues(dst)
}

// MergeTopNBinaryValues merges two TopN binary values and returns the merged binary value.
func MergeTopNBinaryValues(
	left, right []byte, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder,
	timestamp uint64, leftVersion, rightVersion int64, fieldType databasev1.FieldType,
) ([]byte, error) {
	merged, _, err := mergeVersionedTopNBinaryValues(left, right, topN, sort, decoder, timestamp,
		topNVersions{row: leftVersion}, topNVersions{row: rightVersion}, fieldType, false)
	return merged, err
}

// topNVersions tells how recent the entries of a TopN value are.
type topNVersions struct {
	// entries has the version of each entry of a merged value, whose entries come from several rows.
	entries []int64
	// row is the version of all the entries of a value that is not merged.
	row int64
}

func (v topNVersions) at(i int) int64 {
	if i < len(v.entries) {
		return v.entries[i]
	}
	return v.row
}

// mergeVersionedTopNBinaryValues also returns per-entry versions during compaction.
func mergeVersionedTopNBinaryValues(
	left, right []byte, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder,
	timestamp uint64, leftVersions, rightVersions topNVersions, fieldType databasev1.FieldType, forCompaction bool,
) ([]byte, []int64, error) {
	if fieldType == databasev1.FieldType_FIELD_TYPE_FLOAT {
		return mergeTopNBinaryValues[float64](left, right, topN, sort, decoder, timestamp, leftVersions, rightVersions, forCompaction)
	}
	return mergeTopNBinaryValues[int64](left, right, topN, sort, decoder, timestamp, leftVersions, rightVersions, forCompaction)
}

func mergeTopNBinaryValues[K streaming.TopSortKey](
	left, right []byte, topN int32, sort modelv1.Sort, decoder *encoding.BytesBlockDecoder,
	timestamp uint64, leftVersions, rightVersions topNVersions, forCompaction bool,
) ([]byte, []int64, error) {
	limit := topN
	if forCompaction {
		// A merged row can contain entries older than the other row. Keep both inputs until
		// duplicates are resolved, or an evicted correction can let an old value back in.
		limit = 2 * maxTopNValuesCount
	}
	topNPostAggregator := createTopNPostProcessor[K](limit, sort)
	topNValue := GenerateTopNValue[K]()
	defer ReleaseTopNValue(topNValue)

	topNPostAggregator.Reset()

	// The older value goes first, so that the newer one corrects its items before it adds others. Otherwise an item
	// whose newer value is trimmed would come back with the older one.
	if leftVersions.row > rightVersions.row {
		left, right = right, left
		leftVersions, rightVersions = rightVersions, leftVersions
	}

	var valueName string
	var entityTagNames []string
	hasValidData := false

	if err := topNValue.Unmarshal(left, decoder); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal left topN value, ignoring left side")
	} else {
		valueName = topNValue.valueName
		entityTagNames = topNValue.entityTagNames
		putEntitiesToAggregator(topNValue, topNPostAggregator, timestamp, leftVersions)
		hasValidData = true
	}

	topNValue.Reset()
	if err := topNValue.Unmarshal(right, decoder); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal right topN value, ignoring right side")
	} else {
		if !hasValidData {
			valueName = topNValue.valueName
			entityTagNames = topNValue.entityTagNames
		}
		putEntitiesToAggregator(topNValue, topNPostAggregator, timestamp, rightVersions)
		hasValidData = true
	}

	if !hasValidData {
		return []byte{}, nil, nil
	}

	topNValue.Reset()
	topNValue.setMetadata(valueName, entityTagNames)

	items, err := topNPostAggregator.Flush()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to flush aggregator: %w", err)
	}

	var versions []int64
	if forCompaction {
		// Flush pops the worst item first. Never write more entries than Unmarshal accepts.
		keep := min(len(items), max(int(topN), 1), maxTopNValuesCount)
		items = items[len(items)-keep:]
		versions = make([]int64, len(items))
	}
	for i, item := range items {
		topNValue.addValue(item.val, item.values)
		if forCompaction {
			versions[i] = item.version
		}
	}

	merged, err := topNValue.marshal(make([]byte, 0, 128))
	return merged, versions, err
}

func putEntitiesToAggregator[K streaming.TopSortKey](topNValue *TopNValue[K], aggregator PostProcessor[K], timestamp uint64, versions topNVersions) {
	// A liaison's ranking begins with its best item. The last one goes first, so that an item whose value got worse is
	// corrected before a better one needs its place.
	for i := len(topNValue.entities) - 1; i >= 0; i-- {
		entityList := topNValue.entities[i]
		entityValues := make(pbv1.EntityValues, len(entityList))
		copy(entityValues, entityList)
		aggregator.Put(entityValues, topNValue.values[i], timestamp, versions.at(i))
	}
}

// Unmarshal unmarshals the TopNValue from the src.
func (t *TopNValue[K]) Unmarshal(src []byte, decoder *encoding.BytesBlockDecoder) error {
	var err error
	src, nameBytes, err := encoding.DecodeBytes(src)
	if err != nil {
		return fmt.Errorf("cannot unmarshal topNValue.name: %w", err)
	}
	t.valueName = convert.BytesToString(nameBytes)

	var entityTagNamesCount uint64
	src, entityTagNamesCount = encoding.BytesToVarUint64(src)
	if cap(t.entityTagNames) < int(entityTagNamesCount) {
		t.entityTagNames = make([]string, 0, entityTagNamesCount)
	} else {
		t.entityTagNames = t.entityTagNames[:0]
	}
	var entityTagNameBytes []byte
	for i := uint64(0); i < entityTagNamesCount; i++ {
		src, entityTagNameBytes, err = encoding.DecodeBytes(src)
		if err != nil {
			return fmt.Errorf("cannot unmarshal topNValue.entityTagName: %w", err)
		}
		t.entityTagNames = append(t.entityTagNames, convert.BytesToString(entityTagNameBytes))
	}

	var valuesCount uint64
	src, valuesCount = encoding.BytesToVarUint64(src)
	if valuesCount > maxTopNValuesCount {
		return fmt.Errorf("valuesCount %d exceeds maximum allowed %d", valuesCount, maxTopNValuesCount)
	}

	var k K
	switch any(k).(type) {
	case float64:
		return t.unmarshalFloat64(src, decoder, valuesCount, int(entityTagNamesCount))
	default:
		return t.unmarshalInt64(src, decoder, valuesCount, int(entityTagNamesCount))
	}
}

func (t *TopNValue[K]) unmarshalEntities(decoder *encoding.BytesBlockDecoder, src []byte, valuesCount uint64, entityTagNamesCount int) error {
	decoder.Reset()
	evv := t.entityValuesBuf
	evv, decodeErr := decoder.Decode(evv[:0], src, valuesCount)
	if decodeErr != nil {
		return fmt.Errorf("cannot unmarshal topNValue.entityValues: %w", decodeErr)
	}
	t.resizeEntities(len(evv), entityTagNamesCount)
	for i, ev := range evv {
		var unmarshalErr error
		t.buf, t.entities[i], unmarshalErr = pbv1.UnmarshalTagValues(t.buf, t.entities[i], ev)
		if unmarshalErr != nil {
			return fmt.Errorf("cannot unmarshal topNValue.entityValues[%d]:%s %w", i, hex.EncodeToString(ev), unmarshalErr)
		}
		if len(t.entities[i]) != len(t.entityTagNames) {
			return fmt.Errorf("entityValues[%d] length is not equal to entityTagNames", i)
		}
	}
	return nil
}

func (t *TopNValue[K]) unmarshalInt64(src []byte, decoder *encoding.BytesBlockDecoder, valuesCount uint64, entityTagNamesCount int) error {
	var err error
	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal topNValue.encodeType: src is too short")
	}
	t.encodeType = encoding.EncodeType(src[0])
	src = src[1:]

	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal topNValue.firstValue: src is too short")
	}
	src, t.firstValue, err = encoding.BytesToVarInt64(src)
	if err != nil {
		return fmt.Errorf("cannot unmarshal topNValue.firstValue: %w", err)
	}
	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal topNValue.valueLen: src is too short")
	}
	var valueLen uint64
	src, valueLen = encoding.BytesToVarUint64(src)

	if uint64(len(src)) < valueLen {
		return fmt.Errorf("src is too short for reading string with size %d; len(src)=%d", valueLen, len(src))
	}

	intValues, err := encoding.BytesToInt64List(t.intScratch[:0], src[:valueLen], t.encodeType, t.firstValue, int(valuesCount))
	if err != nil {
		return fmt.Errorf("cannot unmarshal topNValue.values: %w", err)
	}
	t.intScratch = intValues
	if vals, ok := any(intValues).([]K); ok {
		t.values = vals
	} else {
		t.values = make([]K, len(intValues))
		for i, v := range intValues {
			t.values[i] = K(v)
		}
	}

	return t.unmarshalEntities(decoder, src[valueLen:], valuesCount, entityTagNamesCount)
}

func (t *TopNValue[K]) unmarshalFloat64(src []byte, decoder *encoding.BytesBlockDecoder, valuesCount uint64, entityTagNamesCount int) error {
	var err error
	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal topNValue.encodeType: src is too short")
	}
	t.encodeType = encoding.EncodeType(src[0])
	src = src[1:]

	if t.encodeType == encoding.EncodeTypePlain {
		expectedBytes := int(valuesCount) * 8
		if len(src) < expectedBytes {
			return fmt.Errorf("src is too short for reading %d plain float64 values; need %d bytes, got %d", valuesCount, expectedBytes, len(src))
		}
		n := int(valuesCount)
		if cap(t.values) < n {
			t.values = make([]K, n)
		} else {
			t.values = t.values[:n]
		}
		for i := 0; i < n; i++ {
			t.values[i] = K(convert.BytesToFloat64(src[i*8 : (i+1)*8]))
		}
		src = src[expectedBytes:]

		return t.unmarshalEntities(decoder, src, valuesCount, entityTagNamesCount)
	}

	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal topNValue.firstValue: src is too short")
	}
	src, t.firstValue, err = encoding.BytesToVarInt64(src)
	if err != nil {
		return fmt.Errorf("cannot unmarshal topNValue.firstValue: %w", err)
	}

	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal topNValue.exponent: src is too short")
	}
	var exp int64
	src, exp, err = encoding.BytesToVarInt64(src)
	if err != nil {
		return fmt.Errorf("cannot unmarshal topNValue.exponent: %w", err)
	}
	t.exponent = int16(exp)

	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal topNValue.valueLen: src is too short")
	}
	var valueLen uint64
	src, valueLen = encoding.BytesToVarUint64(src)

	if uint64(len(src)) < valueLen {
		return fmt.Errorf("src is too short for reading float values with size %d; len(src)=%d", valueLen, len(src))
	}

	intValues, err := encoding.BytesToInt64List(t.intScratch[:0], src[:valueLen], t.encodeType, t.firstValue, int(valuesCount))
	if err != nil {
		return fmt.Errorf("cannot unmarshal topNValue.intValues: %w", err)
	}
	t.intScratch = intValues

	floatValues, err := encoding.DecimalIntListToFloat64List(any(t.values[:0]).([]float64), intValues, t.exponent, int(valuesCount))
	if err != nil {
		return fmt.Errorf("cannot unmarshal topNValue.floatValues: %w", err)
	}
	t.values = any(floatValues).([]K)

	return t.unmarshalEntities(decoder, src[valueLen:], valuesCount, entityTagNamesCount)
}

// GroupName returns the group name.
func GroupName(groupTags []string) string {
	return strings.Join(groupTags, "|")
}

// GenerateTopNValuesDecoder returns a new decoder instance of TopNValues.
func GenerateTopNValuesDecoder() *encoding.BytesBlockDecoder {
	v := topNValuesDecoderPool.Get()
	if v == nil {
		return &encoding.BytesBlockDecoder{}
	}
	return v
}

// ReleaseTopNValuesDecoder releases a decoder instance of TopNValues.
func ReleaseTopNValuesDecoder(d *encoding.BytesBlockDecoder) {
	d.Reset()
	topNValuesDecoderPool.Put(d)
}

var topNValuesDecoderPool = pool.Register[*encoding.BytesBlockDecoder]("topn-valueDecoder")
