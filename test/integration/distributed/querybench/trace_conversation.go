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

package querybench

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
)

// The workload profiles of docs/design/0.13.0/streaming-api/trace-span-benchmark.md.
const (
	profileReference     = "a0"
	profileSmall         = "a1-small"
	profileFixedPrompt   = "a2-fixed"
	profileMixed         = "a3-mixed"
	profileHistoryReset  = "a4-reset"
	profileHistoryGrowth = "a4-noreset"

	variantRepeated  = "repeated"
	variantVariation = "variation"

	envConversationProfile = "DQB_CONV_PROFILE"
	envConversationCount   = "DQB_CONV_COUNT"
	envConversationSeed    = "DQB_CONV_SEED"
	envConversationVariant = "DQB_CONV_VARIANT"
	envConversationReceive = "DQB_CONV_RECEIVE_BYTES"
	envStreamRepeats       = "DQB_STREAM_REPEATS"

	// conversationManifestVersion changes with everything that changes the generated data or the manifest.
	conversationManifestVersion = 1
	conversationReceiveBytes    = 50 << 20

	conversationGroupName = "bench-conversation-group"
	conversationTraceName = "conversation"

	conversationBatchSpans = 1000
	conversationBatchBytes = 16 << 20

	referenceSpansPerTrace = 20
	referenceSpanBytes     = 128

	smallSpanBytes   = 2 << 10
	promptSpanBytes  = 256 << 10
	mediumSpanBytes  = 16 << 10
	largeSpanBytes   = 64 << 10
	hugeSpanBytes    = 1 << 20
	tailSpanBytes    = 8 << 20
	mixedBlockSpans  = 100
	spansPerTurn     = 4
	historyTurns     = 64
	historyBaseBytes = 8 << 10
	historyStepBytes = 32 << 10
	historyCapBytes  = 2 << 20
)

// conversationKinds are the spans of one turn, in order.
var conversationKinds = [spansPerTurn]string{"prompt", "model_response", "tool_call", "tool_result"}

var conversationProjection = []string{"conversation", "turn", "kind", "ordinal", "note"}

// conversationWorkload is a deterministic workload. Every span is derived from the seed and its index, so no span has to be
// kept to generate another one.
type conversationWorkload struct {
	Profile string
	Variant string
	// Count is the number of turns of the growing histories and the number of spans of the other profiles.
	Count int
	Seed  uint64
}

// conversationDefaultCounts are small enough for a smoke run and hold the accepted profiles.
var conversationDefaultCounts = map[string]int{
	profileReference: 1000, profileSmall: 100, profileFixedPrompt: 16, profileMixed: 100, profileHistoryReset: 25, profileHistoryGrowth: 25,
}

// conversationFromEnv returns the workload and the receive limit of the measured calls.
func conversationFromEnv() (conversationWorkload, int, error) {
	w := conversationWorkload{Profile: getString(envConversationProfile, profileSmall), Variant: getString(envConversationVariant, variantRepeated)}
	var countErr, seedErr, receiveErr error
	w.Count, countErr = strconv.Atoi(getString(envConversationCount, strconv.Itoa(conversationDefaultCounts[w.Profile])))
	w.Seed, seedErr = strconv.ParseUint(getString(envConversationSeed, "1"), 10, 64)
	receive, receiveErr := strconv.Atoi(getString(envConversationReceive, strconv.Itoa(conversationReceiveBytes)))
	if err := errors.Join(countErr, seedErr, receiveErr); err != nil {
		return w, 0, fmt.Errorf("invalid conversation setting: %w", err)
	}
	if receive <= 0 {
		return w, 0, fmt.Errorf("%s must be > 0", envConversationReceive)
	}
	return w, receive, w.validate()
}

// conversationRepeatsFromEnv returns the number of repetitions. A baseline without one would measure nothing.
func conversationRepeatsFromEnv() (int, error) {
	repeats, err := strconv.Atoi(getString(envStreamRepeats, "5"))
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", envStreamRepeats, err)
	}
	if repeats <= 0 {
		return 0, fmt.Errorf("%s must be > 0, got %d", envStreamRepeats, repeats)
	}
	return repeats, nil
}

func (w conversationWorkload) validate() error {
	if _, known := conversationDefaultCounts[w.Profile]; !known {
		return fmt.Errorf("unknown %s %q", envConversationProfile, w.Profile)
	}
	if w.Variant != variantRepeated && w.Variant != variantVariation {
		return fmt.Errorf("unknown %s %q", envConversationVariant, w.Variant)
	}
	if w.Count <= 0 || w.Count > math.MaxInt32 {
		return fmt.Errorf("%s must be in 1..%d, got %d", envConversationCount, math.MaxInt32, w.Count)
	}
	switch {
	case w.Profile == profileReference && w.Variant != variantRepeated:
		return fmt.Errorf("profile %s is the published corpus and has the %s variant only", w.Profile, variantRepeated)
	case w.Profile == profileReference && w.Count%referenceSpansPerTrace != 0:
		return fmt.Errorf("profile %s needs a multiple of %d spans, got %d", w.Profile, referenceSpansPerTrace, w.Count)
	case w.Profile == profileMixed && w.Count%mixedBlockSpans != 0:
		return fmt.Errorf("profile %s needs a multiple of %d spans, got %d", w.Profile, mixedBlockSpans, w.Count)
	}
	return nil
}

// referenceConfig is the configuration of the published trace benchmark, which profile a0 reuses.
func (w conversationWorkload) referenceConfig() Config {
	return Config{
		Engine: engineTrace, Cardinality: w.Count, SpansPerTrace: referenceSpansPerTrace, SpanDist: spanDistUniform,
		FilterSelectivity: defaultSelectivity, SpanBytes: referenceSpanBytes, Writers: defaultWriters,
	}
}

func (w conversationWorkload) spans() int {
	if w.Profile == profileHistoryReset || w.Profile == profileHistoryGrowth {
		return w.Count * spansPerTurn
	}
	return w.Count
}

func (w conversationWorkload) traces() int {
	if w.Profile == profileReference {
		return w.Count / referenceSpansPerTrace
	}
	return 1
}

// spansPerTrace is the same for every trace of a workload.
func (w conversationWorkload) spansPerTrace() int { return w.spans() / w.traces() }

func (w conversationWorkload) traceID(idx int) string {
	if w.Profile == profileReference {
		return traceIDForIndex(idx / referenceSpansPerTrace)
	}
	return fmt.Sprintf("conversation-%s-%d", w.Profile, w.Seed)
}

func (w conversationWorkload) spanID(idx int) string {
	if w.Profile == profileReference {
		return fmt.Sprintf("%s-span-%04d", w.traceID(idx), idx%referenceSpansPerTrace)
	}
	return fmt.Sprintf("%s-span-%06d", w.traceID(idx), idx)
}

// spanSize is the raw size of the span at idx.
func (w conversationWorkload) spanSize(idx int) int {
	switch w.Profile {
	case profileReference:
		return referenceSpanBytes
	case profileFixedPrompt:
		return promptSpanBytes
	case profileMixed:
		return w.mixedSize(idx)
	case profileHistoryReset, profileHistoryGrowth:
		return w.historySize(idx)
	default:
		return smallSpanBytes
	}
}

// mixedSize shuffles the 80, 15, 4 and 1 sizes of every block of 100 spans.
func (w conversationWorkload) mixedSize(idx int) int {
	var block [mixedBlockSpans]int
	for i := range block {
		switch {
		case i < 80:
			block[i] = smallSpanBytes
		case i < 95:
			block[i] = largeSpanBytes
		case i < 99:
			block[i] = hugeSpanBytes
		default:
			block[i] = tailSpanBytes
		}
	}
	source := rand.NewPCG(w.Seed, uint64(idx/mixedBlockSpans)) //nolint:gosec // a reproducible workload
	for i := mixedBlockSpans - 1; i > 0; i-- {
		j := int(source.Uint64() % uint64(i+1))
		block[i], block[j] = block[j], block[i]
	}
	return block[idx%mixedBlockSpans]
}

// historySize grows the prompt with the age of the history. The other spans of a turn have a seeded size.
func (w conversationWorkload) historySize(idx int) int {
	if idx%spansPerTurn != 0 {
		key := w.spanKey("size", idx)
		return [...]int{smallSpanBytes, mediumSpanBytes, largeSpanBytes}[binary.LittleEndian.Uint64(key[:8])%3]
	}
	age := idx / spansPerTurn
	if w.Profile == profileHistoryReset {
		age %= historyTurns
	}
	// The age is bounded first, so the product cannot overflow.
	return min(historyBaseBytes+historyStepBytes*min(age, historyTurns), historyCapBytes)
}

func (w conversationWorkload) spanKey(use string, idx int) [sha256.Size]byte {
	return sha256.Sum256(fmt.Appendf(nil, "%s:%d:%d", use, w.Seed, idx))
}

// parentSpanID links a prompt to the previous prompt, a response and a tool call to their prompt, and a tool result to its call.
func (w conversationWorkload) parentSpanID(idx int) string {
	parent := idx - idx%spansPerTurn
	switch idx % spansPerTurn {
	case 0:
		parent = idx - spansPerTurn
	case 3:
		parent = idx - 1
	}
	if parent < 0 {
		return ""
	}
	return w.spanID(parent)
}

// payload returns the span body. Its length is spanSize(idx).
func (w conversationWorkload) payload(idx int) []byte {
	if w.Profile == profileReference {
		return traceSpanPayload(referenceSpanBytes, w.traceID(idx), idx%referenceSpansPerTrace)
	}
	out := make([]byte, w.spanSize(idx))
	n := copy(out, fmt.Sprintf("trace=%s span=%s turn=%d parent=%s kind=%s\n",
		w.traceID(idx), w.spanID(idx), idx/spansPerTurn, w.parentSpanID(idx), conversationKinds[idx%spansPerTurn]))
	body := out[n:]
	if w.Variant == variantRepeated {
		const prefix = "system: You are a careful assistant. user: Please continue the task with the tools that you have. "
		for i := 0; i < len(body); i += len(prefix) {
			copy(body[i:], prefix)
		}
		return out
	}
	// 64 characters, so every one of them is as likely as the others.
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 ."
	_, _ = rand.NewChaCha8(w.spanKey("text", idx)).Read(body) //nolint:gosec // a reproducible workload
	for i := range body {
		body[i] = alphabet[body[i]&63]
	}
	return out
}

// schemaTags are the tags of the trace resource, in the order in which they are written.
func (w conversationWorkload) schemaTags() []*databasev1.TraceTagSpec {
	tag := func(name string, tagType databasev1.TagType) *databasev1.TraceTagSpec {
		return &databasev1.TraceTagSpec{Name: name, Type: tagType}
	}
	const (
		str = databasev1.TagType_TAG_TYPE_STRING
		num = databasev1.TagType_TAG_TYPE_INT
		ts  = databasev1.TagType_TAG_TYPE_TIMESTAMP
	)
	if w.Profile == profileReference {
		return []*databasev1.TraceTagSpec{
			tag(traceTagTraceID, str), tag(traceTagState, num), tag(traceTagServiceID, str), tag(traceTagServiceInstanceID, str),
			tag(traceTagEndpointID, str), tag(traceTagDuration, num), tag(traceTagSpanID, str), tag(traceTagTimestamp, ts),
		}
	}
	return []*databasev1.TraceTagSpec{
		tag(traceTagTraceID, str), tag(traceTagSpanID, str), tag(traceTagTimestamp, ts), tag("conversation", str),
		tag("turn", num), tag("kind", str), tag("ordinal", num), tag("note", str),
	}
}

// projection names the tags that are queried and covered by the checksums.
func (w conversationWorkload) projection() []string {
	if w.Profile == profileReference {
		// The by_id and full queries of the published corpus.
		return []string{traceTagServiceID}
	}
	return conversationProjection
}

// tags returns the values of schemaTags of the span at idx.
func (w conversationWorkload) tags(base time.Time, idx int) []*modelv1.TagValue {
	if w.Profile == profileReference {
		traceIdx := idx / referenceSpansPerTrace
		targetMatches := max(1, int(math.Round(float64(w.traces())*defaultSelectivity)))
		serviceID := traceServiceID(traceIdx, targetMatches, traceServiceCardinality(w.Count))
		return traceTags(base, uint64(idx+1), traceIdx, idx%referenceSpansPerTrace, w.traceID(idx), serviceID, w.Count)
	}
	note := &modelv1.TagValue{Value: &modelv1.TagValue_Null{}}
	if idx%spansPerTurn >= 2 {
		note = strTagValue(fmt.Sprintf("tool-%d", idx/spansPerTurn%8))
	}
	return []*modelv1.TagValue{
		strTagValue(w.traceID(idx)),
		strTagValue(w.spanID(idx)),
		{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(base.Add(time.Duration(idx) * time.Millisecond))}},
		strTagValue(w.traceID(idx)),
		intTagValue(int64(idx / spansPerTurn)),
		strTagValue(conversationKinds[idx%spansPerTurn]),
		intTagValue(int64(idx)),
		note,
	}
}

// conversationManifest describes a generated workload. It holds no payload and does not depend on the time of the run.
type conversationManifest struct {
	SizeDistribution map[int]int         `json:"size_distribution"`
	Profile          string              `json:"profile"`
	Variant          string              `json:"variant"`
	Checksum         string              `json:"checksum"`
	Schema           []conversationTag   `json:"schema"`
	Projection       []string            `json:"projection"`
	TraceEntries     []conversationTrace `json:"trace_entries"`
	Version          int                 `json:"version"`
	Count            int                 `json:"count"`
	Traces           int                 `json:"traces"`
	Spans            int                 `json:"spans"`
	Seed             uint64              `json:"seed"`
	RawBytes         uint64              `json:"raw_bytes"`
}

type conversationTag struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type conversationTrace struct {
	TraceID       string `json:"trace_id"`
	FirstSpanID   string `json:"first_span_id"`
	LastSpanID    string `json:"last_span_id"`
	SpanIDsSHA256 string `json:"span_ids_sha256"`
	Checksum      string `json:"checksum"`
	Spans         int    `json:"spans"`
}

// manifest generates the workload one span at a time. The checksum is the one that a correct query of all its traces has.
func (w conversationWorkload) manifest() (conversationManifest, traceChecksum) {
	m := conversationManifest{
		Version: conversationManifestVersion, Profile: w.Profile, Variant: w.Variant, Count: w.Count, Seed: w.Seed,
		Traces: w.traces(), Spans: w.spans(), SizeDistribution: make(map[int]int), Projection: w.projection(),
	}
	schemaTags := w.schemaTags()
	for _, tag := range schemaTags {
		m.Schema = append(m.Schema, conversationTag{Name: tag.GetName(), Type: tag.GetType().String()})
	}
	positions := make([]int, len(m.Projection))
	for i, name := range m.Projection {
		positions[i] = slices.IndexFunc(schemaTags, func(tag *databasev1.TraceTagSpec) bool { return tag.GetName() == name })
	}
	var total traceChecksum
	perTrace := w.spansPerTrace()
	for first := 0; first < m.Spans; first += perTrace {
		var spans uint64
		ids := sha256.New()
		for idx := first; idx < first+perTrace; idx++ {
			id, payload, values := w.spanID(idx), w.payload(idx), w.tags(time.Time{}, idx)
			var tags uint64
			for i, name := range m.Projection {
				tags += tagChecksum(name, values[positions[i]])
			}
			spans += spanChecksum(id, payload, tags)
			_, _ = fmt.Fprintln(ids, id)
			m.SizeDistribution[len(payload)]++
			m.RawBytes += uint64(len(payload))
		}
		var one traceChecksum
		one.addTrace(w.traceID(first), spans, perTrace)
		total.addTrace(w.traceID(first), spans, perTrace)
		m.TraceEntries = append(m.TraceEntries, conversationTrace{
			TraceID: w.traceID(first), Spans: perTrace, FirstSpanID: w.spanID(first), LastSpanID: w.spanID(first + perTrace - 1),
			SpanIDsSHA256: fmt.Sprintf("%x", ids.Sum(nil)), Checksum: fmt.Sprintf("%016x", one.sum),
		})
	}
	m.Checksum = fmt.Sprintf("%016x", total.sum)
	return m, total
}

// query returns the whole conversation of the profiles a1 to a4.
func (w conversationWorkload) query(base time.Time) *tracev1.QueryRequest {
	return &tracev1.QueryRequest{
		Groups: []string{conversationGroupName}, Name: conversationTraceName, Limit: 1,
		TimeRange:     &modelv1.TimeRange{Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(base.Add(365 * 24 * time.Hour))},
		TagProjection: w.projection(),
		Criteria:      traceCondition(traceTagTraceID, modelv1.Condition_BINARY_OP_IN, strArrayTagValue([]string{w.traceID(0)})),
	}
}

// batchEnd returns the end of the write batch that begins at start. A batch is bounded in spans and in raw bytes, and holds
// at least one span.
func (w conversationWorkload) batchEnd(start int) int {
	end, size := start, 0
	for end < w.spans() && end-start < conversationBatchSpans {
		size += w.spanSize(end)
		if end > start && size > conversationBatchBytes {
			break
		}
		end++
	}
	return end
}

// writeBatch writes the spans from start to end of the profiles a1 to a4, generating each one right before it is sent.
func (w conversationWorkload) writeBatch(ctx context.Context, client tracev1.TraceServiceClient, base time.Time, start, end int) error {
	return sendTraceWrites(ctx, client, func(send func(*tracev1.WriteRequest) error) error {
		metadata := &commonv1.Metadata{Name: conversationTraceName, Group: conversationGroupName}
		for idx := start; idx < end; idx++ {
			if err := send(&tracev1.WriteRequest{Metadata: metadata, Tags: w.tags(base, idx), Span: w.payload(idx), Version: uint64(idx + 1)}); err != nil {
				return err
			}
			metadata = nil
		}
		return nil
	})
}

// preloadConversationSchema creates the group and the trace of the profiles a1 to a4.
func (w conversationWorkload) preloadConversationSchema(ctx context.Context, registry schema.Registry) error {
	updatedAt := timestamppb.New(time.Date(2021, 4, 15, 1, 30, 15, 0, time.UTC))
	group := &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: conversationGroupName},
		Catalog:  commonv1.Catalog_CATALOG_TRACE,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        defaultShardNum,
			SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
			Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: traceBenchTTLDays},
		},
		UpdatedAt: updatedAt,
	}
	if _, err := registry.CreateGroup(ctx, group); err != nil && !errors.Is(err, schema.ErrGRPCAlreadyExists) {
		return fmt.Errorf("create conversation group: %w", err)
	}
	trace := &databasev1.Trace{
		Metadata:         &commonv1.Metadata{Name: conversationTraceName, Group: conversationGroupName},
		Tags:             w.schemaTags(),
		TraceIdTagName:   traceTagTraceID,
		TimestampTagName: traceTagTimestamp,
		SpanIdTagName:    traceTagSpanID,
		UpdatedAt:        updatedAt,
	}
	if _, err := registry.CreateTrace(ctx, trace); err != nil && !errors.Is(err, schema.ErrGRPCAlreadyExists) {
		return fmt.Errorf("create conversation trace: %w", err)
	}
	return nil
}
