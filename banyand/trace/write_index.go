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

package trace

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const (
	// SplitDocuments sends a document larger than this batch size on its own.
	maxSeriesDocsMessageBytes = 1 << 20
	seriesDocsTimeout         = 15 * time.Second
)

// seriesDocsReceipt tells which data nodes have the series documents of a part. Without it, a node that was down when
// the part was written would get a part that can't be found by its indexed tags.
type seriesDocsReceipt struct {
	nodes map[string]struct{}
	// merged are the receipts of the parts that this one was merged from.
	merged []*seriesDocsReceipt
	mu     sync.Mutex
}

// mergeSeriesDocsReceipts returns the receipt of a part merged from the given ones. The write path may still be sending
// the documents of a part in memory, so the receipts of these are kept. Those of flushed parts are settled.
func mergeSeriesDocsReceipts(parts []*partWrapper) *seriesDocsReceipt {
	receipt := &seriesDocsReceipt{}
	settled := true
	for _, pw := range parts {
		if pw.p.seriesMetadata == nil {
			continue
		}
		if pw.p.seriesDocsReceipt == nil {
			return &seriesDocsReceipt{}
		}
		receipt.merged = append(receipt.merged, pw.p.seriesDocsReceipt)
		settled = settled && pw.mp == nil
	}
	if !settled {
		return receipt
	}
	summary := &seriesDocsReceipt{}
	for _, node := range receipt.holders() {
		summary.add(node)
	}
	return summary
}

// holders returns the nodes that have the documents.
func (r *seriesDocsReceipt) holders() []string {
	r.mu.Lock()
	nodes := slices.Collect(maps.Keys(r.nodes))
	r.mu.Unlock()
	if len(r.merged) == 0 {
		return nodes
	}
	for _, node := range r.merged[0].holders() {
		if !slices.Contains(nodes, node) && r.has(node) {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

func (r *seriesDocsReceipt) add(node string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes == nil {
		r.nodes = make(map[string]struct{})
	}
	r.nodes[node] = struct{}{}
}

func (r *seriesDocsReceipt) has(node string) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	_, ok := r.nodes[node]
	r.mu.Unlock()
	if ok || len(r.merged) == 0 {
		return ok
	}
	for _, merged := range r.merged {
		if !merged.has(node) {
			return false
		}
	}
	return true
}

// publishSeriesDocs sends marshaled series documents to a node, in several messages if they are large, and waits until
// the node has inserted them. Inserting a document that exists is a no-op, so they may be sent again after an error.
func publishSeriesDocs(ctx context.Context, client bus.Publisher, node, group string, timestamp int64, docs []byte) error {
	var publish func([]byte) error
	publish = func(piece []byte) error {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("stopped publishing series documents: %w", err)
		}
		message := bus.NewMessageWithNodeAndGroup(bus.MessageID(time.Now().UnixNano()), node, group,
			encodeSeriesIndexMessage(group, timestamp, piece))
		future, err := publishWithContext(ctx, client, message)
		if err == nil {
			_, err = future.Get()
		}
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || !isSeriesDocsSizeError(err) {
			return fmt.Errorf("failed to publish series documents: %w", err)
		}

		// A node may accept less than a full batch. Retry its documents individually
		// so only a document that cannot fit on its own loses its index entry.
		_, count := encoding.BytesToVarUint64(piece)
		if count > 1 {
			return index.SplitDocuments(piece, 0, publish)
		}
		logger.GetLogger("trace").Warn().Err(err).Str("node", node).Str("group", group).
			Int("bytes", len(piece)).Msg("skipping oversized series document")
		return nil
	}
	return index.SplitDocuments(docs, maxSeriesDocsMessageBytes, publish)
}

// ResourceExhausted also covers temporary pressure. Only gRPC's message size errors are permanent here.
func isSeriesDocsSizeError(err error) bool {
	s, ok := status.FromError(err)
	if !ok || s.Code() != codes.ResourceExhausted {
		return false
	}
	msg := s.Message()
	return strings.Contains(msg, "message larger than max") || strings.Contains(msg, "message after decompression larger than max") ||
		strings.Contains(msg, "message too large")
}

// publishWithContext binds the message to ctx if the client supports it, which Publish doesn't do.
func publishWithContext(ctx context.Context, client bus.Publisher, message bus.Message) (bus.Future, error) {
	if publisher, ok := client.(interface {
		PublishContext(ctx context.Context, timeout time.Duration, topic bus.Topic, messages ...bus.Message) (bus.Future, error)
	}); ok {
		return publisher.PublishContext(ctx, seriesDocsTimeout, data.TopicTraceSidxSeriesWrite, message)
	}
	return client.Publish(ctx, data.TopicTraceSidxSeriesWrite, message)
}

// encodeSeriesIndexMessage builds the payload of data.TopicTraceSidxSeriesWrite: the group name and a timestamp
// that selects the segment, followed by the marshaled documents.
func encodeSeriesIndexMessage(group string, timestamp int64, docs []byte) []byte {
	payload := make([]byte, 0, len(docs)+len(group)+16)
	payload = encoding.EncodeBytes(payload, convert.StringToBytes(group))
	payload = encoding.Int64ToBytes(payload, timestamp)
	return append(payload, docs...)
}

type seriesIndexCallback struct {
	l          *logger.Logger
	schemaRepo *schemaRepo
}

func setUpSidxSeriesIndexCallback(l *logger.Logger, schemaRepo *schemaRepo) bus.MessageListener {
	return &seriesIndexCallback{
		l:          l,
		schemaRepo: schemaRepo,
	}
}

func (s *seriesIndexCallback) CheckHealth() *common.Error {
	return nil
}

// Rev inserts the documents into the series index. It replies with an error when sending the message again may help,
// such as when the node has not loaded the group yet. A malformed message is only logged.
func (s *seriesIndexCallback) Rev(_ context.Context, message bus.Message) (resp bus.Message) {
	data, ok := message.Data().([]byte)
	if !ok {
		s.l.Warn().Msg("invalid series index message data type")
		return
	}

	// Decode group name (first part of the message)
	tail, groupBytes, err := encoding.DecodeBytes(data)
	if err != nil {
		s.l.Error().Err(err).Msg("failed to decode group name from series index message")
		return
	}
	group := string(groupBytes)

	// Decode timestamp (uint64) - second part of the message
	if len(tail) < 8 {
		s.l.Error().Msg("insufficient data for timestamp in series index message")
		return
	}
	timestamp := encoding.BytesToInt64(tail[:8])
	tail = tail[8:]

	// Unmarshal Documents from the remaining data
	var documents index.Documents
	if err = documents.Unmarshal(tail); err != nil {
		s.l.Error().Err(err).Msg("failed to unmarshal documents from series index message")
		return
	}

	if len(documents) == 0 {
		s.l.Warn().Msg("empty documents in series index message")
		return
	}

	if timestamp <= 0 {
		s.l.Error().Int64("timestamp", timestamp).Str("group", group).Msg("invalid timestamp in series index message, skipping")
		return
	}

	// Get TSDB by group name using schemaRepo
	tsdb, err := s.schemaRepo.loadTSDB(group)
	if err != nil {
		s.l.Error().Err(err).Str("group", group).Msg("failed to load TSDB for group")
		return bus.NewMessage(message.ID(), common.NewError("failed to load TSDB for group %s: %v", group, err))
	}

	// Use the timestamp to get the segment directly
	segmentTime := time.Unix(0, timestamp)
	segment, err := tsdb.CreateSegmentIfNotExist(segmentTime)
	if err != nil {
		s.l.Error().Err(err).Str("group", group).Time("segmentTime", segmentTime).Msg("failed to create segment")
		return bus.NewMessage(message.ID(), common.NewError("failed to create segment for group %s: %v", group, err))
	}
	defer segment.DecRef()

	// Insert all documents into the segment's index
	if err := segment.IndexDB().Insert(documents); err != nil {
		s.l.Error().Err(err).Str("group", group).Int("documentCount", len(documents)).Msg("failed to insert documents to index")
		return bus.NewMessage(message.ID(), common.NewError("failed to insert series documents of group %s: %v", group, err))
	}

	if dl := s.l.Debug(); dl.Enabled() {
		dl.Str("group", group).
			Int("documentCount", len(documents)).
			Time("segmentTime", segmentTime).
			Msg("successfully inserted documents to series index")
	}

	return
}
