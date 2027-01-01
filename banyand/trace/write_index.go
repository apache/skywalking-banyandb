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
	"time"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const (
	// maxSeriesDocsMessageBytes limits the documents in one message. It is the size of the chunks that parts are sent
	// in, so a data node that accepts parts accepts the documents too.
	maxSeriesDocsMessageBytes = 1 << 20
	seriesDocsTimeout         = 15 * time.Second
)

// publishSeriesDocs sends marshaled series documents to a node, in several messages if they are large, and waits until
// the node has inserted them. Inserting a document that exists is a no-op, so they may be sent again after an error.
func publishSeriesDocs(ctx context.Context, client bus.Publisher, node, group string, timestamp int64, docs []byte) error {
	return index.SplitDocuments(docs, maxSeriesDocsMessageBytes, func(piece []byte) error {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("stopped publishing series documents: %w", err)
		}
		message := bus.NewMessageWithNodeAndGroup(bus.MessageID(time.Now().UnixNano()), node, group,
			encodeSeriesIndexMessage(group, timestamp, piece))
		future, err := publishWithContext(ctx, client, message)
		if err != nil {
			return fmt.Errorf("failed to publish series documents: %w", err)
		}
		if _, err = future.Get(); err != nil {
			return fmt.Errorf("failed to get response from publish series documents: %w", err)
		}
		return nil
	})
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
