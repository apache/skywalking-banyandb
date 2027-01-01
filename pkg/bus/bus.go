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

// Package bus implements a message bus which is a common data model and a messaging infrastructure
// to allow different modules to communicate locally or remotely.
package bus

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"go.uber.org/multierr"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

type (
	payload interface{}

	// MessageID the identity of a Message.
	MessageID uint64

	// Future represents a future result of an asynchronous publishing.
	Future interface {
		Get() (Message, error)
		GetAll() ([]Message, error)
	}
)

// Message is send on the bus to all subscribed listeners.
type Message struct {
	payload       payload
	nodeSelectors map[string][]string
	timeRange     *modelv1.TimeRange
	charge        *query.HeldCharge
	node          string
	group         string
	id            MessageID
	batchMode     bool
}

// ID outputs the MessageID of the Message.
func (m Message) ID() MessageID {
	return m.id
}

// Data returns the data wrapped in the Message.
func (m Message) Data() interface{} {
	return m.payload
}

// Node returns the node name of the Message.
func (m Message) Node() string {
	return m.node
}

// Group returns the business group the Message belongs to.
// It is set for pre-marshaled ([]byte) payloads whose group cannot be
// recovered from the body, so the queue metrics can still be labeled by group.
func (m Message) Group() string {
	return m.group
}

// NodeSelectorOr joins alternatives in one node selector. A node matches when it matches any of them.
const NodeSelectorOr = " || "

// NodeSelectors returns the node selectors of the Message.
func (m Message) NodeSelectors() map[string][]string {
	return m.nodeSelectors
}

// TimeRange returns the time range of the Message.
func (m Message) TimeRange() *modelv1.TimeRange {
	return m.timeRange
}

// BatchModeEnabled returns whether the Message is sent in batch mode.
func (m Message) BatchModeEnabled() bool {
	return m.batchMode
}

// Charge returns the query memory held for the payload, or nil. The owner of the Message owns it.
func (m Message) Charge() *query.HeldCharge {
	return m.charge
}

// WithCharge returns the Message with the query memory held for its payload.
func (m Message) WithCharge(charge *query.HeldCharge) Message {
	m.charge = charge
	return m
}

// NewMessage returns a new Message with a MessageID and embed data.
func NewMessage(id MessageID, data interface{}) Message {
	return Message{id: id, node: "local", payload: data}
}

// NewBatchMessageWithNode returns a new Message with a MessageID and NodeID and embed data.
func NewBatchMessageWithNode(id MessageID, node string, data interface{}) Message {
	return Message{id: id, node: node, payload: data, batchMode: true}
}

// NewBatchMessageWithNodeAndGroup returns a new batch Message carrying an explicit business group.
// Use it for pre-marshaled ([]byte) payloads whose group is embedded in the opaque body and
// therefore not recoverable by the publisher metrics path.
func NewBatchMessageWithNodeAndGroup(id MessageID, node, group string, data interface{}) Message {
	return Message{id: id, node: node, group: group, payload: data, batchMode: true}
}

// NewMessageWithNode returns a new Message with a MessageID and NodeID and embed data.
func NewMessageWithNode(id MessageID, node string, data interface{}) Message {
	return Message{id: id, node: node, payload: data}
}

// NewMessageWithNodeAndGroup returns a new Message carrying an explicit business group.
// Use it for pre-marshaled ([]byte) payloads (e.g. secondary-index sync), where the group
// is embedded in the opaque body and therefore not recoverable by the publisher metrics path.
func NewMessageWithNodeAndGroup(id MessageID, node, group string, data interface{}) Message {
	return Message{id: id, node: node, group: group, payload: data}
}

// NewMessageWithNodeSelectors returns a new Message with a MessageID and NodeSelectors and embed data.
// Nodes matching any of the selectors will receive the message.
func NewMessageWithNodeSelectors(id MessageID, nodeSelectors map[string][]string, timeRange *modelv1.TimeRange, data interface{}) Message {
	return Message{id: id, nodeSelectors: nodeSelectors, timeRange: timeRange, payload: data}
}

// MessageListener is the signature of functions that can handle an EventMessage.
type MessageListener interface {
	Rev(ctx context.Context, message Message) Message
	CheckHealth() *common.Error
}

// Sink receives the chunks a StreamListener emits. Send blocks while the
// requester applies backpressure and returns ctx.Err() when the requester is gone.
// A Sink that keeps the payload after Send returns moves the Message's charge to its own copy.
// The sender releases the charge after Send, which then does nothing.
type Sink interface {
	Send(ctx context.Context, chunk Message) error
}

// StreamListener handles one message by emitting zero or more chunks. Returning
// nil ends the stream cleanly; returning an error ends it with that error.
type StreamListener interface {
	CheckHealth() *common.Error
	RevStream(ctx context.Context, message Message, sink Sink) error
}

// Subscriber allow subscribing a Topic's messages.
type Subscriber interface {
	Subscribe(topic Topic, listener MessageListener) error
}

// Publisher allow sending Messages to a Topic.
type Publisher interface {
	Publish(ctx context.Context, topic Topic, message ...Message) (Future, error)
}

// Broadcaster allow sending Messages to a Topic and receiving the responses.
type Broadcaster interface {
	Broadcast(timeout time.Duration, topic Topic, message Message) ([]Future, error)
}

// ScatterOptions tunes the node streams opened by Scatterer.Scatter. A zero field
// selects the implementation default.
type ScatterOptions struct {
	// Prefetch is the depth of the per-stream buffer of received chunks.
	Prefetch int
	// IdleTimeout fails a node stream that delivers neither a chunk nor a heartbeat for this long.
	IdleTimeout time.Duration
	// MaxChunkBytes is the cap for one chunk body, forwarded to the data node.
	MaxChunkBytes uint64
	// MaxChunkRows is the cap for the rows of one chunk, forwarded to the data node.
	MaxChunkRows uint32
	// CancelOnClose ends the streams when the client is closed. Otherwise closing waits for them.
	// It is for scans whose consumer may take arbitrarily long.
	CancelOnClose bool
	// ChargeChunks charges every received chunk to the query's memory allowance before it is queued. The charge
	// moves to the consumer with the Message, which must release it. A chunk that does not fit fails its stream.
	ChargeChunks bool
}

// NodeStream is one node's chunk sequence. Next returns io.EOF after the last
// chunk. A transport or remote error is terminal and never io.EOF. Close cancels
// the node's scan and is safe to call more than once.
type NodeStream interface {
	Node() string
	// Stage is the index of the first of the group's node selectors that matches the node. Nodes of
	// different stages hold different data under the same shard ID.
	Stage() int
	Next(ctx context.Context) (Message, error)
	Close()
}

// Scatterer opens one server-streaming scan per node that matches the message's node
// selectors and returns the streams without reading them. The streams live as long as
// ctx; canceling it ends every stream.
type Scatterer interface {
	Scatter(ctx context.Context, topic Topic, message Message, opts ScatterOptions) ([]NodeStream, error)
}

// ChunkLimits are the caps a requester asks a StreamListener to apply to one chunk.
// A zero field means the listener's default.
type ChunkLimits struct {
	MaxBytes uint64
	MaxRows  uint32
}

type chunkLimitsKey struct{}

// WithChunkLimits returns a context that carries the requester's chunk caps to a StreamListener.
func WithChunkLimits(ctx context.Context, limits ChunkLimits) context.Context {
	return context.WithValue(ctx, chunkLimitsKey{}, limits)
}

// ChunkLimitsFrom returns the chunk caps the requester sent, or the zero value.
func ChunkLimitsFrom(ctx context.Context) ChunkLimits {
	limits, _ := ctx.Value(chunkLimitsKey{}).(ChunkLimits)
	return limits
}

// UnImplementedHealthyListener is a listener that is not implemented. But it is healthy.
type UnImplementedHealthyListener struct{}

// CheckHealth always returns nil.
func (h *UnImplementedHealthyListener) CheckHealth() *common.Error {
	return nil
}

// Rev always panics.
func (h *UnImplementedHealthyListener) Rev(context.Context, Message) Message {
	panic("implement me")
}

type chType int

var (
	chTypeUnidirectional chType
	chTypeBidirectional  chType = 1
)

// Topic is the object which messages are sent to or received from.
type Topic struct {
	id  string
	typ chType
}

// UniTopic returns an unary Topic.
func UniTopic(id string) Topic {
	return Topic{id: id, typ: chTypeUnidirectional}
}

// BiTopic returns bidirectional Topic.
func BiTopic(id string) Topic {
	return Topic{id: id, typ: chTypeBidirectional}
}

// String returns the string representation of the Topic.
func (t Topic) String() string {
	return t.id
}

// The Bus allows publish-subscribe-style communication between components.
type Bus struct {
	topics map[Topic][]MessageListener
	mutex  sync.RWMutex
}

// NewBus returns a Bus.
func NewBus() *Bus {
	b := new(Bus)
	b.topics = make(map[Topic][]MessageListener)
	return b
}

var (
	// ErrTopicNotExist hints the topic published doesn't exist.
	ErrTopicNotExist = errors.New("the topic does not exist")

	errTopicEmpty    = errors.New("the topic is empty")
	errListenerEmpty = errors.New("the message listener is empty")
	errEmptyFuture   = errors.New("can't invoke Get() on an empty future")
)

type emptyFuture struct{}

func (e *emptyFuture) Get() (Message, error) {
	return Message{}, errEmptyFuture
}

func (e *emptyFuture) GetAll() ([]Message, error) {
	return nil, errEmptyFuture
}

type localFuture struct {
	messages []Message
}

func (l *localFuture) Get() (Message, error) {
	if len(l.messages) == 0 {
		return Message{}, io.EOF
	}
	m := l.messages[0]
	l.messages = l.messages[1:]
	return m, nil
}

func (l *localFuture) GetAll() ([]Message, error) {
	return l.messages, nil
}

// Publish sends Messages to a Topic.
func (b *Bus) Publish(ctx context.Context, topic Topic, message ...Message) (Future, error) {
	if topic.id == "" {
		return nil, errTopicEmpty
	}
	b.mutex.RLock()
	defer b.mutex.RUnlock()
	mll, exit := b.topics[topic]
	if !exit {
		return nil, ErrTopicNotExist
	}
	var f *localFuture
	switch topic.typ {
	case chTypeUnidirectional:
		f = nil
	case chTypeBidirectional:
		f = &localFuture{messages: make([]Message, 0, len(message))}
	}
	var err error
	for _, ml := range mll {
		if e := ml.CheckHealth(); e != nil {
			err = multierr.Append(err, e)
			continue
		}

		for _, m := range message {
			if f != nil {
				f.messages = append(f.messages, ml.Rev(ctx, m))
			} else {
				ml.Rev(ctx, m)
			}
		}
	}
	if f == nil {
		return &emptyFuture{}, err
	}
	return f, err
}

// Subscribe adds an MessageListener to be called when a message of a Topic is posted.
func (b *Bus) Subscribe(topic Topic, listener MessageListener) error {
	if topic.id == "" {
		return errTopicEmpty
	}
	if listener == nil {
		return errListenerEmpty
	}
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if _, exist := b.topics[topic]; !exist {
		b.topics[topic] = make([]MessageListener, 0)
	}
	list := b.topics[topic]
	list = append(list, listener)
	b.topics[topic] = list
	return nil
}

// Close a Bus until all Messages are sent to Subscribers.
func (b *Bus) Close() {
}

// NewMessageWithSelectorsAndGroup retains routing and admission identity for opaque requests.
func NewMessageWithSelectorsAndGroup(id MessageID, selectors map[string][]string, timeRange *modelv1.TimeRange, group string, data interface{}) Message {
	return Message{id: id, nodeSelectors: selectors, timeRange: timeRange, group: group, payload: data}
}
