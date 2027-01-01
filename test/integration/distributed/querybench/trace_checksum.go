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
	"encoding/binary"
	"fmt"
	"hash/fnv"

	"google.golang.org/protobuf/proto"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
)

// traceChecksum is a checksum of ordered traces that needs no more than the current trace. The spans of a trace have no
// order, so their hashes are added up.
type traceChecksum struct {
	sum    uint64
	traces int
	spans  int
}

func (c *traceChecksum) add(trace *tracev1.Trace) {
	var spans uint64
	for _, span := range trace.GetSpans() {
		var tags uint64
		for _, tag := range span.GetTags() {
			tags += tagChecksum(tag.GetKey(), tag.GetValue())
		}
		spans += spanChecksum(span.GetSpanId(), span.GetSpan(), tags)
	}
	c.addTrace(trace.GetTraceId(), spans, len(trace.GetSpans()))
}

func (c *traceChecksum) addTrace(id string, spans uint64, count int) {
	h := fnv.New64a()
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], c.sum)
	binary.LittleEndian.PutUint64(buf[8:], spans)
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte(id))
	c.sum = h.Sum64()
	c.traces++
	c.spans += count
}

// spanChecksum takes the sum of the checksums of the projected tags, which have no order either.
func spanChecksum(id string, payload []byte, tags uint64) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	_, _ = h.Write(payload)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], tags)
	_, _ = h.Write(buf[:])
	return h.Sum64()
}

func tagChecksum(name string, value *modelv1.TagValue) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(value)
	if err != nil {
		panic(fmt.Sprintf("cannot encode the value of tag %s: %v", name, err))
	}
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(body)
	return h.Sum64()
}
