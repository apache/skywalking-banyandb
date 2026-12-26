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

package data

import (
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

// TraceSpanQueryKindVersion is the version tag of the trace span query kind.
var TraceSpanQueryKindVersion = common.KindVersion{
	Version: "v1",
	Kind:    "trace-span-query",
}

// TopicTraceSpanQuery is the internal Scan topic that streams the spans of one trace as native span records.
// It reuses the trace QueryRequest as its request and answers with the versioned frames of trace_span_frame.go.
var TopicTraceSpanQuery = bus.BiTopic(TraceSpanQueryKindVersion.String())

func init() {
	TopicMap[TopicTraceSpanQuery.String()] = TopicTraceSpanQuery
	TopicRequestMap[TopicTraceSpanQuery] = func() proto.Message { return &tracev1.QueryRequest{} }
	TopicResponseMap[TopicTraceSpanQuery] = NewRawFrameCodec()
	operationMap[TopicTraceSpanQuery] = OperationQueryValue
}
