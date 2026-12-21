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

package http

import (
	"net/textproto"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
)

// IdentityHeaders returns the request headers that carry a caller identity across the
// grpc-gateway boundary. The gateway turns each of them into gRPC metadata, so a request
// arriving from the network must never be allowed to set one itself.
func IdentityHeaders() []string {
	return []string{"Grpc-Metadata-Username", "Grpc-Metadata-Password"}
}

// IdentityHeaderMatcher is the incoming header matcher of the gateway mux. Besides the
// permanent HTTP headers that grpc-gateway maps by default, it forwards exactly the
// IdentityHeaders as the lower-case `username` and `password` gRPC metadata keys. Any other
// `Grpc-Metadata-*` header is dropped, unlike grpc-gateway's legacy matching, so a client
// cannot set an arbitrary metadata key.
func IdentityHeaderMatcher(key string) (string, bool) {
	canonical := textproto.CanonicalMIMEHeaderKey(key)
	for _, header := range IdentityHeaders() {
		if canonical == header {
			return strings.ToLower(strings.TrimPrefix(header, runtime.MetadataHeaderPrefix)), true
		}
	}
	return runtime.DefaultHeaderMatcher(key)
}
