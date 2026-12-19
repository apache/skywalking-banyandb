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

package http_test

import (
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"

	liaisonhttp "github.com/apache/skywalking-banyandb/banyand/liaison/http"
)

func TestIdentityHeaderMatcherForwardsOnlyIdentityHeaders(t *testing.T) {
	for header, want := range map[string]string{
		"Grpc-Metadata-Username": "username",
		"grpc-metadata-password": "password",
	} {
		got, ok := liaisonhttp.IdentityHeaderMatcher(header)
		if !ok || got != want {
			t.Errorf("IdentityHeaderMatcher(%q) = (%q, %v), want (%q, true)", header, got, ok, want)
		}
	}
	for _, header := range []string{"Grpc-Metadata-Role", "Grpc-Metadata-grpcgateway-host", "X-Custom"} {
		if got, ok := liaisonhttp.IdentityHeaderMatcher(header); ok {
			t.Errorf("IdentityHeaderMatcher(%q) forwarded %q, want it dropped", header, got)
		}
	}
	wantAccept, _ := runtime.DefaultHeaderMatcher("Accept")
	if got, ok := liaisonhttp.IdentityHeaderMatcher("Accept"); !ok || got != wantAccept {
		t.Errorf("IdentityHeaderMatcher(Accept) = (%q, %v), want (%q, true)", got, ok, wantAccept)
	}
}
