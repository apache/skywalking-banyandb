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

package rca

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSourceEntryStaysUnderLimit(t *testing.T) {
	s := &NativeLogSource{ID: "native-log-1", Type: NativeLogSourceType, Artifacts: []Artifact{{Warnings: []Warning{}}}, Errors: []Message{}}
	for range 2 * maxErrors {
		s.addError(strings.Repeat("e", 2*maxMessageBytes))
	}
	for range 2 * maxWarnings {
		s.Artifacts[0].addWarning(Warning{LogID: strings.Repeat("l", 4*maxWarnLogIDLen), Code: "fields_not_json", Detail: strings.Repeat("d", 2000)})
	}
	require.NoError(t, s.fit())
	b, err := json.Marshal(s)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(b), maxSourceBytes)
	assert.Len(t, s.Errors, maxErrors)
	assert.Equal(t, maxErrors, s.ErrorsTruncated)
	assert.Positive(t, s.Artifacts[0].WarningsTruncated)
	for _, w := range s.Artifacts[0].Warnings {
		assert.LessOrEqual(t, len(w.LogID), maxWarnLogIDLen)
	}
}

func TestCredentialsNeverInText(t *testing.T) {
	addr := "http://alice:s3cr%2Ft@liaison:17913/?token=abc%20123" //nolint:gosec // G101: fake credentials for the scrubber test.
	assert.Equal(t, "http://liaison:17913/", DisplayAddr(addr))
	s := newScrubber(append(AddrSecrets(addr), "Basic YWxpY2U6czNjci90"))
	text := s.apply("GET http://alice:s3cr%2Ft@liaison:17913/?token=abc%20123 failed for alice (s3cr/t, abc 123, Basic YWxpY2U6czNjci90)")
	for _, secret := range []string{"alice", "s3cr/t", "s3cr%2Ft", "abc 123", "abc%20123", "YWxpY2U6czNjci90"} {
		assert.NotContains(t, text, secret)
	}
}
