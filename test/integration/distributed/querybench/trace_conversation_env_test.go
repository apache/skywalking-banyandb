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
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// The host tests of the conversation workload are independent of the benchmark settings of the caller, so a valid
// exported receive limit must not change their result.
func TestTraceConversationSettingsIgnoreExportedReceiveLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestTraceConversationProfiles$/^settings$", "-test.v") //nolint:gosec // starts this test binary again
	command.Env = append(os.Environ(), "DQB_CONV_RECEIVE_BYTES=1048576")
	out, err := command.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--- PASS: TestTraceConversationProfiles/settings") {
		t.Fatalf("the settings test fails with an exported receive limit: %v\n%s", err, out)
	}
}
