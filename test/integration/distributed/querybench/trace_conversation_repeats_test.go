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
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A baseline without a repetition runs neither query path and writes no report, so it must not succeed. The invalid
// setting is rejected before the workload is generated.
func TestTraceConversationRejectsNonPositiveRepeats(t *testing.T) {
	for _, repeats := range []string{"0", "-1"} {
		t.Run(repeats, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			// The baseline reads its settings from the environment, so it runs in a process of its own.
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestTraceConversationBaseline$", "-test.v") //nolint:gosec // starts this test binary again
			command.Env = append(os.Environ(),
				"DQB_CONV=1", "DQB_IN_CONTAINER=1", "DQB_STREAM_REPEATS="+repeats, "DQB_REPORT_DIR="+dir,
				"DQB_CONV_PROFILE=a1-small", "DQB_CONV_COUNT=1", "DQB_CONV_SEED=1", "DQB_CONV_VARIANT=repeated", "DQB_CONV_RECEIVE_BYTES=1048576")
			out, err := command.CombinedOutput()
			var exit *exec.ExitError
			if err != nil && !errors.As(err, &exit) {
				t.Fatalf("cannot run the baseline: %v", err)
			}
			if err == nil {
				t.Errorf("DQB_STREAM_REPEATS=%s succeeded:\n%s", repeats, out)
			} else if !strings.Contains(string(out), "DQB_STREAM_REPEATS") {
				t.Errorf("the failure does not name DQB_STREAM_REPEATS:\n%s", out)
			}
			if _, statErr := os.Stat(filepath.Join(dir, "trace-conversation-manifest.json")); statErr == nil {
				t.Error("the workload was generated for a rejected setting")
			}
		})
	}
}
