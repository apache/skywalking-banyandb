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

//go:build !recordfragment

package data

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The behavioral RecordFragment tests live in record_fragment_test.go and record_fragment_grpc_test.go behind the
// recordfragment build tag, so a tree without the RecordFragment surface still compiles this package. The wrappers below
// run them in a child "go test -tags recordfragment" and assert each result, so a missing or broken surface fails by
// assertion instead of breaking the build of the whole package.

const childTestTimeout = "5m"

var recordFragmentTests = map[string][]string{
	"TestRecordFragmentEnvelopeFixtures":                    {"first", "last", "empty_last", "malformed_zero_id", "malformed_bad_last_value"},
	"TestRecordFragmentValidator":                           {"valid_single", "gap", "overlap", "id_going_backwards", "active_limit_rejection"},
	"TestRecordFragmentValidatorBoundedState":               nil,
	"TestFragmentWriterRejectsTinyCeiling":                  nil,
	"TestFragmentWriterFitsCeilingAcrossLengthPrefixGrowth": nil,
	"TestFragmentWriterCancellationAndErrorsReleaseReservations": {
		"cancel_while_source_blocked", "cancel_while_sink_blocked", "source_error", "emit_error", "unknown_kind",
		"budget_exhausted_before_allocation",
	},
	"TestFragmentWriterInterleavedRecordsAndActiveLimit":        nil,
	"TestFragmentWriterRetainedMemoryIsIndependentOfRecordSize": nil,
	"TestRecordAppenderCoalescesSmallFields":                    nil,
	"TestRecordAppenderDeliversBeforeBlockingInput":             nil,
	"TestRecordAppenderHonorsCaps":                              nil,
	"TestRecordAppenderReleasesBudgetAndSlot": {
		"abort", "source_error", "no_progress", "emit_error", "canceled",
	},
	"TestRecordAppenderBackpressureAndCancellation": nil,
	"TestRecordKinds":                 nil,
	"TestRecordFragmentGRPCStreaming": {"fragments_arrive_before_the_suffix_exists", "the_unsplit_message_exceeds_the_receive_limit"},
}

type childEvent struct {
	Action string `json:"Action"`
	Test   string `json:"Test"`
}

type childResults struct {
	runErr      error
	actions     map[string]string
	output      string
	buildFailed bool
}

func runRecordFragmentChild(t *testing.T, names []string) childResults {
	t.Helper()
	var res childResults
	pattern := "^(" + strings.Join(names, "|") + ")$"
	args := []string{"test", "-json", "-count=1", "-timeout", childTestTimeout, "-tags", "recordfragment", "-run", pattern}
	if raceEnabled {
		// Keep the race detector on for the concurrent writer tests that run in the child binary.
		args = append(args, "-race")
	}
	cmd := exec.Command("go", append(args, ".")...) //nolint:gosec // arguments are fixed constants.
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	res.runErr = cmd.Run()
	res.output = out.String()
	res.actions = map[string]string{}
	for _, line := range strings.Split(res.output, "\n") {
		var ev childEvent
		if json.Unmarshal([]byte(line), &ev) != nil {
			continue
		}
		if ev.Action == "build-fail" {
			res.buildFailed = true
		}
		if ev.Test != "" && (ev.Action == "pass" || ev.Action == "fail" || ev.Action == "skip") {
			res.actions[ev.Test] = ev.Action
		}
	}
	return res
}

func requireChildPassed(t *testing.T, names ...string) {
	t.Helper()
	res := runRecordFragmentChild(t, names)
	for _, name := range names {
		require.Equal(t, "pass", res.actions[name], "child test %s did not pass (err=%v, build failed=%v)\n%s", name, res.runErr, res.buildFailed, res.output)
		for _, sub := range recordFragmentTests[name] {
			require.Equal(t, "pass", res.actions[name+"/"+sub], "child subtest %s/%s did not pass\n%s", name, sub, res.output)
		}
	}
}

// TestRecordFragmentGRPCStreaming runs the real server-streaming gRPC proof against the fragment writer and receiver.
func TestRecordFragmentGRPCStreaming(t *testing.T) {
	requireChildPassed(t, "TestRecordFragmentGRPCStreaming")
}

// TestRecordFragmentBehavior runs the envelope, validator, writer and resource tests.
func TestRecordFragmentBehavior(t *testing.T) {
	var names []string
	for name := range recordFragmentTests {
		if name != "TestRecordFragmentGRPCStreaming" {
			names = append(names, name)
		}
	}
	requireChildPassed(t, names...)
}
