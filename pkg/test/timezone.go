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

package test

import (
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// timeZoneChildEnv holds, in a child process of InTimeZone, the name of the test to run there.
const timeZoneChildEnv = "BANYANDB_TEST_TIME_ZONE_CHILD"

// InTimeZone runs the calling test in a child process that starts with zone as its local time zone. It returns true in the
// child, which goes on with the test, and false in the parent once the test has passed in the child:
//
//	if !test.InTimeZone(t, "Europe/Berlin") {
//		return
//	}
//
// A test must not assign time.Local instead. Every time.Now reads it, so the assignment races with any goroutine that is
// still running, such as one of an earlier test, even if the test restores the former value.
func InTimeZone(t *testing.T, zone string) bool {
	t.Helper()
	if os.Getenv(timeZoneChildEnv) == t.Name() {
		requireLocalTimeZone(t, zone)
		return true
	}
	// The pattern is matched level by level, and the name of a subtest can have several levels.
	levels := strings.Split(t.Name(), "/")
	for i, level := range levels {
		levels[i] = "^" + regexp.QuoteMeta(level) + "$"
	}
	// #nosec G204 -- self-exec of the running test binary; the arguments come from the name of the test.
	cmd := exec.Command(os.Args[0], "-test.run="+strings.Join(levels, "/"), "-test.v", "-test.timeout=5m")
	cmd.Env = append(os.Environ(), "TZ="+zone, timeZoneChildEnv+"="+t.Name())
	output, err := cmd.CombinedOutput()
	require.NoErrorf(t, err, "the test failed in time zone %s:\n%s", zone, output)
	// The child also succeeds if no test matches the pattern.
	require.Containsf(t, string(output), "--- PASS: "+t.Name()+" (", "the test did not run in time zone %s", zone)
	return false
}

// requireLocalTimeZone fails t if the process did not start in zone. An unknown TZ falls back to UTC without an error.
func requireLocalTimeZone(t *testing.T, zone string) {
	t.Helper()
	loc, err := time.LoadLocation(zone)
	require.NoError(t, err)
	for month := time.January; month <= time.December; month++ {
		at := time.Date(2026, month, 1, 0, 0, 0, 0, time.UTC)
		_, want := at.In(loc).Zone()
		_, got := at.Local().Zone()
		require.Equalf(t, want, got, "the UTC offset of the local time zone at %s, expected the one of %s", at, zone)
	}
}
