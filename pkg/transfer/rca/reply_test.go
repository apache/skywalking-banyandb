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
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var (
	windowStart = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	windowEnd   = windowStart.Add(time.Minute)
)

// point is a sample as the proxy writes it, sec seconds after the start of the window.
func point(sec int, value string) string {
	return fmt.Sprintf(`{"timestamp":%q,"value":%s}`, windowStart.Add(time.Duration(sec)*time.Second).Format(time.RFC3339), value)
}

func seriesJSON(agent, name, labels string, points ...string) string {
	return fmt.Sprintf(`{"agent_id":%q,"data":[%s],"description":"d","labels":%s,"name":%q,"pod_name":"data-0"}`,
		agent, strings.Join(points, ","), labels, name)
}

func read(body string, limit int64) (*reply, error) {
	return readReply(strings.NewReader(body), limit, "data-0", windowStart, windowEnd)
}

func TestReadReply_KeepsTheWindowInTimeOrder(t *testing.T) {
	r, err := read("["+strings.Join([]string{
		seriesJSON("a", "up", `{"z":"<1>","b":"2"}`, point(-1, "1"), point(0, "2"), point(59, "3.5"), point(60, "4")),
		seriesJSON("a", "outside", `{}`, point(60, "9")),
		seriesJSON("a", "cpu", `{}`, point(59, "5"), point(30, "6")),
		seriesJSON("a", "up", `{"a":"0"}`, point(59, "7")),
	}, ",")+"]\n", maxReplyBytes)
	require.NoError(t, err)
	require.Equal(t, []series{{"up", `{"b":"2","z":"<1>"}`, "a"}, {"cpu", "{}", "a"}, {"up", `{"a":"0"}`, "a"}}, r.series)
	at := func(sec int64) int64 { return windowStart.UnixNano() + sec*int64(time.Second) }
	require.Equal(t, []sample{{at(0), 2, 0}, {at(30), 6, 1}, {at(59), 5, 1}, {at(59), 7, 2}, {at(59), 3.5, 0}}, r.samples)
}

func TestReadReply_EmptyListHasNoSamples(t *testing.T) {
	r, err := read("[]\n", maxReplyBytes)
	require.NoError(t, err)
	require.Empty(t, r.samples)
}

func TestReadReply_LimitCountsTheWholeBody(t *testing.T) {
	body := "[" + seriesJSON("a", "up", `{}`, point(1, "1")) + "]"
	_, err := read(body, int64(len(body)))
	require.NoError(t, err)
	_, err = read(body, int64(len(body))-1)
	require.ErrorIs(t, err, errReplyTooBig)
}

func TestReadReply_TwoAgentsAreAmbiguous(t *testing.T) {
	// The second agent has nothing in the window, but it has the name.
	_, err := read("["+seriesJSON("a", "up", `{}`, point(1, "1"))+","+seriesJSON("b", "up", `{}`)+"]", maxReplyBytes)
	require.ErrorIs(t, err, errAmbiguous)
}

func TestReadReply_Malformed(t *testing.T) {
	good := seriesJSON("a", "up", `{}`, point(1, "1"))
	for name, body := range map[string]string{
		"empty body":         "",
		"not a list":         "{}",
		"null":               "null",
		"cut":                "[" + good,
		"trailing data":      "[" + good + "][]",
		"no value":           "[" + seriesJSON("a", "up", `{}`, `{"timestamp":"2026-12-24T10:00:01Z"}`) + "]",
		"no time":            "[" + seriesJSON("a", "up", `{}`, `{"value":1}`) + "]",
		"bad time":           "[" + seriesJSON("a", "up", `{}`, `{"timestamp":"x","value":1}`) + "]",
		"value over a float": "[" + seriesJSON("a", "up", `{}`, point(1, "1e999")) + "]",
		"another pod":        "[" + strings.Replace(good, "data-0", "data-1", 1) + "]",
		"no name":            "[" + seriesJSON("a", "", `{}`, point(1, "1")) + "]",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := read(body, maxReplyBytes)
			require.Error(t, err)
			require.False(t, errors.Is(err, errReplyTooBig) || errors.Is(err, errAmbiguous), "%v", err)
		})
	}
}

// A body at the limit, of the smallest samples or of the smallest series, is held in less than
// twice its size.
func TestReadReply_BoundsMemory(t *testing.T) {
	one := point(1, "1")
	for name, item := range map[string]struct{ head, body, tail string }{
		"samples": {`[{"agent_id":"a","data":[` + one, "," + one, `],"labels":{},"name":"u","pod_name":"data-0"}]`},
		"series":  {"[" + seriesJSON("a", "u", "{}", one), `,{"agent_id":"a","data":[` + one + `],"labels":{},"name":"u","pod_name":"data-0"}`, "]"},
	} {
		t.Run(name, func(t *testing.T) {
			n := (maxReplyBytes - len(item.head) - len(item.tail)) / len(item.body)
			body := item.head + strings.Repeat(item.body, n) + item.tail
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			r, err := read(body, maxReplyBytes)
			require.NoError(t, err)
			require.Len(t, r.samples, n+1)
			runtime.GC()
			runtime.ReadMemStats(&after)
			require.Less(t, int64(after.HeapAlloc)-int64(before.HeapAlloc), int64(2*maxReplyBytes))
			runtime.KeepAlive(body)
			runtime.KeepAlive(r)
		})
	}
}

func TestReadReply_LongLabelsDoNotSlowTheSort(t *testing.T) {
	r := &reply{}
	long := strings.Repeat("x", 4<<20)
	for i, last := range []string{"b", "a"} {
		r.series = append(r.series, series{name: "up", labels: long + last})
		for sec := int64(0); sec < 20000; sec++ {
			r.samples = append(r.samples, sample{unixNano: sec, series: i})
		}
	}
	began := time.Now()
	r.sort()
	require.Less(t, time.Since(began), 2*time.Second)
	require.Equal(t, []sample{{series: 1}, {series: 0}, {unixNano: 1, series: 1}}, r.samples[:3])
}
