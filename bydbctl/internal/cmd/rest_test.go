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

package cmd

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/go-resty/resty/v2"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	propertyv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/property/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func TestParseNameFromYAMLEmptyGroupsList(t *testing.T) {
	filePath = "-"
	yaml := `
name: test-resource
groups: []
`
	reader := bytes.NewBufferString(yaml)
	requests, err := parseNameFromYAML(reader)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "please specify a non-empty groups list")
	assert.Nil(t, requests)
}

func TestParseNameFromYAMLNonStringGroup(t *testing.T) {
	filePath = "-"
	yaml := `
name: test-resource
groups: [123]
`
	reader := bytes.NewBufferString(yaml)
	requests, err := parseNameFromYAML(reader)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "the first element of groups must be a string")
	assert.Nil(t, requests)
}

func TestParseNameFromYAMLNonStringGroupObject(t *testing.T) {
	filePath = "-"
	yaml := `
name: test-resource
groups: [{"key": "value"}]
`
	reader := bytes.NewBufferString(yaml)
	requests, err := parseNameFromYAML(reader)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "the first element of groups must be a string")
	assert.Nil(t, requests)
}

func TestParseNameFromYAMLValidGroups(t *testing.T) {
	filePath = "-"
	yaml := `
name: test-resource
groups: [test-group]
`
	reader := bytes.NewBufferString(yaml)
	requests, err := parseNameFromYAML(reader)
	assert.NoError(t, err)
	assert.Len(t, requests, 1)
	assert.Equal(t, "test-resource", requests[0].name)
	assert.Equal(t, "test-group", requests[0].group)
}

func TestParseFromYAMLForPropertyEmptyID(t *testing.T) {
	filePath = "-"
	yaml := `
metadata:
  name: test-property
  group: test-group
id: ""
`
	reader := bytes.NewBufferString(yaml)
	requests, err := parseFromYAMLForProperty(reader)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "please provide a non-empty id in input json")
	assert.Nil(t, requests)
}

func TestParseFromYAMLForPropertyMissingID(t *testing.T) {
	filePath = "-"
	yaml := `
metadata:
  name: test-property
  group: test-group
`
	reader := bytes.NewBufferString(yaml)
	requests, err := parseFromYAMLForProperty(reader)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "absent node: id")
	assert.Nil(t, requests)
}

func TestParseFromYAMLForPropertyValidID(t *testing.T) {
	filePath = "-"
	yaml := `
metadata:
  name: test-property
  group: test-group
id: test-id-123
`
	reader := bytes.NewBufferString(yaml)
	requests, err := parseFromYAMLForProperty(reader)
	assert.NoError(t, err)
	assert.Len(t, requests, 1)
	assert.Equal(t, "test-property", requests[0].name)
	assert.Equal(t, "test-group", requests[0].group)
	assert.Equal(t, "test-id-123", requests[0].id)
}

func TestParseEveryYAMLDocument(t *testing.T) {
	oldPath, oldName, oldID := filePath, name, id
	t.Cleanup(func() { filePath, name, id = oldPath, oldName, oldID })
	filePath = "-"

	const first, second = "id: a\nmetadata: {group: g, name: n1}\n", "id: b\nmetadata: {group: g, name: n2}\n"
	for _, tc := range []struct {
		label, input string
		want         []string
	}{
		{"one", first, []string{"n1"}},
		{"two", first + "---\n" + second, []string{"n1", "n2"}},
		{"CRLF", strings.ReplaceAll(first+"---\n"+second, "\n", "\r\n"), []string{"n1", "n2"}},
		{"empty documents", "# comment\n---\n" + first + "---\n---\n" + second + "---", []string{"n1", "n2"}},
		{"marker inside a value", first + "note: |\n  ---\n", []string{"n1"}},
		{"directives", "%YAML 1.1\n---\n" + first + "...\n%YAML 1.1\n# comment\n\n---\n" + second, []string{"n1", "n2"}},
		{"closed empty document", first + "---\n...\n---\n" + second, []string{"n1", "n2"}},
		{"end markers", first + "... # end\n---\n" + second + "...\n# comment\n...", []string{"n1", "n2"}},
		{"comment after a directive", "%YAML 1.1\n  # comment\n  \n---\n" + first, []string{"n1"}},
		{"byte order mark", "\ufeff%YAML 1.1\n---\n" + first + "---\n" + second, []string{"n1", "n2"}},
		{"UTF-16", utf16LE("\ufeff" + first + "---\n" + second), []string{"n1", "n2"}},
	} {
		for parser, parse := range map[string]func(io.Reader) ([]reqBody, error){
			"schema": parseNameAndGroupFromYAML, "property": parseFromYAMLForProperty, "query": simpleParseFromYAML,
		} {
			t.Run(tc.label+"/"+parser, func(t *testing.T) {
				requests, err := parse(strings.NewReader(tc.input))
				require.NoError(t, err)
				var got []string
				for _, r := range requests {
					var body struct {
						Metadata struct{ Name string }
					}
					require.NoError(t, json.Unmarshal(r.data, &body))
					got = append(got, body.Metadata.Name)
				}
				assert.Equal(t, tc.want, got)
			})
		}
	}

	_, err := parseNameAndGroupFromYAML(strings.NewReader(""))
	assert.ErrorIs(t, err, errMalformedInput)
	_, err = parseNameAndGroupFromYAML(strings.NewReader(first + "---\n" + second + "---\na: b: c\n"))
	assert.ErrorContains(t, err, "line 7:")
	_, err = parseNameAndGroupFromYAML(strings.NewReader(first + "...\n" + second))
	assert.ErrorContains(t, err, "did not find expected <document start>")
}

func utf16LE(s string) string {
	var b []byte
	for _, unit := range utf16.Encode([]rune(s)) {
		b = binary.LittleEndian.AppendUint16(b, unit)
	}
	return string(b)
}

func TestReadYAMLDocumentsMemory(t *testing.T) {
	oldPath := filePath
	t.Cleanup(func() { filePath = oldPath })
	filePath = "-"
	input := strings.Repeat("\n", 256<<10) + strings.Repeat("---\nid: a\n", 1000)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	documents, err := readYAMLDocuments(strings.NewReader(input))
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	assert.Len(t, documents, 1000)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(100<<20))
}

func countConnections(t *testing.T, body string) (string, *atomic.Int32) {
	connections := new(atomic.Int32)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, body)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	return server.URL, connections
}

func TestRestReusesConnection(t *testing.T) {
	url, connections := countConnections(t, "{}")
	err := rest(io.Discard, func() ([]reqBody, error) { return make([]reqBody, 5), nil },
		func(r request) (*resty.Response, error) { return r.req.Get(url) }, yamlPrinter, false, false, "")
	require.NoError(t, err)
	assert.Equal(t, int32(1), connections.Load())
}

func TestStreamQueryReusesConnection(t *testing.T) {
	oldPath := filePath
	t.Cleanup(func() { filePath = oldPath })
	url, connections := countConnections(t, `{"result":{"header":{"resultType":"STREAM_QUERY_RESULT_TYPE_TRACE",`+
		`"header":{"resultSemantics":"STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT"}}}}
{"result":{"trailer":{"completion":"STREAM_COMPLETION_EXHAUSTED"}}}
`)
	root := &cobra.Command{Use: "root"}
	RootCmdFlags(root)
	root.SetArgs([]string{"query", "-a", url, "-f", "-", "--stream"})
	root.SetIn(strings.NewReader(strings.Repeat("---\nquery: q\n", 5)))
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	require.NoError(t, root.Execute())
	assert.Equal(t, int32(1), connections.Load())
}

func TestParseFromYAMLForPropertyPreservesLargeIntegers(t *testing.T) {
	oldPath, oldName, oldID := filePath, name, id
	t.Cleanup(func() { filePath, name, id = oldPath, oldName, oldID })
	filePath = "-"

	for _, want := range []int64{9007199254740993, -9007199254740993, math.MaxInt64, math.MinInt64} {
		t.Run(strconv.FormatInt(want, 10), func(t *testing.T) {
			requests, err := parseFromYAMLForProperty(bytes.NewBufferString(fmt.Sprintf(`
metadata:
  name: test-property
  group: test-group
id: test-id-123
tags:
  - key: state
    value:
      int:
        value: %d
`, want)))
			require.NoError(t, err)
			require.Len(t, requests, 1)
			property := new(propertyv1.Property)
			require.NoError(t, protojson.Unmarshal(requests[0].data, property))
			require.Len(t, property.GetTags(), 1)
			assert.Equal(t, want, property.GetTags()[0].GetValue().GetInt().GetValue())
		})
	}
}

func TestParseTimeRangePreservesLargeIntegers(t *testing.T) {
	oldPath, oldName, oldStart, oldEnd := filePath, name, start, end
	t.Cleanup(func() { filePath, name, start, end = oldPath, oldName, oldStart, oldEnd })
	filePath, start, end = "-", "", ""

	for _, want := range []int64{9007199254740993, -9007199254740993, math.MaxInt64, math.MinInt64} {
		t.Run(strconv.FormatInt(want, 10), func(t *testing.T) {
			requests, err := parseTimeRangeFromFlagAndYAML(bytes.NewBufferString(fmt.Sprintf(`
name: sw
groups: [default]
criteria:
  condition:
    name: user_id
    op: BINARY_OP_EQ
    value:
      int:
        value: %d
`, want)))
			require.NoError(t, err)
			require.Len(t, requests, 1)
			query := new(streamv1.QueryRequest)
			require.NoError(t, protojson.Unmarshal(requests[0].data, query))
			assert.Equal(t, want, query.GetCriteria().GetCondition().GetValue().GetInt().GetValue())
		})
	}
}

func TestParseTimeRangePreservesMilliseconds(t *testing.T) {
	oldPath, oldName, oldStart, oldEnd := filePath, name, start, end
	t.Cleanup(func() { filePath, name, start, end = oldPath, oldName, oldStart, oldEnd })
	filePath = "-"

	for _, tc := range []struct {
		label, from, to, wantBegin, wantEnd string
	}{
		{
			"same second", "2026-01-01T12:00:00.125Z", "2026-01-01T12:00:00.875Z",
			"2026-01-01T12:00:00.125Z", "2026-01-01T12:00:00.875Z",
		},
		{
			"derived end", "2026-01-01T12:00:00.123456789Z", "",
			"2026-01-01T12:00:00.123Z", "2026-01-01T12:30:00.123Z",
		},
		{
			"derived begin", "", "2026-01-01T12:00:00.5+03:00",
			"2026-01-01T11:30:00.5+03:00", "2026-01-01T12:00:00.5+03:00",
		},
	} {
		t.Run(tc.label, func(t *testing.T) {
			start, end = tc.from, tc.to
			requests, err := parseTimeRangeFromFlagAndYAML(bytes.NewBufferString("name: sw\ngroups: [default]\n"))
			require.NoError(t, err)
			require.Len(t, requests, 1)
			var body struct {
				TimeRange map[string]string `json:"timeRange"`
			}
			require.NoError(t, json.Unmarshal(requests[0].data, &body))
			assert.Equal(t, tc.wantBegin, body.TimeRange["begin"])
			assert.Equal(t, tc.wantEnd, body.TimeRange["end"])
		})
	}
}

func TestParseTimeRangeDefaultBounds(t *testing.T) {
	oldPath, oldName, oldStart, oldEnd := filePath, name, start, end
	t.Cleanup(func() { filePath, name, start, end = oldPath, oldName, oldStart, oldEnd })
	filePath, start, end = "-", "", ""

	before := time.Now()
	requests, err := parseTimeRangeFromFlagAndYAML(bytes.NewBufferString("name: sw\ngroups: [default]\n"))
	after := time.Now()
	require.NoError(t, err)
	require.Len(t, requests, 1)
	var body struct {
		TimeRange map[string]string `json:"timeRange"`
	}
	require.NoError(t, json.Unmarshal(requests[0].data, &body))
	for _, bound := range []struct {
		field  string
		offset time.Duration
	}{
		{"begin", -30 * time.Minute},
		{"end", 0},
	} {
		value, parseErr := time.Parse(time.RFC3339Nano, body.TimeRange[bound.field])
		require.NoError(t, parseErr, bound.field)
		assert.NoError(t, timestamp.Check(value), bound.field)
		assert.False(t, value.Before(before.Add(bound.offset).Truncate(time.Millisecond)), bound.field)
		assert.False(t, value.After(after.Add(bound.offset).Truncate(time.Millisecond)), bound.field)
	}
}

func TestParseTimeRangePreservesYAMLBounds(t *testing.T) {
	oldPath, oldName, oldStart, oldEnd := filePath, name, start, end
	t.Cleanup(func() { filePath, name, start, end = oldPath, oldName, oldStart, oldEnd })
	filePath = "-"
	start, end = "2026-01-02T00:00:00Z", "2026-01-03T00:00:00Z"
	const yaml = `
name: sw
groups: [default]
timeRange:
  begin: "2026-01-01T12:00:00.125+03:00"
  end: "2026-01-01T12:00:00.875+03:00"
`
	requests, err := parseTimeRangeFromFlagAndYAML(bytes.NewBufferString(yaml))
	require.NoError(t, err)
	require.Len(t, requests, 1)
	var body struct {
		TimeRange map[string]string `json:"timeRange"`
	}
	require.NoError(t, json.Unmarshal(requests[0].data, &body))
	assert.Equal(t, map[string]string{
		"begin": "2026-01-01T12:00:00.125+03:00",
		"end":   "2026-01-01T12:00:00.875+03:00",
	}, body.TimeRange)
}
