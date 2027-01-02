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

package stream

import (
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

func TestStreamDirectCopyRepeatedHour(t *testing.T) {
	if !test.InTimeZone(t, "Europe/Berlin") {
		return
	}
	loc, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)

	// Both 02:00 instants have the same directory name. The first is still on summer time.
	first := time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC).In(loc)
	name := formatStreamDirectCopySegName(first, storage.HOUR)
	require.Equal(t, name, formatStreamDirectCopySegName(first.Add(time.Hour), storage.HOUR))
	got, err := parseStreamDirectCopySegStart(name, storage.HOUR)
	require.NoError(t, err)
	require.Truef(t, got.Equal(first), "got %s, want %s", got, first)
}
