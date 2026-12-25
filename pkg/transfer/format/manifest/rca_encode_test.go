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

package manifest

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAddSource_RefusesAnEntryItCannotEncode(t *testing.T) {
	m := &Manifest{}
	err := m.AddSource("native_log", make(chan int))
	require.ErrorContains(t, err, "encode the native_log entry")
	require.Empty(t, m.RCA.Sources, "nothing is kept of it")
	require.NoError(t, m.AddSource("native_log", map[string]int{"version": 1}), "the name is still free")
}
