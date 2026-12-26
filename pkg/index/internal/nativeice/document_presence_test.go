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

package nativeice

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

func TestDocumentHasValuesPresenceAndAdmission(t *testing.T) {
	payload, err := EncodeSegment(Generation{Documents: []EncodeDocument{
		{Identifier: []byte("empty"), Fields: []EncodeField{{Name: "score", Value: []byte{}, Sort: true}}},
		{Identifier: []byte("missing")},
		{Identifier: []byte("repeated"), Fields: []EncodeField{{Name: "score", Value: []byte("a"), Sort: true}, {Name: "score", Value: []byte("b"), Sort: true}}},
	}})
	require.NoError(t, err)
	reader, err := OpenSegment(payload)
	require.NoError(t, err)
	var charged int64
	ctx, scope := query.WithAllocationScope(context.Background(), func(size int64) error {
		charged += size
		return nil
	}, func(size int64) { charged -= size })
	for pass := 0; pass < 3; pass++ {
		before := charged
		for number, want := range []bool{true, false, true} {
			present, probeErr := reader.DocumentHasValuesContext(ctx, "score", uint64(number))
			require.NoError(t, probeErr)
			require.Equal(t, want, present)
		}
		if pass > 0 {
			require.Equal(t, before, charged, "repeated probes must not accumulate per-document allocations")
		}
	}
	present, err := reader.DocumentHasValuesContext(ctx, "absent", 0)
	require.NoError(t, err)
	require.False(t, present)
	_, err = reader.DocumentHasValuesContext(ctx, "score", 3)
	require.Error(t, err)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = reader.DocumentHasValuesContext(canceled, "score", 0)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, scope.Close())
	require.Zero(t, charged)
	require.NoError(t, reader.Close())
	_, err = reader.DocumentHasValuesContext(context.Background(), "score", 0)
	require.ErrorIs(t, err, ErrReaderClosed)
}
