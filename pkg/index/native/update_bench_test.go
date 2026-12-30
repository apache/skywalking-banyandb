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

package native

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// BenchmarkUpdateExistingDocuments replaces every document of an index once, in batches of 1,000, as an index-mode
// measure does when all its rows get a new value.
func BenchmarkUpdateExistingDocuments(b *testing.B) {
	for _, stored := range []int{5000, 10000, 20000, 40000} {
		b.Run(fmt.Sprintf("%d documents", stored), func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Path: b.TempDir(), CompactionThreshold: -1})
				require.NoError(b, err)
				batch := func(from, size int) Batch {
					docs := make([]Document, size)
					for i := range docs {
						docs[i] = Document{Identifier: fmt.Appendf(nil, "service-%08d", from+i)}
					}
					return Batch{Documents: docs}
				}
				require.NoError(b, owner.Batch(context.Background(), batch(0, stored)))
				b.StartTimer()
				for from := 0; from < stored; from += 1000 {
					require.NoError(b, owner.Batch(context.Background(), batch(from, 1000)))
				}
				b.StopTimer()
				require.NoError(b, owner.Close())
			}
		})
	}
}
