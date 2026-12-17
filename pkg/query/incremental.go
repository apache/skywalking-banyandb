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

package query

import "context"

type (
	incrementalResultsKey struct{}
	publicStreamKey       struct{}
)

// WithIncrementalResults tells a scan that its consumer gives each result up before it has asked for many more, so the scan
// should read in step with it and hold little. Without it a consumer is expected to collect the whole result.
func WithIncrementalResults(ctx context.Context) context.Context {
	return context.WithValue(ctx, incrementalResultsKey{}, true)
}

// IncrementalResults reports whether WithIncrementalResults was applied to ctx.
func IncrementalResults(ctx context.Context) bool {
	incremental, _ := ctx.Value(incrementalResultsKey{}).(bool)
	return incremental
}

// WithPublicStream tells a scan that its result goes straight to a public stream, so nothing of it may stay uncharged.
func WithPublicStream(ctx context.Context) context.Context {
	return context.WithValue(ctx, publicStreamKey{}, true)
}

// PublicStream reports whether WithPublicStream was applied to ctx.
func PublicStream(ctx context.Context) bool {
	public, _ := ctx.Value(publicStreamKey{}).(bool)
	return public
}
