// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses this
// file to you under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain a
// copy of the License at http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package validate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
)

func TestCloudStorageDuplicateStageNames(t *testing.T) {
	previous := cloudGroup("cold", true, &commonv1.CloudStorage{Provider: "s3", Target: "bucket-a"})
	for _, name := range []string{"cold", "COLD"} {
		t.Run(name, func(t *testing.T) {
			next := cloudGroup(name, true, &commonv1.CloudStorage{Provider: "s3", Target: "bucket-b"})
			next.ResourceOpts.Stages = append(next.ResourceOpts.Stages, previous.ResourceOpts.Stages[0])
			require.ErrorContains(t, Group(next), "duplicate name")
			require.ErrorContains(t, GroupUpdate(previous, next), "duplicate name")
		})
	}
}

func TestCloudStorageStringLimits(t *testing.T) {
	cases := []struct {
		storage   *commonv1.CloudStorage
		name      string
		wantError bool
	}{
		{&commonv1.CloudStorage{Provider: "s3", Target: "bucket", Prefix: "cluster/region", Identity: "role"}, "valid nested prefix", false},
		{&commonv1.CloudStorage{Provider: "s3", Target: strings.Repeat("a", 1025)}, "large target", true},
		{&commonv1.CloudStorage{Provider: "s3", Target: "bucket/other"}, "target path", true},
		{&commonv1.CloudStorage{Provider: "s3", Target: "bucket", Prefix: strings.Repeat("a", 1025)}, "large prefix", true},
		{&commonv1.CloudStorage{Provider: "s3", Target: "bucket", Prefix: "/root"}, "absolute prefix", true},
		{&commonv1.CloudStorage{Provider: "s3", Target: "bucket", Prefix: "a/../b"}, "parent prefix", true},
		{&commonv1.CloudStorage{Provider: "s3", Target: "bucket", Prefix: "a/./b"}, "dot prefix", true},
		{&commonv1.CloudStorage{Provider: "s3", Target: "bucket", Prefix: `a\b`}, "backslash prefix", true},
		{&commonv1.CloudStorage{Provider: "s3", Target: "bucket", Identity: strings.Repeat("a", 1025)}, "large identity", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Group(cloudGroup("cold", true, tc.storage))
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
