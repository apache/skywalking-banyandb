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
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
)

func TestApplyCloudVerifyOverride(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		initial bool
		want    bool
	}{
		{name: "no_flag_preserves_true", args: nil, initial: true, want: true},
		{name: "no_flag_preserves_false", args: nil, initial: false, want: false},
		{name: "verify_flag_enables", args: []string{"--verify-cloud-storage"}, initial: false, want: true},
		{name: "verify_flag_explicit_false", args: []string{"--verify-cloud-storage=false"}, initial: true, want: false},
		{name: "skip_flag_overrides_yaml_true", args: []string{"--skip-verification"}, initial: true, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var verifyFlag, skipFlag bool
			c := &cobra.Command{Use: "test"}
			bindCloudVerifyFlags(c, &verifyFlag, &skipFlag)
			require.NoError(t, c.ParseFlags(tc.args))

			g := &commonv1.Group{ResourceOpts: &commonv1.ResourceOpts{
				Stages: []*commonv1.LifecycleStage{
					{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{
						Provider: "s3", Target: "banyandb-cold", VerifyOnSave: tc.initial,
					}},
				},
			}}
			applyCloudVerifyOverride(c, g, verifyFlag, skipFlag)
			require.Equal(t, tc.want, g.ResourceOpts.Stages[0].CloudStorage.VerifyOnSave)
		})
	}
}

func TestGroupCloudVerifyFlagsMutuallyExclusive(t *testing.T) {
	for _, sub := range []string{"create", "update"} {
		t.Run(sub, func(t *testing.T) {
			root := &cobra.Command{Use: "root"}
			RootCmdFlags(root)
			var out bytes.Buffer
			root.SetOut(&out)
			root.SetErr(&out)
			root.SetArgs([]string{"group", sub, "--verify-cloud-storage", "--skip-verification", "-f", "-"})
			err := root.Execute()
			require.ErrorContains(t, err, "if any flags in the group [verify-cloud-storage skip-verification] are set none of the others can be")
		})
	}
}
