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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package cmdsetup

import (
	"bytes"
	"strings"
	"testing"
)

func TestPlanCacheFlagsRemoved(t *testing.T) {
	root := NewRoot()
	for _, role := range []string{"standalone", "liaison", "data"} {
		t.Run(role, func(t *testing.T) {
			cmd, _, findErr := root.Find([]string{role})
			if findErr != nil {
				t.Fatal(findErr)
			}
			var help bytes.Buffer
			cmd.SetOut(&help)
			cmd.SetErr(&help)
			if helpErr := cmd.Help(); helpErr != nil {
				t.Fatal(helpErr)
			}
			for _, name := range []string{
				"bydbql-plan-cache-size", "bydbql-plan-cache-max-bytes",
				"bydbql-plan-max-compiles", "bydbql-plan-max-in-flight",
			} {
				if cmd.Flags().Lookup(name) != nil || strings.Contains(help.String(), "--"+name) {
					t.Fatalf("removed flag --%s is still advertised", name)
				}
				parseErr := cmd.ParseFlags([]string{"--" + name + "=1"})
				if parseErr == nil || !strings.Contains(parseErr.Error(), "unknown flag: --"+name) {
					t.Fatalf("removed flag --%s must be rejected, got %v", name, parseErr)
				}
			}
		})
	}
}
