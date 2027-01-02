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

package bydbql

import "testing"

func TestIsReadOnly(t *testing.T) {
	const selectQuery = "SELECT endpoint FROM MEASURE service_latency IN production TIME > '-30m'"
	const filter = selectQuery + " WHERE endpoint = "
	const scalar = "SELECT CONCAT('DELETE; ', LOWER(endpoint)) AS label FROM production.service_latency WHERE time >= ? LIMIT 10"
	const topN = "SHOW TOP 10 FROM MEASURE endpoint_latency IN sw_metrics TIME > '-30m'"

	tests := []struct {
		name  string
		query string
		want  bool
	}{
		{"select", selectQuery + " LIMIT 10", true},
		{"scalar with quoted separators", scalar, true},
		{"scalar with appended write", scalar + "; DROP MEASURE foo IN production", false},
		{"incomplete scalar", "SELECT LOWER(endpoint FROM production.service_latency", false},
		{"show top", topN + " ORDER BY DESC", true},
		{"create in literal", filter + "'failed to CREATE USER'", true},
		{"update in literal", filter + "'retry UPDATE request'", true},
		{"delete in literal", filter + "'HTTP DELETE ORDER'", true},
		{"drop in literal", filter + "'cannot DROP TABLE'", true},
		{"apply in literal", filter + "'please APPLY changes'", true},
		{"insert in literal", filter + "'slow INSERT statement'", true},
		{"alter in literal", filter + "'failed to ALTER TABLE'", true},
		{"show top with literal", topN + " WHERE service = 'HTTP dElEtE ORDER' ORDER BY DESC", true},
		{"keyword identifier", "SELECT delete FROM MEASURE service_latency IN production", true},
		{"quoted separators", filter + "'a; -- b /* c */'", true},
		{"mixed case and whitespace", "\t sElEcT * fRoM MEASURE m IN g \r\n", true},
		{"two queries", selectQuery + "; " + selectQuery, false},
		{"appended write", selectQuery + "; DROP MEASURE foo IN production", false},
		{"trailing semicolon", selectQuery + ";", false},
		{"line comment", selectQuery + " -- comment", false},
		{"block comment", selectQuery + " /* comment */", false},
		{"ddl", "CREATE MEASURE foo IN production", false},
		{"write", "DELETE FROM STREAM events IN production", false},
		{"incomplete select", "SELECT FROM", false},
		{"empty", "", false},
		{"whitespace", " \t\n", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsReadOnly(tt.query); got != tt.want {
				t.Errorf("IsReadOnly(%q) = %t, want %t", tt.query, got, tt.want)
			}
		})
	}
}
