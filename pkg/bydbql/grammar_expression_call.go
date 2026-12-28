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

import (
	"fmt"
	"strings"

	"github.com/apache/skywalking-banyandb/pkg/query/ql"
)

// The lexer restricts identifiers to ASCII. Leave aliases and unknown names
// to the schema-aware compiler so prepared syntax can serve any registry.
func (p *expressionParser) call(name string) (*GrammarExpression, error) {
	if !ql.ValidFunctionName(name) {
		if i := strings.LastIndexAny(name, "-*"); i >= 0 {
			return nil, fmt.Errorf("invalid function name %q: add spaces around %q", name, name[i])
		}
		return nil, fmt.Errorf("invalid function name %q", name)
	}
	name = strings.ToUpper(name)
	// Some special forms decline a match outside their scope (e.g. SUM in
	// WHERE or NOW in SELECT). They must not fall through to a scalar call.
	if ql.ReservedFunctionName(name) {
		return nil, fmt.Errorf("%s is not a scalar function", name)
	}
	p.pos += 2
	args, err := p.list()
	if err != nil {
		return nil, err
	}
	return &GrammarExpression{Op: "call", Function: ql.FunctionID(name), Args: args}, nil
}
