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
	"context"
	"fmt"
	"strings"

	"github.com/apache/skywalking-banyandb/bydbctl/internal/tui/session"
	corebydbql "github.com/apache/skywalking-banyandb/pkg/bydbql"
)

const (
	missingTimeMessage  = "TIME clause is required for MEASURE, STREAM, TRACE, and SHOW TOP queries"
	missingLimitMessage = "LIMIT clause is required for SELECT queries"
)

// SemanticValidator validates BYDBQL syntax and lightweight semantic rules.
type SemanticValidator struct {
	parser *ParserValidator
}

// NewSemanticValidator creates a validator with semantic checks.
func NewSemanticValidator() *SemanticValidator {
	return &SemanticValidator{
		parser: NewParserValidator(),
	}
}

// Validate parses a query and applies semantic checks when schema context is available.
func (validator *SemanticValidator) Validate(_ context.Context, query string, schema *session.SchemaSnapshot) (session.ValidationReport, error) {
	grammar, report := validator.parser.parse(query)
	if !report.Valid || schema == nil {
		return report, nil
	}
	if message := semanticMessage(grammar, schema); message != "" {
		report.Valid = false
		report.Message = message
	}
	return report, nil
}

func semanticMessage(grammar *corebydbql.Grammar, schema *session.SchemaSnapshot) string {
	if resourceMessage := validateResourceIdentity(grammar, schema); resourceMessage != "" {
		return resourceMessage
	}
	if stmt := grammar.Select; stmt != nil && stmt.Projection.TopN == nil &&
		strings.EqualFold(stmt.From.ResourceType, session.ResourceTypeMeasure.String()) {
		return validateMeasureSelect(stmt, schema)
	}
	if message := validateQueryBounds(grammar); message != "" {
		return message
	}
	if message := validateOrderByIndex(grammar, schema); message != "" {
		return message
	}
	if identifierMessage := validateSchemaIdentifiers(grammar, schema); identifierMessage != "" {
		return identifierMessage
	}
	return validateTraceScanBounds(grammar, schema)
}

func validateResourceIdentity(grammar *corebydbql.Grammar, schema *session.SchemaSnapshot) string {
	var resourceType session.ResourceType
	var resourceName string
	var groups []string
	switch {
	case grammar.TopN != nil:
		resourceType = session.ResourceTypeTopN
		resourceName = grammar.TopN.From.ResourceName
		groups = grammar.TopN.From.In.Groups
	case grammar.Select != nil:
		resourceType = session.ResourceType(strings.ToUpper(grammar.Select.From.ResourceType))
		resourceName = grammar.Select.From.ResourceName
		groups = grammar.Select.From.In.Groups
	default:
		return ""
	}
	if schema.Type != "" && schema.Type != resourceType {
		return fmt.Sprintf("query resource type %s does not match schema type %s", resourceType, schema.Type)
	}
	if schema.Name != "" && schema.Name != resourceName {
		return fmt.Sprintf("query resource name %q does not match schema name %q", resourceName, schema.Name)
	}
	if len(schema.Groups) > 0 && session.SchemaKey(resourceType, resourceName, groups) != session.SchemaKey(schema.Type, schema.Name, schema.Groups) {
		return fmt.Sprintf("query groups %v do not match schema groups %v", groups, schema.Groups)
	}
	return ""
}

func validateQueryBounds(grammar *corebydbql.Grammar) string {
	if grammar.TopN != nil {
		if grammar.TopN.Time == nil {
			return missingTimeMessage
		}
		return ""
	}
	stmt := grammar.Select
	if stmt == nil {
		return ""
	}
	if stmt.Time == nil && !strings.EqualFold(strings.TrimSpace(stmt.From.ResourceType), session.ResourceTypeProperty.String()) {
		return missingTimeMessage
	}
	if stmt.Limit == nil {
		return missingLimitMessage
	}
	return ""
}

func validateOrderByIndex(grammar *corebydbql.Grammar, schema *session.SchemaSnapshot) string {
	orderField := extractOrderByField(grammar)
	if orderField == "" {
		return ""
	}
	sortableRules := sortableIndexRuleNames(schema)
	if len(sortableRules) == 0 || containsIndexedField(sortableRules, orderField) {
		return ""
	}
	if suggestion := suggestIndexedField(sortableRules, orderField); suggestion != "" {
		return fmt.Sprintf("ORDER BY index rule %q is not sortable; use %q or omit ORDER BY", orderField, suggestion)
	}
	return fmt.Sprintf("ORDER BY index rule %q is not sortable; omit ORDER BY or choose one of: %s", orderField, strings.Join(sortableRules, ", "))
}

func extractOrderByField(grammar *corebydbql.Grammar) string {
	if grammar.Select == nil || grammar.Select.OrderBy == nil {
		return ""
	}
	orderBy := grammar.Select.OrderBy
	if orderBy.Tail.DirOnly != nil || orderBy.Tail.WithIdent == nil || orderBy.Tail.WithIdent.Identifier == nil {
		return ""
	}
	fieldName, nameErr := orderBy.Tail.WithIdent.Identifier.ToString(false)
	if nameErr != nil {
		return ""
	}
	fieldName = strings.TrimSpace(fieldName)
	if fieldName == "TIME" {
		return ""
	}
	return fieldName
}

func sortableIndexRuleNames(schema *session.SchemaSnapshot) []string {
	if schema == nil {
		return nil
	}
	if len(schema.SortableIndexes) == 0 {
		return append([]string(nil), schema.IndexedFields...)
	}
	ruleNames := make([]string, 0, len(schema.SortableIndexes))
	for _, sortableIndex := range schema.SortableIndexes {
		if ruleName := strings.TrimSpace(sortableIndex.RuleName); ruleName != "" {
			ruleNames = append(ruleNames, ruleName)
		}
	}
	return ruleNames
}

func containsIndexedField(indexedFields []string, fieldName string) bool {
	for _, indexedField := range indexedFields {
		if indexedField == fieldName {
			return true
		}
	}
	return false
}

func suggestIndexedField(indexedFields []string, fieldName string) string {
	lowerField := strings.ToLower(fieldName)
	for _, indexedField := range indexedFields {
		lowerIndexed := strings.ToLower(indexedField)
		if strings.Contains(lowerIndexed, lowerField) || strings.Contains(lowerField, lowerIndexed) {
			return indexedField
		}
	}
	return ""
}
