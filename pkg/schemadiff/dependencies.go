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

package schemadiff

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/api/validate"
)

type dependencyIssue struct {
	owner  ResourceID
	target ResourceID
	path   string
	reason string
}

func validateDependencies(resources map[ResourceID]proto.Message) error {
	issues := dependencyIssues(resources)
	if len(issues) > 0 {
		return fmt.Errorf("%s/%s/%s %s: %s", issues[0].owner.Kind, issues[0].owner.Group, issues[0].owner.Name, issues[0].path, issues[0].reason)
	}
	return nil
}

func checkProposedDependencies(before, after map[ResourceID]proto.Message, entries map[ResourceID]*ResourceReport) error {
	for _, issue := range dependencyIssues(after) {
		if before[issue.owner] == nil || before[issue.target] == nil {
			return fmt.Errorf("%s/%s/%s %s: %s", issue.owner.Kind, issue.owner.Group, issue.owner.Name, issue.path, issue.reason)
		}
		cause := issue.target
		if proto.Equal(before[cause], after[cause]) {
			cause = issue.owner
		}
		change := Change{
			Path: issue.path, Op: "effect", Result: ResultBreaking, Certainty: "known", Rule: "dependency-invalidated", Reason: issue.reason,
			Effects: []string{"old-queries", "old-writes"}, Basis: []string{"V"}, CausedBy: &Cause{ResourceID: cause, Path: issue.path},
		}
		addEffect(entries, issue.owner, cause, change)
	}
	return nil
}

func dependencyIssues(resources map[ResourceID]proto.Message) []dependencyIssue {
	issues := []dependencyIssue{}
	for _, id := range sortedIDs(resources) {
		m := resources[id]
		groupID := ResourceID{Kind: "group", Group: id.Group, Name: id.Group}
		if id.Kind != "group" {
			group, exists := resources[groupID].(*commonv1.Group)
			if !exists {
				issues = append(issues, dependencyIssue{id, groupID, "metadata.group", "group is missing from the comparison scope"})
				continue
			}
			if !catalogMatches(id.Kind, group.GetCatalog()) {
				issues = append(issues, dependencyIssue{id, groupID, "metadata.group", "resource kind does not match the group's catalog"})
			}
		}
		switch value := m.(type) {
		case *databasev1.Stream:
			issues = append(issues, missingTags(id, id, "entity.tagNames", value.GetEntity().GetTagNames(), tagPaths(value))...)
		case *databasev1.Measure:
			issues = append(issues, missingTags(id, id, "entity.tagNames", value.GetEntity().GetTagNames(), tagPaths(value))...)
			issues = append(issues, missingTags(id, id, "shardingKey.tagNames", value.GetShardingKey().GetTagNames(), tagPaths(value))...)
		case *databasev1.Trace:
			names := []string{value.GetTraceIdTagName(), value.GetSpanIdTagName(), value.GetTimestampTagName()}
			issues = append(issues, missingTags(id, id, "reservedTags", names, tagPaths(value))...)
		case *databasev1.IndexRuleBinding:
			issues = append(issues, bindingIssues(id, value, resources)...)
		case *databasev1.TopNAggregation:
			issues = append(issues, topNIssues(id, value, resources)...)
		case *commonv1.Group:
			if validate.PipelineHasSampler(value.GetPipeline()) {
				names := []string{}
				for candidate := range resources {
					if candidate.Kind == "trace" && candidate.Group == id.Group {
						names = append(names, candidate.Name)
					}
				}
				if len(names) > 1 {
					slices.Sort(names)
					issues = append(issues, dependencyIssue{id, id, "pipeline", fmt.Sprintf("sampler group has multiple traces: %v", names)})
				}
			}
		default:
		}
	}
	return issues
}

func catalogMatches(kind string, catalog commonv1.Catalog) bool {
	switch kind {
	case "stream":
		return catalog == commonv1.Catalog_CATALOG_STREAM
	case "measure", "topn":
		return catalog == commonv1.Catalog_CATALOG_MEASURE
	case "trace":
		return catalog == commonv1.Catalog_CATALOG_TRACE
	case "property":
		return catalog == commonv1.Catalog_CATALOG_PROPERTY
	case "indexRule", "indexRuleBinding":
		return catalog == commonv1.Catalog_CATALOG_STREAM || catalog == commonv1.Catalog_CATALOG_MEASURE || catalog == commonv1.Catalog_CATALOG_TRACE
	default:
		return false
	}
}

func missingTags(owner, target ResourceID, path string, names []string, tags map[string]string) []dependencyIssue {
	issues := []dependencyIssue{}
	for _, name := range names {
		if _, ok := tags[name]; !ok {
			issues = append(issues, dependencyIssue{owner, target, path, fmt.Sprintf("tag %q is not declared in %s/%s/%s", name, target.Kind, target.Group, target.Name)})
		}
	}
	return issues
}

func bindingIssues(id ResourceID, binding *databasev1.IndexRuleBinding, resources map[ResourceID]proto.Message) []dependencyIssue {
	issues := []dependencyIssue{}
	subject := bindingSubject(id.Group, binding)
	target, exists := resources[subject]
	if !exists {
		return []dependencyIssue{{id, subject, "subject", "binding subject is missing"}}
	}
	tags := tagPaths(target)
	for _, name := range binding.GetRules() {
		ruleID := ResourceID{Kind: "indexRule", Group: id.Group, Name: name}
		rule, ok := resources[ruleID].(*databasev1.IndexRule)
		if !ok {
			issues = append(issues, dependencyIssue{id, ruleID, "rules", "binding rule is missing: " + name})
			continue
		}
		issues = append(issues, missingTags(id, subject, "rules["+name+"].tags", rule.GetTags(), tags)...)
	}
	return issues
}

func topNIssues(id ResourceID, topn *databasev1.TopNAggregation, resources map[ResourceID]proto.Message) []dependencyIssue {
	md := topn.GetSourceMeasure()
	target := ResourceID{Kind: "measure", Group: md.GetGroup(), Name: md.GetName()}
	source, ok := resources[target].(*databasev1.Measure)
	if !ok {
		return []dependencyIssue{{id, target, "sourceMeasure", "TopN source measure is missing"}}
	}
	issues := []dependencyIssue{}
	found := false
	for _, field := range source.GetFields() {
		found = found || field.GetName() == topn.GetFieldName()
	}
	if !found {
		issues = append(issues, dependencyIssue{id, target, "fieldName", "TopN ranking field is missing: " + topn.GetFieldName()})
	}
	tags := tagPaths(source)
	issues = append(issues, missingTags(id, target, "groupByTagNames", topn.GetGroupByTagNames(), tags)...)
	issues = append(issues, missingTags(id, target, "criteria", criteriaTags(topn.GetCriteria()), tags)...)
	return issues
}

func criteriaTags(criteria *modelv1.Criteria) []string {
	if criteria == nil {
		return nil
	}
	if condition := criteria.GetCondition(); condition != nil {
		return []string{condition.GetName()}
	}
	expression := criteria.GetLe()
	return append(criteriaTags(expression.GetLeft()), criteriaTags(expression.GetRight())...)
}
