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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"sigs.k8s.io/yaml"

	"github.com/apache/skywalking-banyandb/pkg/schemadiff"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
)

type schemaDiffFlags struct {
	file, from, to, target, at, output string
}

func newSchemaCmd() *cobra.Command {
	schemaCmd := &cobra.Command{Use: "schema", Short: "Inspect schema compatibility without changing the server", SilenceUsage: true, SilenceErrors: true}
	flags := &schemaDiffFlags{}
	diffCmd := &cobra.Command{
		Use: "diff", Short: "Compare desired schema files with a server or another complete snapshot",
		Long: "Compare schemas without applying them. The initial ruleset supports only target commit " + schemadiff.TargetVersion + ".",
		RunE: func(command *cobra.Command, args []string) error {
			if len(args) != 0 {
				return schemaDiffFailure(command, flags, exitcode.ExitUsage, "invalid-arguments", fmt.Errorf("schema diff takes no positional arguments"))
			}
			return runSchemaDiff(command, flags)
		},
	}
	diffCmd.Flags().StringVarP(&flags.file, "file", "f", "", "Directory of desired resources to overlay on the live schema")
	diffCmd.Flags().StringVar(&flags.from, "from", "", "Directory containing the complete source snapshot")
	diffCmd.Flags().StringVar(&flags.to, "to", "", "Directory containing the complete desired snapshot")
	diffCmd.Flags().StringVar(&flags.target, "target-version", "", "Declared implementation version; supported: "+schemadiff.TargetVersion)
	diffCmd.Flags().StringVar(&flags.at, "at", "", "Offline evaluation time (RFC3339); defaults to now")
	diffCmd.Flags().StringVarP(&flags.output, "output", "o", "text", "Output format: text, json or yaml")
	bindTLSRelatedFlag(diffCmd)
	schemaCmd.AddCommand(diffCmd)
	return schemaCmd
}

func isSchemaCommand(command *cobra.Command) bool {
	for current := command; current != nil; current = current.Parent() {
		if current.Name() == "schema" && current.Parent() != nil && current.Parent().Parent() == nil {
			return true
		}
	}
	return false
}

func runSchemaDiff(command *cobra.Command, flags *schemaDiffFlags) error {
	if flags.output != "text" && flags.output != "json" && flags.output != "yaml" {
		return schemaDiffFailure(command, flags, exitcode.ExitUsage, "invalid-output", fmt.Errorf("unsupported output format %q", flags.output))
	}
	if flags.target == "" {
		return schemaDiffFailure(command, flags, exitcode.ExitUsage, "missing-target", fmt.Errorf("--target-version is required"))
	}
	if flags.target != schemadiff.TargetVersion {
		return schemaDiffFailure(command, flags, exitcode.ExitRuntime, "unsupported-target",
			fmt.Errorf("unsupported target %q; supported: %s", flags.target, schemadiff.TargetVersion))
	}
	live := flags.file != ""
	if (live && (flags.from != "" || flags.to != "" || flags.at != "")) || (!live && (flags.from == "" || flags.to == "")) {
		return schemaDiffFailure(command, flags, exitcode.ExitUsage, "invalid-mode", fmt.Errorf("use either --file or both --from and --to; --at is offline only"))
	}
	if live && explicitRootFlags["group"] {
		return schemaDiffFailure(command, flags, exitcode.ExitUsage, "invalid-scope", fmt.Errorf("schema diff derives group scope from files; --group is not accepted"))
	}
	now := time.Now().UTC()
	if flags.at != "" {
		parsed, parseErr := time.Parse(time.RFC3339Nano, flags.at)
		if parseErr != nil {
			return schemaDiffFailure(command, flags, exitcode.ExitUsage, "invalid-time", parseErr)
		}
		now = parsed.UTC()
	}
	opts := schemadiff.Options{TargetVersion: flags.target, EvaluatedAt: now, Mode: schemadiff.ModeSnapshot, CollectionConsistency: "offline"}
	var before, after *schemadiff.Schemas
	var err error
	if live {
		opts.Mode, opts.CollectionConsistency = schemadiff.ModeServer, "double-read"
		after, err = loadSchemaDirectory(flags.file)
		if err == nil {
			err = readSchemaConfig()
		}
		if err != nil {
			return schemaDiffFailure(command, flags, exitcode.ExitUsage, "invalid-input", err)
		}
		before, err = collectStableSchema(command.Context(), after)
		if err != nil {
			return schemaDiffFailure(command, flags, exitcode.For(err), "collection-failed", err)
		}
		opts.EvaluatedAt = time.Now().UTC()
	} else {
		before, err = loadSchemaDirectory(flags.from)
		if err == nil {
			after, err = loadSchemaDirectory(flags.to)
		}
		if err != nil {
			return schemaDiffFailure(command, flags, exitcode.ExitUsage, "invalid-input", err)
		}
	}
	report, compareErr := schemadiff.Compare(before, after, opts)
	if compareErr != nil && report == nil {
		return schemaDiffFailure(command, flags, exitcode.ExitRuntime, "comparison-failed", compareErr)
	}
	if printErr := printSchemaReport(command.OutOrStdout(), flags.output, report); printErr != nil {
		return exitcode.Exit(exitcode.ExitRuntime, "write schema report: %w", printErr)
	}
	if compareErr != nil {
		return exitcode.Exit(schemaComparisonErrorCode(report, live), "schema comparison failed: %w", compareErr)
	}
	if code := report.ExitCode(); code != 0 {
		return exitcode.Exit(code, "schema diff: %s", report.Result)
	}
	return nil
}

// readSchemaConfig loads an existing configuration but never creates one.
func readSchemaConfig() error {
	if cfgFile == "-" {
		return nil
	}
	if cfgFile != "" {
		viper.SetConfigFile(cfgFile)
	} else {
		userDir, err := os.UserHomeDir()
		if err != nil {
			return fmt.Errorf("locate configuration: %w", err)
		}
		configPath := filepath.Join(userDir, ".bydbctl.yaml")
		if _, statErr := os.Stat(configPath); errors.Is(statErr, os.ErrNotExist) {
			return nil
		} else if statErr != nil {
			return statErr
		}
		viper.SetConfigFile(configPath)
	}
	if err := viper.ReadInConfig(); err != nil {
		return fmt.Errorf("read configuration: %w", err)
	}
	return nil
}

func schemaDiffFailure(command *cobra.Command, flags *schemaDiffFlags, code int, id string, err error) error {
	report := &schemadiff.Report{
		ReportVersion: "1", RulesetVersion: schemadiff.RulesetVersion, Result: schemadiff.ResultError,
		TargetVersion: flags.target, VersionSource: "declared", Errors: []schemadiff.Diagnostic{{Code: id, Message: err.Error()}},
	}
	if printErr := printSchemaReport(command.OutOrStdout(), flags.output, report); printErr != nil {
		return exitcode.Exit(exitcode.ExitRuntime, "write schema error report: %w", printErr)
	}
	return exitcode.Exit(code, "%w", err)
}

func printSchemaReport(writer io.Writer, format string, report *schemadiff.Report) error {
	if format == "json" {
		encoder := json.NewEncoder(writer)
		encoder.SetIndent("", "  ")
		return encoder.Encode(report)
	}
	if format == "yaml" {
		data, err := json.Marshal(report)
		if err != nil {
			return err
		}
		data, err = yaml.JSONToYAML(data)
		if err != nil {
			return err
		}
		_, err = writer.Write(data)
		return err
	}
	return printSchemaText(writer, report)
}

func printSchemaText(writer io.Writer, report *schemadiff.Report) error {
	output := fmt.Appendf(nil, "Schema comparison: %s\n", report.Result)
	output = fmt.Appendf(output, "Report: %s; ruleset: %s\nTarget: %s (%s); evaluated at: %s\n",
		report.ReportVersion, report.RulesetVersion, report.TargetVersion, report.VersionSource, report.EvaluatedAt)
	output = fmt.Appendf(output, "Mode: %s; collection: %s; groups: %s\nSource fingerprint: %s\nDesired fingerprint: %s\n",
		report.Mode, report.CollectionConsistency, strings.Join(report.Scope, ", "), report.SourceFingerprint, report.DesiredFingerprint)
	for _, assumption := range report.Assumptions {
		output = fmt.Appendf(output, "Assumption: %s\n", assumption)
	}
	for _, resource := range report.Resources {
		output = fmt.Appendf(output, "\n%s %s/%s: %s, %s (indirectly affected: %t)\n",
			resource.Kind, resource.Group, resource.Name, resource.Status, resource.Result, resource.Affected)
		for _, change := range resource.Changes {
			output = fmt.Appendf(output, "  %s %s: %s (%s; rule %s)\n    %s\n",
				change.Op, change.Path, change.Result, change.Certainty, change.Rule, change.Reason)
			output = fmt.Appendf(output, "    effects: %s; evidence: %s\n", strings.Join(change.Effects, ", "), strings.Join(change.Basis, ", "))
			if change.Old != nil || change.New != nil {
				values, err := json.Marshal(map[string]any{"old": change.Old, "new": change.New})
				if err != nil {
					return err
				}
				output = fmt.Appendf(output, "    values: %s\n", values)
			}
			if change.EffectiveAt != "" {
				output = fmt.Appendf(output, "    effective %s: %s\n", change.Phase, change.EffectiveAt)
			}
			if change.CausedBy != nil {
				cause := change.CausedBy
				output = fmt.Appendf(output, "    caused by: %s %s/%s %s\n", cause.Kind, cause.Group, cause.Name, cause.Path)
			}
		}
	}
	for _, diagnostic := range report.Errors {
		output = fmt.Appendf(output, "Error [%s]: %s\n", diagnostic.Code, diagnostic.Message)
	}
	keys := make([]string, 0, len(report.Summary))
	for key := range report.Summary {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	output = append(output, "Summary:"...)
	for _, key := range keys {
		output = fmt.Appendf(output, " %s=%d", key, report.Summary[key])
	}
	output = append(output, '\n')
	_, err := writer.Write(output)
	return err
}

func schemaComparisonErrorCode(report *schemadiff.Report, live bool) int {
	for _, diagnostic := range report.Errors {
		switch diagnostic.Code {
		case "invalid-schema":
			return exitcode.ExitUsage
		case "invalid-baseline", "incomplete-baseline", "incomplete-proposal", "unknown-schema":
			if !live {
				return exitcode.ExitUsage
			}
		default:
		}
	}
	return exitcode.ExitRuntime
}
