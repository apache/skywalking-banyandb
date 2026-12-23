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
	"context"
	"fmt"
	"os/signal"
	"syscall"

	"github.com/go-resty/resty/v2"
	"github.com/spf13/cobra"

	"github.com/apache/skywalking-banyandb/pkg/version"
)

const (
	bydbqlQueryPath       = "/api/v1/bydbql/query"
	bydbqlStreamQueryPath = "/api/v1/bydbql/query/stream"

	outputYAML   = "yaml"
	outputNDJSON = "ndjson"
)

func newQueryCmd() *cobra.Command {
	var stream bool
	var output string
	queryCmd := &cobra.Command{
		Use:     "query [--stream [--output yaml|ndjson]] -f [file|dir|-]",
		Version: version.Build(),
		Short:   "Run a BydbQL query",
		Long: `Run a BydbQL query. The input is a YAML request with the statement in "query" and its parameters, if any, in "params".

With --stream the server sends the result while the query runs, and each part is printed as it arrives. A server that
cannot stream the query answers with an error. A command that fails after it printed rows printed an incomplete result.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !stream {
				if cmd.Flags().Changed("output") {
					return fmt.Errorf("--output requires --stream")
				}
				return rest(cmd.OutOrStdout(), func() ([]reqBody, error) { return simpleParseFromYAML(cmd.InOrStdin()) },
					func(request request) (*resty.Response, error) {
						return request.req.SetBody(request.data).Post(getPath(bydbqlQueryPath))
					}, yamlPrinter, enableTLS, insecure, cert)
			}
			if output != outputYAML && output != outputNDJSON {
				return fmt.Errorf("unknown output %q: use %s or %s", output, outputYAML, outputNDJSON)
			}
			requests, err := simpleParseFromYAML(cmd.InOrStdin())
			if err != nil {
				return err
			}
			// The usage text would hide why a running query failed.
			cmd.SilenceUsage = true
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			// A second signal ends the process even if the output is blocked.
			defer context.AfterFunc(ctx, stop)()
			for i, request := range requests {
				if err = streamQuery(ctx, cmd.OutOrStdout(), cmd.ErrOrStderr(), i, request.data, output); err != nil {
					return err
				}
			}
			return nil
		},
	}
	queryCmd.Flags().BoolVar(&stream, "stream", false, "Stream the result and print it as it arrives")
	queryCmd.Flags().StringVar(&output, "output", outputYAML, "Output of --stream: yaml, or ndjson with one row per line")
	bindFileFlag(queryCmd)
	bindTLSRelatedFlag(queryCmd)
	return queryCmd
}
