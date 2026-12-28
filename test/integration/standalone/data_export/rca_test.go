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

package data_export_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	transfertest "github.com/apache/skywalking-banyandb/pkg/test/transfer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/rca"
)

var _ = ginkgo.Describe("FODC metrics in the folder of an export", ginkgo.Ordered, func() {
	end := time.Now().Truncate(time.Second)
	reply := fmt.Sprintf(`[{"agent_id":"a","data":[{"timestamp":%q,"value":1}],"labels":{},"name":"up","pod_name":"data-0"}]`,
		end.Add(-time.Second).Format(time.RFC3339))
	collect := func(out string, handler http.HandlerFunc) error {
		srv := httptest.NewServer(handler)
		defer srv.Close()
		proxy, err := url.Parse(srv.URL)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		return rca.CollectMetrics(context.Background(), rca.Metrics{
			Proxy: proxy, Output: out, Pods: []string{"data-0"}, Start: end.Add(-time.Minute), End: end, MaxBytes: 1 << 20,
		}, io.Discard)
	}
	answer := func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, reply) }
	importable := func(out string) {
		opts := transfertest.DefaultImportOptions(out)
		opts.DryRun = true
		run := transfertest.RunImport(context.Background(), grpcAddr, opts, nil)
		gomega.ExpectWithOffset(1, run.Err).NotTo(gomega.HaveOccurred(), run.Log)
	}

	ginkgo.BeforeAll(func() {
		waitForFlushedData()
		expectNoSession()
	})

	ginkgo.It("refuses the metrics while the export runs, and adds them to the finished one", func() {
		out := filepath.Join(ginkgo.GinkgoT().TempDir(), "export")
		opts := transfertest.DefaultExportOptions(out)
		opts.Checkpoint = filepath.Join(ginkgo.GinkgoT().TempDir(), "progress.json")
		var during error
		tried := false
		run := transfertest.RunExport(context.Background(), grpcAddr, opts, func(line string) {
			if !tried && strings.Contains(line, " started: ") {
				tried = true
				during = collect(out, answer)
			}
		})
		gomega.Expect(run.Err).NotTo(gomega.HaveOccurred(), run.Log)
		gomega.Expect(tried).To(gomega.BeTrue())
		gomega.Expect(exitcode.For(during)).To(gomega.Equal(exitcode.ExitPreflight), "%v", during)
		gomega.Expect(during).To(gomega.MatchError(gomega.ContainSubstring("another bydbctl is using")))

		before := tree(out)
		gomega.Expect(exitcode.For(collect(out, answer))).To(gomega.Equal(exitcode.ExitIncomplete))
		after := tree(out)
		samples, path := filepath.Join(out, "rca", "fodc_metrics", "samples.csv"), filepath.Join(out, manifest.FileName)
		gomega.Expect(after).To(gomega.HaveKey(samples))
		var was, is map[string]any
		gomega.Expect(json.Unmarshal([]byte(before[path]), &was)).To(gomega.Succeed())
		gomega.Expect(json.Unmarshal([]byte(after[path]), &is)).To(gomega.Succeed())
		gomega.Expect(is).To(gomega.HaveKey("rca"))
		delete(is, "rca")
		gomega.Expect(is).To(gomega.Equal(was))
		delete(after, samples)
		delete(after, path)
		delete(before, path)
		gomega.Expect(after).To(gomega.Equal(before), "the files of the export stay as they are")
		importable(out)
	})

	ginkgo.It("refuses an export while the metrics are collected", func() {
		out := filepath.Join(ginkgo.GinkgoT().TempDir(), "metrics")
		opts := transfertest.DefaultExportOptions(out)
		opts.Checkpoint = filepath.Join(ginkgo.GinkgoT().TempDir(), "progress.json")
		var during transfertest.ExportRun
		err := collect(out, func(w http.ResponseWriter, r *http.Request) {
			defer ginkgo.GinkgoRecover()
			ctx, cancel := context.WithTimeout(r.Context(), flags.EventuallyTimeout)
			defer cancel()
			during = transfertest.RunExport(ctx, grpcAddr, opts, nil)
			answer(w, r)
		})
		gomega.Expect(during.ExitCode()).To(gomega.Equal(exitcode.ExitUsage), during.Log)
		gomega.Expect(exitcode.For(err)).To(gomega.Equal(exitcode.ExitIncomplete), "%v", err)
		importable(out)
		expectNoSession()
	})
})
