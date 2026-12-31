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

package cmd_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gbytes"
	"github.com/spf13/cobra"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/bydbctl/internal/cmd"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	transfertest "github.com/apache/skywalking-banyandb/pkg/test/transfer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
)

const (
	monitoringLogGroup  = "_monitoring_log"
	monitoringLogStream = "log"
)

// runBydbctl runs a command on a fresh root and returns its exit code and what it printed, the
// error included.
func runBydbctl(args ...string) (int, string) {
	cmd.ResetFlags()
	root := &cobra.Command{Use: "root", SilenceErrors: true, SilenceUsage: true}
	cmd.RootCmdFlags(root)
	cmd.SetTestArgs(args)
	root.SetArgs(args)
	out := gbytes.NewBuffer()
	root.SetOut(out)
	root.SetErr(out)
	err := root.ExecuteContext(context.Background())
	text := string(out.Contents())
	if err == nil {
		return 0, text
	}
	return exitcode.For(err), text + err.Error()
}

// nativeLogEntryOf is the entry of the native logs in the manifest of a.
func nativeLogEntryOf(a *transfertest.Artifact) *manifest.NativeLog {
	block, err := a.Manifest.RCABlock()
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	entry := &manifest.NativeLog{}
	ExpectWithOffset(1, json.Unmarshal(block.Sources[manifest.NativeLogSource], entry)).To(Succeed())
	return entry
}

// The server of these specs stores its own logs, and bydbctl collects them the way an operator does.
var _ = Describe("RCA collect of native logs", Ordered, func() {
	// ghost is a node that wrote nothing.
	const ghost = "10.255.255.1:17912"
	var addr, node, start, end string
	var conn *grpclib.ClientConn

	stamp := func(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z07:00") }
	collectArgs := func(output string, more ...string) []string {
		return append([]string{
			"rca", "collect", "--source", "native-log", "--nodes", addr, "--node", node, "--level", "info",
			"--start", start, "--end", end, "--output", output,
		}, more...)
	}
	// collect collects into a new directory and returns it too.
	collect := func(more ...string) (int, string, string) {
		output := filepath.Join(GinkgoT().TempDir(), "incident")
		code, text := runBydbctl(collectArgs(output, more...)...)
		return code, text, output
	}
	expectNoSession := func() {
		for _, f := range transfertest.List(conn) {
			ExpectWithOffset(1, f.GetNone()).NotTo(BeNil(), "%s holds no session", f.GetNodeId())
		}
	}

	BeforeAll(func() {
		DeferCleanup(func() {
			cmd.SetTestArgs(nil)
			cmd.ResetFlags()
		})
		start = stamp(time.Now().Add(-time.Minute))
		var closeServer func()
		addr, _, closeServer = setup.EmptyStandalone(nil, append([]string{"--stream-flush-timeout=500ms"}, setup.NativeLogFlags...)...)
		DeferCleanup(closeServer)
		// Only now: the start of a server in this process runs the initializer of bydbctl, which
		// creates the config file and remembers its directory for the specs that follow.
		home, savedHome := GinkgoT().TempDir(), os.Getenv("HOME")
		Expect(os.Setenv("HOME", home)).To(Succeed())
		DeferCleanup(func() {
			Expect(os.Setenv("HOME", savedHome)).To(Succeed())
			Expect(filepath.Join(home, ".bydbctl.yaml")).NotTo(BeAnExistingFile(), "the command neither reads nor creates it")
		})
		_, port, err := net.SplitHostPort(addr)
		Expect(err).NotTo(HaveOccurred())
		// The launcher sets --node-host=127.0.0.1, and the id of a node is its host and gRPC port.
		node = net.JoinHostPort("127.0.0.1", port)
		// By IP address: for a name, gRPC also asks the DNS server of the machine for a TXT record.
		addr = node
		conn, err = grpclib.NewClient(addr, grpclib.WithTransportCredentials(insecure.NewCredentials()))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(conn.Close)

		// A command sets the logger of the process anew, which ends the logs of the server. So they
		// have to be on the disk before the first command runs. A busy machine takes a while for it.
		Eventually(func(g Gomega) {
			frames, planErr := transfertest.Plan(conn, &transferv1.PlanRequest{Selectors: []*transferv1.Selector{
				{Catalog: commonv1.Catalog_CATALOG_STREAM, Groups: []string{monitoringLogGroup}},
			}})
			g.Expect(planErr).NotTo(HaveOccurred())
			var rows uint64
			for _, byNode := range transfertest.RowsByStageNode(frames, commonv1.Catalog_CATALOG_STREAM, monitoringLogGroup) {
				for _, n := range byNode {
					rows += n
				}
			}
			g.Expect(rows).To(BeNumerically(">", 10), "enough for the limits below")
		}, 6*flags.EventuallyTimeout, time.Second).Should(Succeed())
		end = stamp(time.Now())
	})

	It("ends with 0 when every row of every node and level is there", func() {
		code, text, output := collect("--node", node, "--level", "info")
		Expect(code).To(Equal(0), text)
		Expect(text).To(ContainSubstring("saved to " + output))
		a := transfertest.ReadArtifact(output, false)
		a.VerifyManifest()
		entry := nativeLogEntryOf(a)
		Expect(entry.Tool).To(HavePrefix("bydbctl "))
		Expect(entry.Scope.Producers).To(Equal([]string{node}), "the repeat is removed")
		Expect(entry.Scope.Levels).To(Equal([]string{"info"}))
		Expect(entry.ResultCoverage).To(Equal(manifest.CoverageComplete))
		Expect(entry.Limits).To(Equal(manifest.NativeLogLimits{MaxRows: 10000, MaxBytes: 32 << 20}))

		layout := a.VerifyLayouts()["stream/"+monitoringLogGroup]
		Expect(layout).NotTo(BeNil())
		cell := func(row map[string]string, tag string) string {
			idx, ok := layout.TagIndex(monitoringLogStream, "searchable", tag)
			Expect(ok).To(BeTrue(), tag)
			v, isNull, err := csvfmt.DecodeCell(row[layout.Header()[idx]], csvfmt.ValueString)
			Expect(err).NotTo(HaveOccurred())
			Expect(isNull).To(BeFalse(), tag)
			return v.(string)
		}
		var rows uint64
		for _, ofNode := range a.RowsOf("stream", monitoringLogGroup, monitoringLogStream) {
			for _, row := range ofNode {
				rows++
				Expect(cell(row, "node_id")).To(Equal(node))
				Expect(cell(row, "level")).To(Equal("info"))
			}
		}
		Expect(rows).To(BeNumerically(">", 1))
		Expect(entry.ProducerCoverage).To(HaveLen(1))
		Expect(entry.ProducerCoverage[0].Rows).To(Equal(map[string]uint64{"info": rows}))
		expectNoSession()
	})

	It("ends with 8 when a node has no rows", func() {
		code, text, output := collect("--node", ghost)
		Expect(code).To(Equal(exitcode.ExitIncomplete), text)
		Expect(text).To(ContainSubstring("a --node has no rows"))
		entry := nativeLogEntryOf(transfertest.ReadArtifact(output, false))
		Expect(entry.ResultCoverage).To(Equal(manifest.CoverageComplete))
		Expect(entry.ProducerCoverage[1].Producer).To(Equal(ghost))
		Expect(entry.ProducerCoverage[1].State).To(Equal(manifest.ProducerUnknown))
		expectNoSession()
	})

	DescribeTable("ends with 8 at a limit and says until when it is complete", func(stoppedBy string, more ...string) {
		// The node without rows is a second gap: the limit is the one to tell.
		code, text, output := collect(append(more, "--node", ghost)...)
		Expect(code).To(Equal(exitcode.ExitIncomplete), text)
		entry := nativeLogEntryOf(transfertest.ReadArtifact(output, false))
		Expect(entry.ResultCoverage).To(Equal(manifest.CoveragePartial))
		Expect(entry.StoppedBy).To(Equal(stoppedBy))
		Expect(entry.CoveredUntil).NotTo(BeEmpty())
		Expect(text).To(ContainSubstring("complete until " + entry.CoveredUntil))
		expectNoSession()
	},
		Entry("rows", "rows", "--max-rows", "1"),
		Entry("bytes", "bytes", "--max-bytes", "1KiB"),
	)

	It("tells the liaison the rate limit of the plan file", func() {
		plan := filepath.Join(GinkgoT().TempDir(), "plan.yaml")
		Expect(os.WriteFile(plan, []byte("connection:\n  rateLimit: 1MiB/s\n"), 0o600)).To(Succeed())
		code, text, _ := collect("--plan", plan)
		Expect(code).To(Equal(0), text)
		Expect(text).To(ContainSubstring("rate limit: liaison 1048576 bytes/s per liaison"))
		expectNoSession()
	})

	It("takes the metrics of the FODC agents into the same folder", func() {
		code, text, output := collect()
		Expect(code).To(Equal(0), text)
		logs := nativeLogEntryOf(transfertest.ReadArtifact(output, false))
		proxy := httptest.NewServer(rcaReply(rcaSeries("a", "x", "up", 1)))
		defer proxy.Close()
		code, text = runBydbctl("rca", "collect", "--source", "fodc-metrics", "--fodc", proxy.URL, "--pod", "a",
			"--start", at(0), "--end", at(100), "--output", output)
		Expect(code).To(Equal(exitcode.ExitIncomplete), text)
		both := transfertest.ReadArtifact(output, false)
		block, err := both.Manifest.RCABlock()
		Expect(err).NotTo(HaveOccurred())
		Expect(block.Sources).To(HaveLen(2))
		Expect(nativeLogEntryOf(both)).To(Equal(logs), "the entry of the logs is as it was")
	})

	It("ends with 2 and leaves an output that exists alone", func() {
		output := GinkgoT().TempDir()
		note := filepath.Join(output, "note")
		Expect(os.WriteFile(note, []byte("mine"), 0o600)).To(Succeed())
		code, text := runBydbctl(collectArgs(output)...)
		Expect(code).To(Equal(exitcode.ExitPreflight), text)
		Expect(text).To(ContainSubstring("exists"))
		files, err := os.ReadDir(output)
		Expect(err).NotTo(HaveOccurred())
		Expect(files).To(HaveLen(1))
		Expect(os.ReadFile(note)).To(Equal([]byte("mine")))
		expectNoSession()
	})

	It("ends with 3 when --timeout is over", func() {
		code, text, output := collect("--timeout", "1ms")
		Expect(code).To(Equal(exitcode.ExitRuntime), text)
		Expect(output).NotTo(BeADirectory())
		expectNoSession()
	})
})

var _ = Describe("RCA collect from a server without native logs", func() {
	It("ends with 1 and does not create the group", func() {
		DeferCleanup(func() {
			cmd.SetTestArgs(nil)
			cmd.ResetFlags()
		})
		addr, _, closeServer := setup.EmptyStandalone(nil)
		defer closeServer()
		_, port, err := net.SplitHostPort(addr)
		Expect(err).NotTo(HaveOccurred())
		addr = net.JoinHostPort("127.0.0.1", port)
		output := filepath.Join(GinkgoT().TempDir(), "incident")
		for range 2 {
			code, text := runBydbctl("rca", "collect", "--source", "native-log", "--nodes", addr, "--node", "a", "--level", "error",
				"--start", "2026-12-22T10:00:00Z", "--end", "2026-12-22T10:05:00Z", "--output", output)
			Expect(code).To(Equal(exitcode.ExitUsage), text)
			Expect(text).To(ContainSubstring(`"_monitoring_log" does not exist`))
			Expect(output).NotTo(BeADirectory())
		}
	})
})
