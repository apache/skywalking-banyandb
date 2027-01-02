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

package data_collect_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gbytes"
	"github.com/onsi/gomega/gexec"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	transfertest "github.com/apache/skywalking-banyandb/pkg/test/transfer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
)

// breakDataNode stops the second data node for good, while the cluster still counts on it.
func (c *testCluster) breakDataNode() {
	c.config.NodeDiscovery.KeepStoppedNodes = true
	// The first entry removes the directory of the cluster, the next ones stop its data nodes.
	c.stops[2]()
	c.stops[2] = func() {}
}

// These specs run the program an operator runs, in a process of its own, against the cluster of the
// suite. The checks of the files and of the coverage are those of the exporter, in collect_test.go.
var _ = ginkgo.Describe("bydbctl rca collect", ginkgo.Ordered, func() {
	var program string

	start := func(args ...string) *gexec.Session {
		command := exec.Command(program, args...)
		// Nothing of the caller's settings: neither ~/.bydbctl.yaml nor BYDBCTL_*.
		command.Env = []string{"HOME=" + ginkgo.GinkgoT().TempDir(), "PATH=" + os.Getenv("PATH")}
		session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
		return session
	}
	// run waits for the end of the program and returns its exit code and what it printed.
	run := func(args ...string) (int, string) {
		session := start(args...)
		gomega.EventuallyWithOffset(1, session, flags.EventuallyTimeout).Should(gexec.Exit())
		return session.ExitCode(), string(session.Out.Contents()) + string(session.Err.Contents())
	}
	stamp := func(t time.Time) string { return t.Format("2006-01-02T15:04:05.000Z07:00") }
	// incident asks for the example of #14223, in the time zone of the test.
	incident := func(output string, more ...string) []string {
		begin := secondNoon.Add(-2 * time.Hour)
		return append([]string{
			"rca", "collect", "--source", "native-log", "--nodes", source.addr, "--node", incidentProducer, "--level", "error",
			"--start", stamp(begin), "--end", stamp(begin.Add(5 * time.Minute)), "--output", output,
		}, more...)
	}
	newOutput := func() string { return filepath.Join(ginkgo.GinkgoT().TempDir(), "incident") }

	ginkgo.BeforeAll(func() {
		var err error
		program, err = gexec.Build("github.com/apache/skywalking-banyandb/bydbctl/cmd/cli")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(gexec.CleanupBuildArtifacts)
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(sum(storedLogs(g, source.conn))).To(gomega.Equal(uint64(len(writtenLogs))))
		}, flags.EventuallyTimeout, time.Second).Should(gomega.Succeed())
	})

	ginkgo.It("exits with 0 when everything is there", func() {
		output := newOutput()
		code, text := run(incident(output, "--max-rows", "3")...)
		gomega.Expect(code).To(gomega.Equal(0), text)
		a := transfertest.ReadArtifact(output, false)
		a.VerifyManifest()
		rows := 0
		for _, ofNode := range a.RowsOf("stream", logGroup, logStream) {
			rows += len(ofNode)
		}
		gomega.Expect(rows).To(gomega.Equal(3), "L1, L2 and L3")
		expectNoSession(source)
	})

	ginkgo.DescribeTable("exits with 8 when the evidence has gaps", func(says string, more ...string) {
		output := newOutput()
		code, text := run(incident(output, more...)...)
		gomega.Expect(code).To(gomega.Equal(exitcode.ExitIncomplete), text)
		gomega.Expect(text).To(gomega.ContainSubstring(says))
		gomega.Expect(filepath.Join(output, manifest.FileName)).To(gomega.BeAnExistingFile())
		expectNoSession(source)
	},
		ginkgo.Entry("rows", "complete until", "--max-rows", "2"),
		ginkgo.Entry("bytes", "complete until", "--max-bytes", "1KiB", "--node", "p-0", "--node", "p-1", "--level", "warn",
			"--start", stamp(windowBegin), "--end", stamp(windowEnd)),
		ginkgo.Entry("a node without rows", "has no rows", "--node", absent),
	)

	ginkgo.It("exits with 1 for a bad flag", func() {
		output := newOutput()
		code, text := run(incident(output, "--level", "ERROR")...)
		gomega.Expect(code).To(gomega.Equal(exitcode.ExitUsage), text)
		gomega.Expect(output).NotTo(gomega.BeADirectory())
	})

	ginkgo.It("exits with 2 while somebody else holds the session", func() {
		var held string
		for _, f := range transfertest.MustPlan(source.conn, transfertest.CreateRequest([]*transferv1.Selector{{Catalog: commonv1.Catalog_CATALOG_STREAM}}, false)) {
			if c := f.GetCreated(); c != nil {
				held = c.GetSessionId()
			}
		}
		gomega.Expect(held).NotTo(gomega.BeEmpty())
		ginkgo.DeferCleanup(func() { transfertest.Release(source.conn, held) })
		output := newOutput()
		code, text := run(incident(output)...)
		gomega.Expect(code).To(gomega.Equal(exitcode.ExitPreflight), text)
		gomega.Expect(text).To(gomega.ContainSubstring(held))
		gomega.Expect(output).NotTo(gomega.BeADirectory())
	})

	ginkgo.It("exits with 3 on Ctrl-C, keeps the session and says how to release it", func() {
		var output, held string
		// Everything of the suite, so that the program is still reading when the signal comes. When
		// it comes too late all the same, the program is done and the run is tried again.
		everything := []string{"--start", stamp(firstNoon), "--end", stamp(secondNoon.Add(time.Hour))}
		for _, producer := range producers {
			everything = append(everything, "--node", producer)
		}
		gomega.Eventually(func(g gomega.Gomega) {
			output = newOutput()
			session := start(incident(output, everything...)...)
			g.Eventually(session.Out, flags.EventuallyTimeout, time.Millisecond).Should(gbytes.Say(" started: "))
			session.Interrupt()
			g.Eventually(session, flags.EventuallyTimeout).Should(gexec.Exit(exitcode.ExitRuntime))
			printed := string(session.Out.Contents()) + string(session.Err.Contents())
			release := regexp.MustCompile(`bydbctl data release-session --id ([0-9a-f]{32})`).FindStringSubmatch(printed)
			g.Expect(release).NotTo(gomega.BeNil(), printed)
			held = release[1]
		}, 3*flags.EventuallyTimeout, time.Millisecond).Should(gomega.Succeed())
		ginkgo.DeferCleanup(func() { transfertest.Release(source.conn, held) })
		for _, f := range transfertest.List(source.conn) {
			gomega.Expect(f.GetSession().GetSessionId()).To(gomega.Equal(held), f.GetNodeId())
		}
		gomega.Expect(filepath.Join(output, manifest.FileName)).NotTo(gomega.BeAnExistingFile())

		ginkgo.By("Refusing the folder of the interrupted run")
		code, text := run("data", "export", "--nodes", source.addr, "--selector", "catalog=stream", "--output", output)
		gomega.Expect(code).To(gomega.Equal(exitcode.ExitResume), text)
		code, text = run(incident(output)...)
		gomega.Expect(code).To(gomega.Equal(exitcode.ExitPreflight), text)

		ginkgo.By("Releasing the session with the printed command")
		code, text = run("data", "release-session", "--id", held, "--nodes", source.addr)
		gomega.Expect(code).To(gomega.Equal(0), text)
		expectNoSession(source)
		code, text = run(incident(newOutput())...)
		gomega.Expect(code).To(gomega.Equal(0), text)
	})

	ginkgo.It("exits with 3 when a data node cannot be reached", func() {
		broken := startCluster(2, loadLogSchema)
		ginkgo.DeferCleanup(broken.stop)
		output := newOutput()
		args := incident(output)
		for i, arg := range args {
			if arg == source.addr {
				args[i] = broken.addr
			}
		}
		code, text := run(args...)
		gomega.Expect(code).To(gomega.Equal(exitcode.ExitIncomplete), "both nodes are up and hold no rows: %s", text)
		broken.breakDataNode()
		output = newOutput()
		args[len(args)-1] = output
		code, text = run(args...)
		gomega.Expect(code).To(gomega.Equal(exitcode.ExitRuntime), text)
		gomega.Expect(filepath.Join(output, manifest.FileName)).NotTo(gomega.BeAnExistingFile())
	})
})
