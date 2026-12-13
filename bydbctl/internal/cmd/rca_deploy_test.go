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
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/cobra"

	"github.com/apache/skywalking-banyandb/bydbctl/internal/cmd"
	"github.com/apache/skywalking-banyandb/bydbctl/internal/rca"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
)

// These specs run `bydbctl rca collect` against a real standalone node, not the fixture server
// of TestRCANativeLogCollect: the node stores its own logs, and the CLI reads them back over
// the same HTTP gateway an operator would use.
var _ = Describe("RCA native-log collect against a running node", func() {
	const (
		rcaIncomplete = 8
		ghostNode     = "10.255.255.1:17912"
	)
	var (
		workDir   string
		windowLow time.Time
	)

	BeforeEach(func() {
		DeferCleanup(cmd.ResetFlags)
		workDir = GinkgoT().TempDir()
		windowLow = time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
	})

	// configState identifies the content of ~/.bydbctl.yaml. The node under test runs in this
	// process and its start-up goes through bydbctl's config initializer, as in every spec of
	// this suite, so the file may exist; what matters here is that a collect leaves it exactly
	// as it found it.
	configState := func() string {
		home, err := os.UserHomeDir()
		Expect(err).NotTo(HaveOccurred())
		content, err := os.ReadFile(filepath.Join(home, ".bydbctl.yaml"))
		if err != nil {
			return "absent"
		}
		sum := sha256.Sum256(content)
		return hex.EncodeToString(sum[:])
	}

	// collect runs the CLI once and returns its exit code and what it printed.
	collect := func(addr string, args ...string) (int, string) {
		cmd.ResetFlags()
		root := &cobra.Command{Use: "root"}
		cmd.RootCmdFlags(root)
		full := append([]string{"rca", "collect", "-a", addr, "--source", "native-log"}, args...)
		cmd.SetTestArgs(full)
		root.SetArgs(full)
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		before := configState()
		err := root.Execute()
		Expect(configState()).To(Equal(before), "rca collect touched the config file")
		var exitErr *exitcode.ExitError
		switch {
		case err == nil:
			return 0, out.String()
		case errors.As(err, &exitErr):
			return exitErr.Code, out.String() + exitErr.Error()
		default:
			return -1, out.String() + err.Error()
		}
	}

	// manifestOf returns the only source entry of the workspace in dir.
	manifestOf := func(dir string) rca.NativeLogSource {
		raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
		Expect(err).NotTo(HaveOccurred())
		var m rca.Manifest
		Expect(json.Unmarshal(raw, &m)).To(Succeed())
		Expect(m.WorkspaceVersion).To(Equal(rca.WorkspaceVersion))
		Expect(m.Private).To(BeTrue())
		Expect(m.Sources).To(HaveLen(1))
		var src rca.NativeLogSource
		Expect(json.Unmarshal(m.Sources[0], &src)).To(Succeed())
		return src
	}

	stamp := func(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

	groupStatus := func(addr string) int {
		resp, err := http.Get(addr + "/api/v1/group/schema/_monitoring_log") //nolint:gosec,noctx // a test reading its own local node.
		Expect(err).NotTo(HaveOccurred())
		defer resp.Body.Close()
		return resp.StatusCode
	}

	It("collects the node's own stored logs and leaves the schema alone", func() {
		grpcAddr, httpAddr, closeNode := setup.EmptyStandalone(nil, setup.NativeLogFlags...)
		defer closeNode()
		addr := httpSchema + httpAddr
		_, grpcPort, err := net.SplitHostPort(grpcAddr)
		Expect(err).NotTo(HaveOccurred())
		// The launcher sets --node-host=127.0.0.1, and a node's id is its host and gRPC port.
		nodeID := "127.0.0.1:" + grpcPort

		// The node writes its logs in the background, so retry until a complete run has rows.
		var (
			dir        string
			m          rca.NativeLogSource
			windowHigh time.Time
			attempt    int
		)
		Eventually(func(g Gomega) {
			attempt++
			dir = filepath.Join(workDir, fmt.Sprintf("try-%d", attempt))
			windowHigh = time.Now().UTC().Truncate(time.Millisecond)
			code, out := collect(addr, "--start", stamp(windowLow), "--end", stamp(windowHigh),
				"--node", nodeID, "--level", "info", "--level", "warn", "--level", "error", "--output", dir)
			g.Expect(code).To(Equal(0), out)
			m = manifestOf(dir)
			g.Expect(m.Artifacts).To(HaveLen(1))
			g.Expect(m.Artifacts[0].Records).To(BeNumerically(">", 0))
		}, flags.EventuallyTimeout, time.Second).Should(Succeed())

		GinkgoWriter.Printf("collected %d records from %s on attempt %d\n", m.Artifacts[0].Records, nodeID, attempt)
		Expect(m.SourceStatus).To(Equal("ok"))
		Expect(m.Collection).To(Equal("succeeded"))
		Expect(m.Origin.StreamModRevision).NotTo(BeEmpty())
		Expect(m.Observed).NotTo(BeNil())
		art := m.Artifacts[0]
		Expect(art.Private).To(BeTrue())
		Expect(art.ResultCoverage).To(Equal("complete"))
		Expect(art.CoveredUntil).To(BeEmpty())
		Expect(art.NodeCoverage).To(HaveKey(nodeID))
		Expect(art.NodeCoverage[nodeID].Status).To(Equal("observed"))
		Expect(art.NodeCoverage[nodeID].Records).To(Equal(art.Records))

		dirInfo, err := os.Stat(dir)
		Expect(err).NotTo(HaveOccurred())
		Expect(dirInfo.Mode().Perm()).To(Equal(os.FileMode(0o700)))
		csvPath := filepath.Join(dir, art.File)
		raw, err := os.ReadFile(csvPath)
		Expect(err).NotTo(HaveOccurred())
		fileInfo, err := os.Stat(csvPath)
		Expect(err).NotTo(HaveOccurred())
		Expect(fileInfo.Mode().Perm()).To(Equal(os.FileMode(0o600)))
		Expect(int64(len(raw))).To(Equal(art.Bytes))
		sum := sha256.Sum256(raw)
		Expect(hex.EncodeToString(sum[:])).To(Equal(art.SHA256))

		rows, err := csv.NewReader(bytes.NewReader(raw)).ReadAll()
		Expect(err).NotTo(HaveOccurred())
		Expect(rows).To(HaveLen(art.Records + 1))
		header := rows[0]
		col := func(name string) int {
			for i, h := range header {
				if h == name {
					return i
				}
			}
			Fail("no column " + name)
			return -1
		}
		str := func(cell string) string {
			v, isNull, decErr := csvfmt.DecodeCell(cell, csvfmt.ValueString)
			Expect(decErr).NotTo(HaveOccurred())
			Expect(isNull).To(BeFalse())
			return v.(string)
		}
		var last int64
		ids := map[string]bool{}
		for _, row := range rows[1:] {
			Expect(str(row[col("node_id")])).To(Equal(nodeID))
			Expect(str(row[col("node_type")])).To(Equal("standalone"))
			Expect(str(row[col("level")])).To(BeElementOf("info", "warn", "error"))
			Expect(str(row[col("message")])).NotTo(BeEmpty())
			Expect(row[col("fields_encoding")]).To(BeElementOf("json", "base64", csvfmt.NullCell))
			id := str(row[col("log_id")])
			Expect(ids).NotTo(HaveKey(id), "log_id repeats")
			ids[id] = true
			ts, parseErr := strconv.ParseInt(row[col("timestamp_unix_nano")], 10, 64)
			Expect(parseErr).NotTo(HaveOccurred())
			Expect(ts).To(BeNumerically(">=", windowLow.UnixNano()))
			Expect(ts).To(BeNumerically("<", windowHigh.UnixNano()))
			Expect(ts).To(BeNumerically(">=", last), "rows are not in time order")
			last = ts
		}

		// Two nodes and three levels go out as six OR pairs; the node that never wrote is unknown.
		second := filepath.Join(workDir, "two-nodes")
		code, out := collect(addr, "--start", stamp(windowLow), "--end", stamp(windowHigh),
			"--node", nodeID, "--node", ghostNode, "--level", "info", "--level", "warn", "--level", "error", "--output", second)
		Expect(code).To(Equal(rcaIncomplete), out)
		m2 := manifestOf(second)
		Expect(m2.SourceStatus).To(Equal("ok"))
		Expect(m2.Artifacts).To(HaveLen(1))
		Expect(m2.Artifacts[0].ResultCoverage).To(Equal("complete"))
		Expect(m2.Artifacts[0].NodeCoverage[ghostNode].Status).To(Equal("unknown"))
		Expect(m2.Artifacts[0].NodeCoverage[nodeID].Status).To(Equal("observed"))
		Expect(m2.Artifacts[0].Records).To(BeNumerically(">=", art.Records))

		// The largest request the CLI allows: 8 nodes and 8 levels, 64 OR pairs in one query.
		widest := filepath.Join(workDir, "widest")
		wide := []string{"--start", stamp(windowLow), "--end", stamp(windowHigh), "--output", widest, "--node", nodeID}
		for i := 1; i <= 7; i++ {
			wide = append(wide, "--node", fmt.Sprintf("10.255.255.%d:17912", i))
		}
		for _, level := range []string{"trace", "debug", "info", "warn", "error", "fatal", "panic", "none"} {
			wide = append(wide, "--level", level)
		}
		code, out = collect(addr, wide...)
		Expect(code).To(Equal(rcaIncomplete), out)
		m3 := manifestOf(widest)
		Expect(m3.SourceStatus).To(Equal("ok"))
		Expect(m3.Artifacts).To(HaveLen(1))
		Expect(m3.Artifacts[0].NodeCoverage).To(HaveLen(8))
		Expect(m3.Artifacts[0].NodeCoverage[nodeID].Status).To(Equal("observed"))

		// Reading must not touch the schema.
		Expect(m2.Origin.StreamModRevision).To(Equal(m.Origin.StreamModRevision))
		Expect(groupStatus(addr)).To(Equal(http.StatusOK))
	})

	It("reports a missing schema on a node without native logs and does not create it", func() {
		_, httpAddr, closeNode := setup.EmptyStandalone(nil)
		defer closeNode()
		addr := httpSchema + httpAddr
		Eventually(func() int { return groupStatus(addr) }, flags.EventuallyTimeout, time.Second).Should(Equal(http.StatusNotFound))

		dir := filepath.Join(workDir, "no-schema")
		code, out := collect(addr, "--start", stamp(windowLow), "--end", stamp(time.Now()),
			"--node", "127.0.0.1:17912", "--level", "error", "--output", dir)
		Expect(code).To(Equal(exitcode.ExitRuntime), out)
		m := manifestOf(dir)
		Expect(m.SourceStatus).To(Equal("schema_missing"))
		Expect(m.Collection).To(Equal("failed"))
		Expect(m.Artifacts).To(BeEmpty())
		Expect(filepath.Join(dir, "native-logs.csv")).NotTo(BeAnExistingFile())
		Expect(groupStatus(addr)).To(Equal(http.StatusNotFound), "collect created the group")
	})

	It("reports an unreachable endpoint after the node has stopped", func() {
		_, httpAddr, closeNode := setup.EmptyStandalone(nil)
		addr := httpSchema + httpAddr
		Eventually(func() int { return groupStatus(addr) }, flags.EventuallyTimeout, time.Second).Should(Equal(http.StatusNotFound))
		closeNode()

		dir := filepath.Join(workDir, "stopped")
		code, out := collect(addr, "--start", stamp(windowLow), "--end", stamp(time.Now()),
			"--node", "127.0.0.1:17912", "--level", "error", "--timeout", "10s", "--output", dir)
		Expect(code).To(Equal(exitcode.ExitRuntime), out)
		m := manifestOf(dir)
		Expect(m.SourceStatus).To(Equal("unreachable"))
		Expect(m.Artifacts).To(BeEmpty())
		Expect(filepath.Join(dir, "native-logs.csv")).NotTo(BeAnExistingFile())
	})
})
