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
	"context"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gbytes"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	transfertest "github.com/apache/skywalking-banyandb/pkg/test/transfer"
	"github.com/apache/skywalking-banyandb/pkg/transfer/cluster"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exporter"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	casesstreamdata "github.com/apache/skywalking-banyandb/test/cases/stream/data"
)

// logRow is one log event as the tests write it.
type logRow struct {
	at       time.Time
	id       string
	producer string
	level    string
	message  string
	fields   []byte
	noModule bool
}

// tag is the value of a tag of the row as it is written.
func (r *logRow) tag(name string) *modelv1.TagValue {
	str := func(s string) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: s}}}
	}
	switch name {
	case "node_id":
		return str(r.producer)
	case "level":
		return str(r.level)
	case "message":
		return str(r.message)
	case "log_id":
		return str(r.id)
	case "fields":
		return &modelv1.TagValue{Value: &modelv1.TagValue_BinaryData{BinaryData: r.fields}}
	case "module":
		if r.noModule {
			return &modelv1.TagValue{Value: &modelv1.TagValue_Null{}}
		}
	}
	return str(name + " of " + r.producer)
}

const (
	rowsPerSeries = 5
	rowDistance   = 1500 * time.Millisecond
	// incidentProducer wrote the four logs of the example of #14223.
	incidentProducer = "p-incident"
	// absent is a producer that wrote nothing.
	absent = "liaison-9:17912"
)

var (
	producers = []string{"p-0", "p-1", "p-2", "p-3", "p-4", "p-5", "p-6", "p-7"}
	levels    = []string{"error", "warn", "info"}
	// firstNoon and secondNoon are in two segments, both over at any time of the day.
	firstNoon, secondNoon = noon(-2), noon(-1)
	writtenLogs           = makeLogs()

	// The window leaves out the first row of the first day and the last two of the second one. It
	// begins and ends exactly at a row.
	windowBegin       = firstNoon.Add(rowDistance)
	windowEnd         = secondNoon.Add(3 * rowDistance)
	selectedProducers = append(append([]string{}, producers[:6]...), absent)
	selectedLevels    = []string{"error", "warn"}
)

const (
	// 6 producers that wrote, 2 levels, 4 rows on the first day and 3 on the second one.
	selectedFirstDay = 48
	selectedRows     = 84
)

// noon is 12:00 of a day before or after today in the time zone of the nodes.
func noon(days int) time.Time {
	now := time.Now()
	return time.Date(now.Year(), now.Month(), now.Day()+days, 12, 0, 0, 0, time.Local)
}

func makeLogs() map[string]*logRow {
	out := map[string]*logRow{}
	for day, base := range []time.Time{firstNoon, secondNoon} {
		for _, producer := range producers {
			for _, level := range levels {
				for k := range rowsPerSeries {
					r := &logRow{
						at: base.Add(time.Duration(k) * rowDistance), id: fmt.Sprintf("%s/%s/%d/%d", producer, level, day, k),
						producer: producer, level: level, message: "rotated the segment", fields: []byte(`{"path":"/tmp/a"}`),
					}
					switch k {
					case 1:
						r.message = "a, b; \"quoted\"\r\nsecond line \\N ✓"
						r.fields = []byte{0xff, 0x00, ',', '"', '\n'}
					case 2:
						r.noModule = true
					}
					out[r.id] = r
				}
			}
		}
	}
	// The logs of #14223, all in one series: L2 and L3 have the same time, L4 is at the end.
	for i, r := range []*logRow{
		{id: "L1", message: "before"},
		{id: "L2", at: secondNoon.Add(-2*time.Hour + time.Minute), message: `\N`},
		{id: "L3", at: secondNoon.Add(-2*time.Hour + time.Minute), message: "nested", fields: []byte(`{"error":{"code":14,"causes":["a","b"]}}`)},
		{id: "L4", at: secondNoon.Add(-2*time.Hour + 5*time.Minute), message: "outside"},
	} {
		if i == 0 {
			r.at = secondNoon.Add(-2 * time.Hour)
		}
		r.producer, r.level = incidentProducer, "error"
		out[r.id] = r
	}
	return out
}

func writeLogs(conn *grpc.ClientConn, rows map[string]*logRow) {
	// The write cache of the liaison may still lag the schema: a refused write is tried again.
	gomega.Eventually(func(g gomega.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), flags.EventuallyTimeout)
		defer cancel()
		client, err := streamv1.NewStreamServiceClient(conn).Write(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		var id uint64
		for _, r := range rows {
			id++
			searchable := &modelv1.TagFamilyForWrite{}
			for _, name := range searchableTags {
				searchable.Tags = append(searchable.Tags, r.tag(name))
			}
			g.Expect(client.Send(&streamv1.WriteRequest{
				Metadata: &commonv1.Metadata{Group: logGroup, Name: logStream}, MessageId: id,
				Element: &streamv1.ElementValue{
					ElementId: r.id, Timestamp: timestamppb.New(r.at),
					TagFamilies: []*modelv1.TagFamilyForWrite{searchable, {Tags: []*modelv1.TagValue{r.tag("fields")}}},
				},
			})).To(gomega.Succeed())
		}
		g.Expect(client.CloseSend()).To(gomega.Succeed())
		casesstreamdata.ExpectWriteSucceeded(g, client)
	}, flags.EventuallyTimeout, time.Second).Should(gomega.Succeed())
}

// storedLogs is how many rows of the log group the data nodes of conn have on disk, by node.
func storedLogs(g gomega.Gomega, conn *grpc.ClientConn) map[string]uint64 {
	frames, err := transfertest.Plan(conn, &transferv1.PlanRequest{Selectors: []*transferv1.Selector{
		{Catalog: commonv1.Catalog_CATALOG_STREAM, Groups: []string{logGroup}},
	}})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	out := map[string]uint64{}
	for _, byNode := range transfertest.RowsByStageNode(frames, commonv1.Catalog_CATALOG_STREAM, logGroup) {
		for node, rows := range byNode {
			out[node] += rows
		}
	}
	return out
}

func sum(m map[string]uint64) uint64 {
	var n uint64
	for _, v := range m {
		n += v
	}
	return n
}

type collected struct {
	entry *manifest.NativeLog
	err   error
	dir   string
	log   string
	scope exporter.NativeLogScope
}

// lineHook shows onWrite everything that is printed.
type lineHook struct {
	*gbytes.Buffer
	onWrite func(text string)
}

func (h lineHook) Write(p []byte) (int, error) {
	if h.onWrite != nil {
		h.onWrite(string(p))
	}
	return h.Buffer.Write(p)
}

// collect collects the selected logs of the window.
func collect(c *testCluster, maxRows, maxBytes uint64) collected {
	return collectScope(context.Background(), c, windowScope(maxRows, maxBytes), nil)
}

func windowScope(maxRows, maxBytes uint64) exporter.NativeLogScope {
	return exporter.NativeLogScope{
		Group: logGroup, Stream: logStream, Begin: windowBegin, End: windowEnd,
		Producers: selectedProducers, Levels: selectedLevels, MaxRows: maxRows, MaxBytes: maxBytes,
	}
}

// collectScope connects to c the way bydbctl does and collects the logs of scope. onWrite, which
// may be nil, sees what is printed.
func collectScope(parent context.Context, c *testCluster, scope exporter.NativeLogScope, onWrite func(text string)) collected {
	out := collected{dir: filepath.Join(ginkgo.GinkgoT().TempDir(), "incident"), scope: scope}
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	log := lineHook{Buffer: gbytes.NewBuffer(), onWrite: onWrite}
	var liaisons *cluster.Liaisons
	var info *cluster.Info
	// A liaison in the process of the test can be slow to answer a new connection.
	gomega.EventuallyWithOffset(1, func() (err error) {
		liaisons, info, err = cluster.Preflight(ctx, []string{c.addr}, cluster.ConnectOptions{Timeout: 10 * time.Second, Log: log})
		return err
	}, flags.EventuallyTimeout, time.Second).Should(gomega.Succeed())
	defer func() { _ = liaisons.Close() }()
	groups, err := cluster.FetchGroups(ctx, liaisons.Primary())
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	out.entry, out.err = exporter.CollectNativeLogs(ctx, exporter.Env{Log: log, Out: log, Cluster: info, Liaisons: liaisons, Groups: groups},
		exporter.NativeLogCollection{
			Output: out.dir, Tool: "integration test", SendRetryTimeout: 30 * time.Second, Scope: scope,
		})
	out.log = string(log.Contents())
	ginkgo.GinkgoWriter.Printf("collected into %s: err=%v\n%s", out.dir, out.err, out.log)
	return out
}

// verify checks every file and every cell against what was written and returns how many bytes the
// CSV files have and the rows of the first day and of the second one.
func (c collected) verify() (bytes uint64, firstDay, secondDay int) {
	a := transfertest.ReadArtifact(c.dir, false)
	a.VerifyManifest()
	layout := a.VerifyLayouts()["stream/"+logGroup]
	gomega.Expect(layout).NotTo(gomega.BeNil())
	header := layout.Header()
	column := func(family, tag string) string {
		idx, ok := layout.TagIndex(logStream, family, tag)
		gomega.Expect(ok).To(gomega.BeTrue(), "the files have %s.%s", family, tag)
		return header[idx]
	}
	seen := map[string]bool{}
	for _, rows := range a.RowsOf("stream", logGroup, logStream) {
		for _, got := range rows {
			id := got[column("searchable", "log_id")]
			want, ok := writtenLogs[id]
			gomega.Expect(ok).To(gomega.BeTrue(), "%q was written", id)
			gomega.Expect(seen[id]).To(gomega.BeFalse(), "%s is there once", id)
			seen[id] = true
			for _, tag := range searchableTags {
				gomega.Expect(got[column("searchable", tag)]).To(gomega.Equal(csvfmt.EncodeTagValue(want.tag(tag))), "%s of %s", tag, id)
			}
			gomega.Expect(got[column("data", "fields")]).To(gomega.Equal(csvfmt.EncodeTagValue(want.tag("fields"))), "fields of %s", id)
			gomega.Expect(transfertest.IsNull(got[column("searchable", "module")])).To(gomega.Equal(want.noModule))
			gomega.Expect(got["_timestamp"]).To(gomega.Equal(csvfmt.EncodeTimestamp(want.at.UnixNano())), "time of %s", id)
			gomega.Expect(c.scope.Producers).To(gomega.ContainElement(want.producer))
			gomega.Expect(c.scope.Levels).To(gomega.ContainElement(want.level))
			gomega.Expect(want.at).To(gomega.BeTemporally(">=", c.scope.Begin))
			gomega.Expect(want.at).To(gomega.BeTemporally("<", c.scope.End))
			if want.at.Before(secondNoon) {
				firstDay++
			} else {
				secondDay++
			}
		}
	}
	for files := range a.Manifest.FileSets() {
		for _, f := range files {
			bytes += f.Bytes
		}
	}
	var counted uint64
	for _, pc := range c.entry.ProducerCoverage {
		counted += sum(pc.Rows)
	}
	gomega.Expect(counted).To(gomega.Equal(uint64(len(seen))), "the counts of the producers are the rows of the files")
	return bytes, firstDay, secondDay
}

func expectNoSession(c *testCluster) {
	for _, f := range transfertest.List(c.conn) {
		gomega.ExpectWithOffset(1, f.GetNone()).NotTo(gomega.BeNil(), "%s holds no session", f.GetNodeId())
	}
}

var _ = ginkgo.Describe("Collecting native logs", ginkgo.Ordered, func() {
	const noLimit = math.MaxUint32
	// secondStart is when the second segment starts, on both nodes.
	secondStart := func() string {
		y, m, d := secondNoon.Date()
		return time.Date(y, m, d, 0, 0, 0, 0, time.Local).UTC().Format(time.RFC3339Nano)
	}
	var completeBytes uint64

	ginkgo.BeforeAll(func() {
		ginkgo.By("Waiting for the logs to be on the disk of both nodes")
		gomega.Eventually(func(g gomega.Gomega) {
			stored := storedLogs(g, source.conn)
			g.Expect(sum(stored)).To(gomega.Equal(uint64(len(writtenLogs))))
			g.Expect(stored).To(gomega.HaveLen(2), "both nodes have rows")
		}, flags.EventuallyTimeout, time.Second).Should(gomega.Succeed())
	})

	ginkgo.It("writes exactly the selected rows of every node", func() {
		complete := collect(source, noLimit, noLimit)
		gomega.Expect(complete.err).NotTo(gomega.HaveOccurred())
		var first, second int
		completeBytes, first, second = complete.verify()
		gomega.Expect([]int{first, second}).To(gomega.Equal([]int{selectedFirstDay, selectedRows - selectedFirstDay}))
		gomega.Expect(complete.entry.ResultCoverage).To(gomega.Equal(manifest.CoverageComplete))
		gomega.Expect(complete.entry.CoveredUntil).To(gomega.BeEmpty())
		gomega.Expect(complete.entry.HasGaps()).To(gomega.BeTrue(), "%s wrote nothing", absent)
		for _, pc := range complete.entry.ProducerCoverage {
			if pc.Producer == absent {
				gomega.Expect(pc.State).To(gomega.Equal(manifest.ProducerUnknown))
				continue
			}
			gomega.Expect(pc.State).To(gomega.Equal(manifest.ProducerObserved), pc.Producer)
			gomega.Expect(pc.Rows).To(gomega.Equal(map[string]uint64{"error": 7, "warn": 7}), pc.Producer)
		}
		gomega.Expect(complete.entry.Snapshot.StorageNodes).To(gomega.HaveLen(2))
		for _, n := range complete.entry.Snapshot.StorageNodes {
			at, err := time.Parse(time.RFC3339Nano, n.StartedAt)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(at).To(gomega.BeTemporally("~", time.Now(), 5*time.Minute), n.ID)
		}
		expectNoSession(source)
	})

	ginkgo.It("stops at the row limit and tells until when nothing is missing", func() {
		c := collect(source, selectedFirstDay+12, noLimit)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		_, first, second := c.verify()
		gomega.Expect(first).To(gomega.Equal(selectedFirstDay), "every row before coveredUntil")
		gomega.Expect(second).To(gomega.Equal(12))
		gomega.Expect(c.entry.ResultCoverage).To(gomega.Equal(manifest.CoveragePartial))
		gomega.Expect(c.entry.StoppedBy).To(gomega.Equal("rows"))
		gomega.Expect(c.entry.CoveredUntil).To(gomega.Equal(secondStart()))
		expectNoSession(source)
	})

	ginkgo.It("stops in the first segment and claims nothing", func() {
		c := collect(source, 5, noLimit)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		_, first, second := c.verify()
		gomega.Expect([]int{first, second}).To(gomega.Equal([]int{5, 0}))
		gomega.Expect(c.entry.CoveredUntil).To(gomega.Equal(windowBegin.UTC().Format(time.RFC3339Nano)))
		expectNoSession(source)
	})

	ginkgo.It("is complete with exactly the bytes it needs and partial with one less", func() {
		c := collect(source, noLimit, completeBytes)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		used, first, second := c.verify()
		gomega.Expect(used).To(gomega.Equal(completeBytes))
		gomega.Expect(first + second).To(gomega.Equal(selectedRows))
		gomega.Expect(c.entry.ResultCoverage).To(gomega.Equal(manifest.CoverageComplete))

		c = collect(source, noLimit, completeBytes-1)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		used, first, second = c.verify()
		gomega.Expect(used).To(gomega.BeNumerically("<", completeBytes))
		gomega.Expect(first).To(gomega.Equal(selectedFirstDay))
		gomega.Expect(second).To(gomega.BeNumerically("<", selectedRows-selectedFirstDay))
		gomega.Expect(c.entry.ResultCoverage).To(gomega.Equal(manifest.CoveragePartial))
		gomega.Expect(c.entry.StoppedBy).To(gomega.Equal("bytes"))
		gomega.Expect(c.entry.CoveredUntil).To(gomega.Equal(secondStart()))
		expectNoSession(source)
	})

	ginkgo.It("collects the example of the issue", func() {
		scope := exporter.NativeLogScope{
			Group: logGroup, Stream: logStream, Begin: secondNoon.Add(-2 * time.Hour), End: secondNoon.Add(-2*time.Hour + 5*time.Minute),
			Producers: []string{incidentProducer}, Levels: []string{"error"}, MaxRows: 3, MaxBytes: noLimit,
		}
		c := collectScope(context.Background(), source, scope, nil)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		_, first, second := c.verify()
		gomega.Expect(first+second).To(gomega.Equal(3), "L1, L2 and L3, two of them at the same time")
		gomega.Expect(c.entry.ResultCoverage).To(gomega.Equal(manifest.CoverageComplete))
		gomega.Expect(c.entry.HasGaps()).To(gomega.BeFalse(), "everything that was asked for was found")

		scope.MaxRows = 2
		c = collectScope(context.Background(), source, scope, nil)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		_, first, second = c.verify()
		gomega.Expect(first + second).To(gomega.Equal(2))
		gomega.Expect(c.entry.ResultCoverage).To(gomega.Equal(manifest.CoveragePartial))
		gomega.Expect(c.entry.StoppedBy).To(gomega.Equal("rows"))
		gomega.Expect(c.entry.CoveredUntil).To(gomega.Equal(scope.Begin.UTC().Format(time.RFC3339Nano)))
	})

	ginkgo.It("keeps the session of a canceled run until it is released, and then runs again", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := collectScope(ctx, source, windowScope(noLimit, noLimit), func(text string) {
			if strings.Contains(text, " started: ") {
				cancel() // the first unit of four
			}
		})
		var held string
		for _, f := range transfertest.List(source.conn) {
			id := f.GetSession().GetSessionId()
			gomega.Expect(id).NotTo(gomega.BeEmpty(), "%s holds the session", f.GetNodeId())
			if held == "" {
				held = id
				ginkgo.DeferCleanup(func() { transfertest.Release(source.conn, id) })
			}
			gomega.Expect(id).To(gomega.Equal(held))
		}
		gomega.Expect(exitcode.For(c.err)).To(gomega.Equal(exitcode.ExitRuntime), "%v", c.err)
		gomega.Expect(c.log).To(gomega.ContainSubstring("bydbctl data release-session --id " + held))
		gomega.Expect(filepath.Join(c.dir, manifest.FileName)).NotTo(gomega.BeAnExistingFile())

		gomega.Expect(exitcode.For(collect(source, noLimit, noLimit).err)).To(gomega.Equal(exitcode.ExitPreflight), "it is in the way")
		gomega.Expect(transfertest.Release(source.conn, held)).To(gomega.BeEmpty())
		expectNoSession(source)
		c = collect(source, noLimit, noLimit)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		c.verify()
	})

	ginkgo.It("leaves the session of somebody else alone", func() {
		frames := transfertest.MustPlan(source.conn, transfertest.CreateRequest([]*transferv1.Selector{{Catalog: commonv1.Catalog_CATALOG_STREAM}}, false))
		var held string
		for _, f := range frames {
			if created := f.GetCreated(); created != nil {
				held = created.GetSessionId()
			}
		}
		gomega.Expect(held).NotTo(gomega.BeEmpty())
		ginkgo.DeferCleanup(func() { transfertest.Release(source.conn, held) })
		c := collect(source, noLimit, noLimit)
		gomega.Expect(exitcode.For(c.err)).To(gomega.Equal(exitcode.ExitPreflight))
		gomega.Expect(c.err).To(gomega.MatchError(gomega.ContainSubstring(held)))
		gomega.Expect(c.err).NotTo(gomega.MatchError(gomega.ContainSubstring("--preempt")))
		gomega.Expect(c.dir).NotTo(gomega.BeADirectory())
		for _, f := range transfertest.List(source.conn) {
			gomega.Expect(f.GetSession().GetSessionId()).To(gomega.Equal(held), f.GetNodeId())
		}
	})

	ginkgo.It("writes files that data import takes", func() {
		// Collected again: the directory of an earlier spec is gone.
		c := collect(source, noLimit, noLimit)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		run := transfertest.RunImport(context.Background(), target.addr, transfertest.DefaultImportOptions(c.dir), nil)
		gomega.Expect(run.Err).NotTo(gomega.HaveOccurred(), run.Log)
		gomega.Expect(run.Result.Verify).NotTo(gomega.BeNil())
		gomega.Expect(run.Result.Verify.Failed()).To(gomega.BeFalse(), run.Log)
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(sum(storedLogs(g, target.conn))).To(gomega.Equal(uint64(selectedRows)))
		}, flags.EventuallyTimeout, time.Second).Should(gomega.Succeed())
		c = collect(target, noLimit, noLimit)
		gomega.Expect(c.err).NotTo(gomega.HaveOccurred())
		_, first, second := c.verify()
		gomega.Expect([]int{first, second}).To(gomega.Equal([]int{selectedFirstDay, selectedRows - selectedFirstDay}))
	})
})
