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

package exporter

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/allowance"
	"github.com/apache/skywalking-banyandb/pkg/transfer/config"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/manifest"
	"github.com/apache/skywalking-banyandb/pkg/transfer/output"
	"github.com/apache/skywalking-banyandb/pkg/transfer/ratelimit"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
	"github.com/apache/skywalking-banyandb/pkg/transfer/schemasync"
)

// The kind and the version of the progress file of a collection. It only names the session, for
// whoever has to release it after a crash; an export refuses to resume another kind.
const (
	collectionKind    = "collection-progress"
	collectionVersion = 1
)

// collectionBounds are the limits of a collection beside its rows and CSV bytes. They hold for
// the whole run and guard the client against more metadata than an incident can need.
type collectionBounds struct {
	plan     uint64 // the plans the nodes send
	files    uint64 // every file but the CSV files, temporary ones included
	metadata uint64 // schema, warnings and results that are kept in memory
}

var defaultCollectionBounds = collectionBounds{plan: 32 << 20, files: 32 << 20, metadata: 32 << 20}

// NativeLogCollection is a collection of native logs into a new directory.
type NativeLogCollection struct {
	// Output must not exist.
	Output string
	// Tool names the program and its version in the manifest.
	Tool  string
	Scope NativeLogScope
	// SendRetryTimeout is how long opening a stream is tried again. A unit that was asked for is
	// never asked for twice.
	SendRetryTimeout time.Duration
	// LiaisonRateLimit is how many bytes per second each liaison relays, 0 for no limit.
	LiaisonRateLimit float64
}

// CollectNativeLogs exports the rows of the scope of c, within its limits, and returns what the
// manifest says they prove. An error means that there is no manifest. ctx bounds the whole run up
// to the manifest. A failure before the session exists removes the output directory; a later one
// keeps the session and says how to release it.
func CollectNativeLogs(ctx context.Context, env Env, c NativeLogCollection) (*manifest.NativeLog, error) {
	return collectNativeLogs(ctx, env, c, defaultCollectionBounds)
}

func collectNativeLogs(ctx context.Context, env Env, c NativeLogCollection, bounds collectionBounds) (entry *manifest.NativeLog, err error) {
	if err = c.Scope.Check(); err != nil {
		return nil, exitcode.Exit(exitcode.ExitUsage, "%w", err)
	}
	if c.Output != "" {
		// One spelling of the path for the directory, its locks, the progress file and the messages.
		c.Output = filepath.Clean(c.Output)
	}
	r := &collection{
		c: c, start: time.Now(), sel: c.Scope.selection(),
		plan:     allowance.New("the plan", bounds.plan),
		files:    allowance.New("the files beside the CSV files", bounds.files),
		metadata: allowance.New("the metadata", bounds.metadata),
		opts: config.Export{
			Output: c.Output, Format: transferv1.Format_FORMAT_CSV, Compress: transferv1.Compress_COMPRESS_NONE, IncludeSchema: true,
			Selectors: []*transferv1.Selector{{Catalog: commonv1.Catalog_CATALOG_STREAM, Groups: []string{c.Scope.Group}}},
		},
	}
	if err = ValidateSelectors(env.Groups, r.opts.Selectors); err != nil {
		return nil, exitcode.Exit(exitcode.ExitUsage, "%w", err)
	}
	if err = createOutput(c.Output); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil && !r.created {
			// The directory only when it is empty: it stays when it holds anything.
			_ = os.Remove(c.Output)
		}
	}()
	r.prog = output.NewProgress(env.Out, env.Terminal, "node(s) exporting")
	if env.Err == nil {
		env.Err = env.Log
	}
	env.Log, env.Err = r.prog.Wrap(env.Log), r.prog.Wrap(env.Err)
	// Taking over the session of somebody else is not for a collection to offer.
	env.Confirm = nil
	// A release keeps as much of its answer as the collection may keep of metadata, each time anew.
	env.releaseLimit = bounds.metadata
	r.env = env
	r.path = ProgressPath(r.opts)
	unlock, err := lockProgress(env.Log, r.path)
	if err != nil {
		return nil, err
	}
	defer unlock()
	// No export writes this directory while it is collected into: the directory is new, so only a
	// run that starts in the moment after it was created could.
	unlockFolder, err := lockFolder(env.Log, c.Output)
	if err != nil {
		return nil, err
	}
	defer unlockFolder()
	defer func() {
		if err != nil && !r.created {
			// What this run wrote, and only now that both locks are held: until then an export
			// that started in the moment after the directory was made may own what is in it.
			removeCreated(r.path, c.Output)
		}
	}()
	return r.do(ctx)
}

// writeManifestWithin writes the manifest of a collection; tests make it fail.
var writeManifestWithin = manifest.WriteWithin

// createOutput creates the output directory, refusing whatever exists at its path.
func createOutput(dir string) error {
	if dir == "" {
		return exitcode.Exit(exitcode.ExitUsage, "no output directory")
	}
	// Without this the parent of "incident/" is "incident": the directory itself would be made
	// here and then refused below as one that exists.
	dir = filepath.Clean(dir)
	if err := resume.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
		return exitcode.Exit(exitcode.ExitUsage, "create output directory: %w", err)
	}
	// Mkdir rather than MkdirAll: it fails on whatever is at the path, a broken link included,
	// and a directory another run created meanwhile is not ours.
	if err := os.Mkdir(dir, 0o700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return exitcode.Exit(exitcode.ExitPreflight, "%s exists; a collection needs a new directory", dir)
		}
		return exitcode.Exit(exitcode.ExitUsage, "create output directory: %w", err)
	}
	return nil
}

// collection is one run of CollectNativeLogs.
type collection struct {
	start    time.Time
	sel      *transferv1.Selection
	prog     *output.Progress
	plan     *allowance.Allowance
	files    *allowance.Allowance
	metadata *allowance.Allowance
	path     string // of the progress file
	env      Env
	c        NativeLogCollection
	opts     config.Export
	created  bool // the session was created
}

// takeLockFiles charges the two lock files, which the directory holds already, to the limit on
// the files.
func (r *collection) takeLockFiles() error {
	for _, lock := range []string{resume.LockPath(r.path), filepath.Join(r.c.Output, folderLockName)} {
		info, err := os.Stat(lock)
		if err != nil {
			continue
		}
		if err = r.files.Take(uint64(info.Size())); err != nil {
			return exitcode.Exit(exitcode.ExitRuntime, "%w", err)
		}
	}
	return nil
}

// writeManifest writes the manifest. An error means that there is no manifest: one that a failed
// write left at its path is removed.
func (r *collection) writeManifest(ctx context.Context, m *manifest.Manifest) error {
	path := filepath.Join(r.c.Output, manifest.FileName)
	err := writeManifestWithin(ctx, path, m, r.files)
	var published *resume.PublishedError
	if !errors.As(err, &published) {
		return err
	}
	if removeErr := resume.RemoveFile(path); removeErr != nil {
		return errors.Join(err, fmt.Errorf("remove the manifest that was written: %w", removeErr))
	}
	return err
}

func (r *collection) do(ctx context.Context) (*manifest.NativeLog, error) {
	if err := r.takeLockFiles(); err != nil {
		return nil, err
	}
	groups := SelectedGroups(r.env.Groups, r.opts.Selectors)
	schema, err := schemasync.ExportWithin(ctx, r.env.Liaisons.Primary(), groups, r.c.Output, r.metadata, r.files)
	if err != nil {
		return nil, exitcode.Exit(exitcode.For(err), "export schema: %w", err)
	}
	if _, found := schema.GroupRevisions(commonv1.Catalog_CATALOG_STREAM, r.sel.GetGroup())[r.sel.GetStream()]; !found {
		return nil, exitcode.Exit(exitcode.ExitUsage, "stream %s/%s does not exist", r.sel.GetGroup(), r.sel.GetStream())
	}
	m := baseManifest(r.opts.Format, r.opts.Compress, groups, schema)
	m.ExportedAt = r.start.UTC().Format(time.RFC3339)
	state := &exportProgress{
		Header: resume.Header{Kind: collectionKind, Version: collectionVersion}, Format: formatLabel(r.opts.Format), StartedAt: r.start, OutputDir: r.c.Output,
	}
	requested := time.Now()
	setup := sessionSetup{plan: r.plan, files: r.files, metadata: r.metadata, noTakeover: true}
	sess, err := createTrackedSession(ctx, r.env, r.prog, r.opts, r.path, state, r.start, setup)
	if err != nil {
		return nil, err
	}
	defer sess.close()
	r.created = true
	snapshot := manifest.NativeLogSnapshot{SessionRequestedAt: rfc3339(requested), SessionReadyAt: rfc3339(time.Now())}

	//nolint:contextcheck // runCtx is derived from ctx in createTrackedSession
	entry, err := r.collect(sess.runCtx, sess, schema, m, snapshot)
	err = runErr(ctx, sess.runCtx, err)
	// Every write of the progress file has ended before the manifest is written.
	if trackErr := sess.track.close(); err == nil {
		err = trackErr
	}
	if err == nil && ctx.Err() != nil {
		err = fmt.Errorf("export interrupted: %w", context.Cause(ctx))
	}
	if err == nil {
		err = runErr(ctx, sess.runCtx, r.writeManifest(ctx, m))
	}
	if err != nil {
		collectionKeptHint(r.env.Err, sess.sess.ID, r.c.Output)
		return nil, exitcode.Exit(exitcode.ExitRuntime, "%w", err)
	}
	// The evidence is complete on disk: nothing after it changes what the run is worth.
	if err = finishExport(ctx, r.env, r.opts, r.path, sess.sess.ID, m, nil, r.start, nil); err != nil {
		warnf(r.env.Err, "%v", err)
	}
	return entry, nil
}

// collect reads the units, until ctx ends, while it keeps the session and describes them in m.
func (r *collection) collect(ctx context.Context, sess *trackedSession, schema *schemasync.Result, m *manifest.Manifest,
	snapshot manifest.NativeLogSnapshot,
) (*manifest.NativeLog, error) {
	var err error
	if snapshot.StorageNodes, err = storageSnapshots(ctx, r.env.Liaisons.Primary(), sess.sess.ID, planNodes(sess.plan), r.metadata); err != nil {
		return nil, err
	}
	jobs, err := buildJobs(sess.plan)
	if err != nil {
		return nil, err
	}
	timezones := nodeTimezones(r.env.Cluster, nil)
	units, err := selectUnits(jobs, r.sel, timezones)
	if err != nil {
		return nil, err
	}
	if err = r.read(ctx, sess, schema, units); err != nil {
		return nil, err
	}
	entry, err := nativeLogEntry(&r.c.Scope, r.c.Tool, snapshot, units, r.metadata)
	if err != nil {
		return nil, err
	}
	fillManifest(m, timezones, readJobs(units))
	stages, err := stageWarningsWithin(manifestStages(m.Groups), sess.plan, r.metadata)
	if err != nil {
		return nil, err
	}
	m.Warnings = append(m.Warnings, stages...)
	for _, w := range m.Warnings {
		warnManifest(r.env.Log, w)
	}
	// The entry is encoded into the manifest here, and it is as long as the list of the units that
	// were not read to their end: the metadata limit is asked for those bytes too.
	if err = m.AddSourceWithin(manifest.NativeLogSource, entry, r.metadata); err != nil {
		return nil, err
	}
	return entry, nil
}

// read lets every node confirm the selection and then reads units, while the session is renewed.
func (r *collection) read(ctx context.Context, sess *trackedSession, schema *schemasync.Result, units []selectedUnit) error {
	ctx, stop := keepSession(ctx, r.env, sess.sess.ID, func() RequiredNodes { return OnlyNodes(planNodes(sess.plan)) })
	defer stop()
	init := &transferv1.ExportRequest_Init{
		SessionId: sess.sess.ID, Format: r.opts.Format, Compress: r.opts.Compress, Selection: r.sel,
		LiaisonBytesPerSecond: ratelimit.PerSecond(r.c.LiaisonRateLimit),
	}
	if limit := init.GetLiaisonBytesPerSecond(); limit > 0 {
		r.prog.Printf("rate limit: liaison %d bytes/s per liaison", limit)
	}
	reader := &selectedReader{
		init: init, schema: schema, prog: r.prog, log: r.env.Log, metadata: r.metadata, output: r.c.Output, liaisons: r.env.Liaisons.All,
		retryFor: r.c.SendRetryTimeout, rowsLeft: r.c.Scope.MaxRows, bytesLeft: r.c.Scope.MaxBytes,
	}
	r.prog.Start(ctx)
	err := reader.confirm(ctx, units)
	if err == nil {
		err = reader.read(ctx, units)
	}
	r.prog.Close()
	var lost sessionLostError
	if cause := context.Cause(ctx); err != nil && errors.As(cause, &lost) {
		return cause // the streams only saw the cancellation
	}
	return err
}

// readJobs are the units that were read, by the node that holds them.
func readJobs(units []selectedUnit) []*nodeJob {
	var jobs []*nodeJob
	byNode := map[string]*nodeJob{}
	for _, su := range units {
		if su.result == nil {
			continue
		}
		job, ok := byNode[su.job.nodeID]
		if !ok {
			job = &nodeJob{nodeID: su.job.nodeID, dir: su.job.dir}
			byNode[su.job.nodeID] = job
			jobs = append(jobs, job)
		}
		job.units = append(job.units, su.unit)
	}
	return jobs
}

// storageSnapshots asks when each of nodes began its snapshot of the session, by its own clock.
func storageSnapshots(ctx context.Context, conn *grpc.ClientConn, sessID string, nodes []string, metadata *allowance.Allowance,
) ([]manifest.StorageSnapshot, error) {
	listCtx, cancel := context.WithTimeout(ctx, sessionsCallTimeout)
	defer cancel()
	frames, err := listSessionsWithin(listCtx, conn, metadata)
	if err != nil {
		return nil, err
	}
	startedAt := make(map[string]int64, len(frames))
	for _, f := range frames {
		if lease := f.GetSession(); lease.GetSessionId() == sessID {
			startedAt[f.GetNodeId()] = lease.GetStartedAt()
		}
	}
	out := make([]manifest.StorageSnapshot, 0, len(nodes))
	for _, node := range nodes {
		at := startedAt[node]
		if at == 0 {
			return nil, fmt.Errorf("node %s does not tell when it took the snapshot of export session %s", node, sessID)
		}
		out = append(out, manifest.StorageSnapshot{ID: node, StartedAt: rfc3339(time.Unix(0, at))})
	}
	return out, nil
}
