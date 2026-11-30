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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package importer

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/pkg/transfer/config"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
	"github.com/apache/skywalking-banyandb/pkg/transfer/schemasync"
)

func topNImportFixture(t *testing.T) (*Schemas, config.Import) {
	t.Helper()
	schemas := dataSchemas()
	result := schemas.Measures[ResourceKey{"sw_metric", csvfmt.TopNResultMeasure}]
	result.CreatedAt = timestamppb.New(dataTime.Add(-24 * time.Hour))
	result.Metadata.Id = 99 // The import must keep the automatic target's ID instead.
	return schemas, defaultImport(t, writeDataArtifactSchemas(t, schemas))
}

func TestTopNBootstrapResumesAfterPlaceholderDeletion(t *testing.T) {
	source, opts := topNImportFixture(t)
	f := newFakeLiaison()
	f.topNCreateErr = status.Error(codes.Unavailable, "lost connection after placeholder deletion")
	li := f.serve(t)
	failed := runImport(t, f, li, opts)
	require.Equal(t, exitcode.ExitRuntime, failed.code(), failed.err)
	assert.Empty(t, f.receivedBatches(), "no artifact row can precede lifetime initialization")
	key := ResourceKey{"sw_metric", csvfmt.TopNResultMeasure}
	assert.Nil(t, f.schema.Measures[key])
	bindings, err := currentBindings(&opts, clusterOf(f, li.Addr))
	require.NoError(t, err)
	pending, err := loadSchemaBootstrap(ProgressPath(opts), bindings)
	require.NoError(t, err)
	require.NotNil(t, pending)
	require.NotNil(t, pending.Groups[key.Group].Placeholder)
	assert.Equal(t, uint32(1), pending.Groups[key.Group].Placeholder.GetMetadata().GetId())
	assert.Positive(t, pending.Groups[key.Group].Revision)
	// Older clients safely reject the distinct phase rather than dropping its ownership proof.
	assert.Error(t, resume.Read(ProgressPath(opts), progressKind, progressVersion, new(progressState)))

	f.mu.Lock()
	f.topNCreateErr = nil
	f.mu.Unlock()
	opts.Resume = true
	completed := runImport(t, f, li, opts)
	require.NoError(t, completed.err, completed.out+completed.log)
	assert.True(t, proto.Equal(source.Measures[key].GetCreatedAt(), f.schema.Measures[key].GetCreatedAt()))
	assert.Equal(t, uint32(1), f.schema.Measures[key].GetMetadata().GetId())
	assert.NotEmpty(t, f.receivedBatches())
	pending, err = loadSchemaBootstrap(ProgressPath(opts), bindings)
	require.NoError(t, err)
	assert.Nil(t, pending, "the ordinary row checkpoint atomically replaces the initialization phase")
	before := len(f.receivedBatches())
	again := runImport(t, f, li, opts)
	require.NoError(t, again.err)
	assert.Len(t, f.receivedBatches(), before, "a finished resume never sends its rows again")
}

func TestTopNBootstrapResumesWhenAutomaticCreatorWinsReplacement(t *testing.T) {
	source, opts := topNImportFixture(t)
	f := newFakeLiaison()
	f.topNCreateRace = true
	li := f.serve(t)
	first := runImport(t, f, li, opts)
	require.Equal(t, exitcode.ExitRuntime, first.code(), first.err)
	assert.ErrorContains(t, first.err, "concurrent creator")
	assert.ErrorContains(t, first.err, ProgressPath(opts))
	assert.Empty(t, f.receivedBatches())
	opts.Resume = true
	second := runImport(t, f, li, opts)
	require.NoError(t, second.err, second.out+second.log)
	key := ResourceKey{"sw_metric", csvfmt.TopNResultMeasure}
	assert.True(t, proto.Equal(source.Measures[key].GetCreatedAt(), f.schema.Measures[key].GetCreatedAt()))
	assert.Equal(t, uint32(1), f.schema.Measures[key].GetMetadata().GetId())
}

func TestTopNBootstrapDoesNotClaimAlreadyExistingGroup(t *testing.T) {
	_, opts := topNImportFixture(t)
	f := newFakeLiaison()
	f.createErr = status.Error(codes.AlreadyExists, "another import created the group")
	li := f.serve(t)
	first := runImport(t, f, li, opts)
	require.Equal(t, exitcode.ExitRuntime, first.code(), first.err)
	assert.Empty(t, f.receivedBatches())
	assert.False(t, resume.Exists(ProgressPath(opts)), "a known failed create must not leave ambiguous ownership")
	f.mu.Lock()
	f.createErr = nil
	f.mu.Unlock()
	second := runImport(t, f, li, opts)
	require.NoError(t, second.err, second.out+second.log)
}

func TestTopNBootstrapRefusesUnacknowledgedOrChangedGroup(t *testing.T) {
	for _, unknown := range []bool{true, false} {
		t.Run(map[bool]string{true: "unknown acknowledgement", false: "changed revision"}[unknown], func(t *testing.T) {
			_, opts := topNImportFixture(t)
			f := newFakeLiaison()
			if unknown {
				f.groupAckErr = status.Error(codes.Unavailable, "group creation acknowledgement lost")
			} else {
				f.topNCreateErr = status.Error(codes.Unavailable, "replacement interrupted")
			}
			li := f.serve(t)
			first := runImport(t, f, li, opts)
			require.Equal(t, exitcode.ExitRuntime, first.code(), first.err)
			if !unknown {
				f.schema.Groups["sw_metric"].Metadata.ModRevision++
			}
			before := f.writeLog()
			opts.Resume = true
			resumed := runImport(t, f, li, opts)
			assert.Equal(t, exitcode.ExitResume, resumed.code(), resumed.err)
			if unknown {
				assert.ErrorContains(t, resumed.err, "ownership is ambiguous")
			} else {
				assert.ErrorContains(t, resumed.err, "changed since schema checkpoint")
			}
			assert.Equal(t, before, f.writeLog())
			assert.Empty(t, f.receivedBatches())
		})
	}
}

func TestTopNExistingGroupKeepsLifetimeOnOverwrite(t *testing.T) {
	source, opts := topNImportFixture(t)
	f := newFakeLiaison()
	mirrorFake(f, source)
	key := ResourceKey{"sw_metric", csvfmt.TopNResultMeasure}
	f.schema.Measures[key].CreatedAt = timestamppb.New(dataTime.Add(-time.Hour))
	previous := proto.Clone(f.schema.Measures[key])
	f.schema.Groups[key.Group].ResourceOpts.ShardNum++
	opts.OnSchemaConflict = config.ConflictPolicyOverwrite
	opts.Force = true
	opts.SchemaOnly = true
	run := runImport(t, f, f.serve(t), opts)
	require.NoError(t, run.err, run.out+run.log)
	assert.True(t, proto.Equal(previous, f.schema.Measures[key]), "an existing target's result lifetime and ID remain its own")
	assert.NotContains(t, f.writeLog(), "delete measure/"+key.Group+"/"+key.Name)
	assert.False(t, resume.Exists(ProgressPath(opts)))
}

func TestTopNBootstrapSchemaOnlyRestoresPreviousProgress(t *testing.T) {
	_, opts := topNImportFixture(t)
	f := newFakeLiaison()
	li := f.serve(t)
	art, err := OpenArtifact(t.Context(), opts.Input, true)
	require.NoError(t, err)
	bindings, err := currentBindings(&opts, clusterOf(f, li.Addr))
	require.NoError(t, err)
	previous := newProgress(art, bindings)
	previous.FoldSeq = 17
	require.NoError(t, resume.WriteFile(ProgressPath(opts), previous))
	opts.SchemaOnly = true
	run := runImport(t, f, li, opts)
	require.NoError(t, run.err, run.out+run.log)
	stored, err := loadProgress(ProgressPath(opts), bindings)
	require.NoError(t, err)
	assert.Equal(t, uint64(17), stored.FoldSeq)
	assert.True(t, previous.StartedAt.Equal(stored.StartedAt))
	assert.Empty(t, f.receivedBatches())
}

func TestTopNBootstrapKeepsIgnoredCheckpointBytes(t *testing.T) {
	for _, schemaOnly := range []bool{true, false} {
		t.Run(map[bool]string{true: "schema-only", false: "restart"}[schemaOnly], func(t *testing.T) {
			_, opts := topNImportFixture(t)
			f := newFakeLiaison()
			f.topNCreateErr = status.Error(codes.Unavailable, "replacement interrupted")
			li := f.serve(t)
			path := ProgressPath(opts)
			original := []byte("an unreadable row checkpoint from another version\n")
			require.NoError(t, os.WriteFile(path, original, 0o600))
			opts.SchemaOnly, opts.Restart = schemaOnly, !schemaOnly
			first := runImport(t, f, li, opts)
			require.Equal(t, exitcode.ExitRuntime, first.code(), first.err)
			assert.Empty(t, f.receivedBatches())
			guard, readErr := os.ReadFile(path)
			require.NoError(t, readErr)
			withoutRestart := opts
			withoutRestart.SchemaOnly, withoutRestart.Restart, withoutRestart.Resume = false, false, true
			refused := runImport(t, f, li, withoutRestart)
			require.Equal(t, exitcode.ExitResume, refused.code(), refused.err)
			stillGuarded, guardErr := os.ReadFile(path)
			require.NoError(t, guardErr)
			assert.Equal(t, guard, stillGuarded, "omitting --restart cannot discard the retained checkpoint or ownership intent")
			f.mu.Lock()
			f.topNCreateErr = nil
			f.mu.Unlock()
			second := runImport(t, f, li, opts)
			require.NoError(t, second.err, second.out+second.log)
			preserved := path
			if !schemaOnly {
				backups, globErr := filepath.Glob(path + ".*.bak")
				require.NoError(t, globErr)
				require.Len(t, backups, 1)
				preserved = backups[0]
			}
			actual, readErr := os.ReadFile(preserved)
			require.NoError(t, readErr)
			assert.Equal(t, original, actual, "ignored row progress must survive initialization byte for byte")
		})
	}
}

func TestTopNBootstrapReawaitsRestoredSchemaOnResume(t *testing.T) {
	source, opts := topNImportFixture(t)
	f := newFakeLiaison()
	li := f.serve(t)
	art, err := OpenArtifact(t.Context(), opts.Input, true)
	require.NoError(t, err)
	bindings, err := currentBindings(&opts, clusterOf(f, li.Addr))
	require.NoError(t, err)
	diff := DiffSchemas(source, NewTargetState(), defaultOpts())
	pending := newSchemaBootstrap(ProgressPath(opts), bindings, nil, diff)
	require.NoError(t, pending.save())
	// Stop after registry writes, before the final barrier or row progress handoff.
	_, err = writeSchema(t.Context(), li.Conn, diff.Writes(), &art.Schemas, false, pending)
	require.NoError(t, err)
	before := f.writeLog()
	f.awaits = nil
	opts.Resume = true
	run := runImport(t, f, li, opts)
	require.NoError(t, run.err, run.out+run.log)
	assert.Equal(t, before, f.writeLog(), "restored definitions are idempotent")
	found := false
	for _, request := range f.awaits {
		for _, key := range request.GetKeys() {
			if key.GetKind() == schemasync.KindMeasure && key.GetName() == csvfmt.TopNResultMeasure {
				found = true
			}
		}
	}
	assert.True(t, found, "the interrupted initialization barrier must finish before rows are sent")
}
