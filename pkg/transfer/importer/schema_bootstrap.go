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

package importer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	schemav1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/schema/v1"
	"github.com/apache/skywalking-banyandb/pkg/transfer/config"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/csvfmt"
	"github.com/apache/skywalking-banyandb/pkg/transfer/resume"
)

const schemaBootstrapKind = "import-schema-bootstrap"

// prepareSchemaBootstrap records ownership intent before any remote schema write.
// Schema-only runs normally use no checkpoint, but this destructive initialization
// needs the same lock and recovery guarantees as an import with data.
func (r *realImport) prepareSchemaBootstrap(diff *SchemaDiff, bindings importBindings) (func(), error) {
	unlock := func() {}
	if r.bootstrap == nil && !needsSchemaBootstrap(diff) {
		return unlock, nil
	}
	if r.opts.SchemaOnly {
		check := r.opts
		check.SchemaOnly = false
		if err := CheckResume(config.Sources{}, &check); err != nil {
			return unlock, err
		}
		var err error
		unlock, err = lockProgress(r.env.Log, r.path)
		if err != nil {
			return func() {}, err
		}
		current, readErr := loadSchemaBootstrap(r.path, bindings)
		if readErr != nil {
			unlock()
			return func() {}, readErr
		}
		r.bootstrap = current
	}
	if r.bootstrap == nil {
		r.bootstrap = newSchemaBootstrap(r.path, bindings, r.state, diff)
		if r.state == nil && resume.Exists(r.path) {
			// Schema-only and --restart ignore old row progress. Preserve its
			// exact bytes, including formats or bindings this run cannot read.
			previous, readErr := os.ReadFile(r.path)
			if readErr != nil {
				unlock()
				return func() {}, exitcode.Exit(exitcode.ExitRuntime, "preserve the previous checkpoint %s: %w", r.path, readErr)
			}
			r.bootstrap.PreviousFile = &previous
		}
	} else {
		for _, action := range diff.Actions {
			if action.restoreTopN && r.bootstrap.Groups[action.Group] == nil {
				r.bootstrap.Groups[action.Group] = &bootstrapGroup{}
			}
		}
	}
	if err := r.bootstrap.save(); err != nil {
		unlock()
		return func() {}, err
	}
	return unlock, nil
}

// schemaBootstrap occupies the ordinary checkpoint until a new group's internal
// result schema retains its source lifetime. No imported rows are sent in this
// phase. A previous row checkpoint is retained while new groups are initialized.
// A distinct header makes clients unaware of this phase refuse it safely.
type schemaBootstrap struct {
	resume.Header
	Groups       map[string]*bootstrapGroup `json:"groups"`
	Previous     *progressState             `json:"previous,omitempty"`
	PreviousFile *[]byte                    `json:"previousFile,omitempty"`
	path         string
	Bindings     importBindings `json:"bindings"`
	saved        bool
}

type bootstrapGroup struct {
	// Placeholder is persisted before deletion, including its ID and definition.
	Placeholder *databasev1.Measure `json:"placeholder,omitempty"`
	// Revision proves this import received acknowledgement of group creation.
	// Zero means no acknowledgement: an existing group must never be adopted.
	Revision int64 `json:"revision"`
}

func needsSchemaBootstrap(diff *SchemaDiff) bool {
	for _, action := range diff.Actions {
		if action.restoreTopN {
			return true
		}
	}
	return false
}

func newSchemaBootstrap(path string, bindings importBindings, previous *progressState, diff *SchemaDiff) *schemaBootstrap {
	b := &schemaBootstrap{
		Header:   resume.Header{Kind: schemaBootstrapKind, Version: 1},
		Bindings: bindings, Groups: map[string]*bootstrapGroup{}, Previous: previous, path: path,
	}
	for _, action := range diff.Actions {
		if action.restoreTopN {
			b.Groups[action.Group] = &bootstrapGroup{}
		}
	}
	return b
}

// loadSchemaBootstrap reads only this phase's checkpoint; ordinary checkpoints
// continue through loadProgress, including their existing version checks.
func loadSchemaBootstrap(path string, bindings importBindings) (*schemaBootstrap, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	// Ordinary progress validation owns unreadable or non-checkpoint paths.
	// Schema-only invocations can continue to ignore those unless initialization
	// actually needs the checkpoint, when prepareSchemaBootstrap validates it.
	if err != nil {
		return nil, nil
	}
	var header resume.Header
	if json.Unmarshal(data, &header) != nil || header.Kind != schemaBootstrapKind {
		return nil, nil
	}
	b := &schemaBootstrap{}
	if err = resume.Read(path, schemaBootstrapKind, 1, b); err != nil {
		return nil, err
	}
	b.path = path
	b.saved = true
	if difference := diffBindings(&progressState{Bindings: b.Bindings}, bindings); difference != "" {
		return nil, exitcode.Exit(exitcode.ExitResume, "schema checkpoint %s belongs to another artifact, target or options:\n%s; nothing was written", path, difference)
	}
	if len(b.Groups) == 0 {
		return nil, exitcode.Exit(exitcode.ExitResume, "schema checkpoint %s records no new groups", path)
	}
	for group, record := range b.Groups {
		if group == "" || record == nil || record.Revision < 0 {
			return nil, exitcode.Exit(exitcode.ExitResume, "schema checkpoint %s has an invalid group record", path)
		}
		if p := record.Placeholder; p != nil &&
			(record.Revision == 0 || p.GetMetadata().GetGroup() != group || p.GetMetadata().GetName() != csvfmt.TopNResultMeasure) {
			return nil, exitcode.Exit(exitcode.ExitResume, "schema checkpoint %s has an invalid placeholder for group %s", path, group)
		}
	}
	if b.Previous != nil {
		if b.PreviousFile != nil {
			return nil, exitcode.Exit(exitcode.ExitResume, "schema checkpoint %s records two previous row checkpoints", path)
		}
		if b.Previous.Kind != progressKind || b.Previous.Version != progressVersion {
			return nil, exitcode.Exit(exitcode.ExitResume, "schema checkpoint %s contains an unsupported row checkpoint", path)
		}
		if _, err = checkLoadedProgress(path, b.Previous, bindings); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// previousRows resumes a row checkpoint retained by a schema-only run, which had
// no reason to decode it. --restart instead keeps those bytes as its usual backup.
func (b *schemaBootstrap) previousRows(bindings importBindings) (*progressState, error) {
	if b.Previous != nil || b.PreviousFile == nil {
		return b.Previous, nil
	}
	previous := &progressState{}
	if err := json.Unmarshal(*b.PreviousFile, previous); err != nil || previous.Kind != progressKind || previous.Version != progressVersion {
		return nil, exitcode.Exit(exitcode.ExitResume,
			"the row checkpoint retained in schema checkpoint %s cannot be resumed by this bydbctl; "+
				"give --restart to keep it as a backup and import from scratch; no data was sent", b.path)
	}
	return checkLoadedProgress(b.path, previous, bindings)
}

func (b *schemaBootstrap) save() error {
	if b == nil {
		return nil
	}
	if err := resume.WriteFile(b.path, b); err != nil {
		return exitcode.Exit(exitcode.ExitRuntime, "record schema initialization in %s: %w; no imported data was sent", b.path, err)
	}
	b.saved = true
	return nil
}

func (b *schemaBootstrap) created(group string, revision int64) error {
	if b == nil || b.Groups[group] == nil {
		return nil
	}
	b.Groups[group].Revision = revision
	return b.save()
}

// notCreated releases intent after ALREADY_EXISTS, which unambiguously says this
// attempt did not create the group. Unknown acknowledgements retain their guard.
func (b *schemaBootstrap) notCreated(group string) error {
	if b == nil || b.Groups[group] == nil {
		return nil
	}
	delete(b.Groups, group)
	if len(b.Groups) != 0 {
		return b.save()
	}
	if err := b.finishSchemaOnly(); err != nil {
		return err
	}
	b.saved = false
	return nil
}

func (b *schemaBootstrap) remember(group string, placeholder *databasev1.Measure) error {
	if b == nil {
		return nil
	}
	record := b.Groups[group]
	if record == nil || record.Revision == 0 {
		return fmt.Errorf("group %s was not acknowledged as created by this import", group)
	}
	if record.Placeholder != nil {
		if record.Placeholder.GetMetadata().GetId() != placeholder.GetMetadata().GetId() {
			return fmt.Errorf("the internal result schema ID of new group %s changed during initialization", group)
		}
		return nil
	}
	record.Placeholder = proto.Clone(placeholder).(*databasev1.Measure)
	return b.save()
}

func (b *schemaBootstrap) revisions() map[string]int64 {
	if b == nil {
		return nil
	}
	out := make(map[string]int64, len(b.Groups))
	for group, record := range b.Groups {
		if record.Revision != 0 {
			out[group] = record.Revision
		}
	}
	return out
}

func (b *schemaBootstrap) validate(target *TargetState) error {
	if b == nil {
		return nil
	}
	for group, record := range b.Groups {
		stored := target.Groups[group]
		switch {
		case stored == nil && record.Revision == 0:
		case stored == nil:
			return exitcode.Exit(exitcode.ExitResume, "new group %s recorded in schema checkpoint %s was removed; no data was sent", group, b.path)
		case record.Revision == 0:
			return exitcode.Exit(exitcode.ExitResume,
				"creation of group %s has no acknowledged revision in schema checkpoint %s; "+
					"its ownership is ambiguous, so its lifetime is unchanged and no data was sent", group, b.path)
		case stored.GetMetadata().GetModRevision() != record.Revision:
			return exitcode.Exit(exitcode.ExitResume, "new group %s changed since schema checkpoint %s acknowledged its creation; no data was sent", group, b.path)
		}
	}
	return nil
}

func (b *schemaBootstrap) checkRestored(ctx context.Context, conn *grpc.ClientConn, art *Schemas) error {
	if b == nil {
		return nil
	}
	client := databasev1.NewMeasureRegistryServiceClient(conn)
	req := &schemav1.AwaitSchemaAppliedRequest{}
	for group := range b.Groups {
		source := art.Measures[ResourceKey{Group: group, Name: csvfmt.TopNResultMeasure}]
		if source.GetCreatedAt() == nil {
			return fmt.Errorf("schema checkpoint records group %s without a source Top-N creation boundary", group)
		}
		stored, err := client.Get(ctx, &databasev1.MeasureRegistryServiceGetRequest{Metadata: source.GetMetadata()})
		if err != nil {
			return fmt.Errorf("recheck initialized Top-N result in %s: %w", group, err)
		}
		if !proto.Equal(source.GetCreatedAt(), stored.GetMeasure().GetCreatedAt()) {
			return fmt.Errorf("new group %s does not retain its source Top-N creation boundary; no data was sent", group)
		}
		if p := b.Groups[group].Placeholder; p != nil && p.GetMetadata().GetId() != stored.GetMeasure().GetMetadata().GetId() {
			return fmt.Errorf("new group %s did not retain its internal result schema ID; no data was sent", group)
		}
		req.Keys = append(req.Keys, &schemav1.SchemaKey{Kind: "measure", Group: group, Name: csvfmt.TopNResultMeasure})
		req.MinRevisions = append(req.MinRevisions, stored.GetMeasure().GetMetadata().GetModRevision())
	}
	// A crash may have happened after registry creation and before the barrier.
	// Await this phase even when the resumed diff contains no schema writes.
	if err := AwaitSchema(ctx, conn, req, schemaWaitTimeout); err != nil {
		return err
	}
	for i, key := range req.Keys {
		source := art.Measures[ResourceKey{Group: key.GetGroup(), Name: key.GetName()}]
		stored, err := client.Get(ctx, &databasev1.MeasureRegistryServiceGetRequest{Metadata: source.GetMetadata()})
		if err != nil {
			return fmt.Errorf("recheck applied Top-N result in %s: %w", key.GetGroup(), err)
		}
		if stored.GetMeasure().GetMetadata().GetModRevision() != req.MinRevisions[i] ||
			!proto.Equal(source.GetCreatedAt(), stored.GetMeasure().GetCreatedAt()) {
			return fmt.Errorf("new group %s changed its result schema while applying the source creation boundary; no data was sent", key.GetGroup())
		}
	}
	return nil
}

func (b *schemaBootstrap) finishSchemaOnly() error {
	if b == nil {
		return nil
	}
	if b.Previous != nil {
		return resume.WriteFile(b.path, b.Previous)
	}
	if b.PreviousFile != nil {
		return resume.WriteSideBytes(b.path, *b.PreviousFile)
	}
	return resume.RemoveFile(b.path)
}
