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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"google.golang.org/protobuf/encoding/protojson"
	"sigs.k8s.io/yaml"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/schemadiff"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
)

const (
	schemaTestGroup    = "metadata:\n  name: sw\ncatalog: CATALOG_PROPERTY\nresource_opts:\n  shard_num: 1\n"
	schemaTestProperty = "metadata:\n  name: state\n  group: sw\ntags:\n- name: host\n  type: TAG_TYPE_STRING\n"
)

func schemaTestDirectory(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func schemaTestRun(t *testing.T, args ...string) ([]byte, int) {
	t.Helper()
	resetSchemaTestGlobals(t)
	root := &cobra.Command{Use: "bydbctl", SilenceUsage: true, SilenceErrors: true}
	RootCmdFlags(root)
	var output bytes.Buffer
	root.SetOut(&output)
	root.SetErr(&output)
	root.SetArgs(args)
	SetTestArgs(args)
	err := root.Execute()
	code := 0
	if err != nil {
		var exitErr *exitcode.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("unexpected command error: %v", err)
		}
		code = exitErr.Code
	}
	return output.Bytes(), code
}

func TestSchemaDiffOfflineResults(t *testing.T) {
	groupOnly := schemaTestDirectory(t, map[string]string{"group/sw.yaml": schemaTestGroup})
	withProperty := schemaTestDirectory(t, map[string]string{"group/sw.yaml": schemaTestGroup, "property/state.yaml": schemaTestProperty})
	tests := []struct {
		name, from, to, result string
		code                   int
	}{
		{"unchanged", withProperty, withProperty, schemadiff.ResultUnchanged, 0},
		{"created", groupOnly, withProperty, schemadiff.ResultCompatible, 9},
		{"removed", withProperty, groupOnly, schemadiff.ResultBreaking, 10},
	}
	for _, test := range tests {
		for _, format := range []string{"json", "yaml", "text"} {
			t.Run(test.name+"/"+format, func(t *testing.T) {
				output, code := schemaTestRun(t, "schema", "diff", "--from", test.from, "--to", test.to,
					"--target-version", schemadiff.TargetVersion, "--at", "2026-12-31T00:00:00Z", "--output", format, "--config", filepath.Join(t.TempDir(), "absent.yaml"))
				if code != test.code {
					t.Fatalf("exit = %d, want %d: %s", code, test.code, output)
				}
				if format == "text" {
					if !bytes.Contains(output, []byte("Schema comparison: "+test.result)) {
						t.Fatalf("text: %s", output)
					}
					return
				}
				if format == "yaml" {
					var convertErr error
					output, convertErr = yaml.YAMLToJSON(output)
					if convertErr != nil {
						t.Fatal(convertErr)
					}
				}
				var report schemadiff.Report
				if err := json.Unmarshal(output, &report); err != nil {
					t.Fatalf("report: %v: %s", err, output)
				}
				if report.Result != test.result || report.EvaluatedAt != "2026-12-31T00:00:00Z" {
					t.Fatalf("unexpected report: %+v", report)
				}
			})
		}
	}
}

func TestSchemaDiffStrictInput(t *testing.T) {
	tests := []struct{ name, path, body string }{
		{"unknown field", "group/sw.yaml", schemaTestGroup + "unexpected: true\n"},
		{"unknown enum", "group/sw.yaml", strings.ReplaceAll(schemaTestGroup, "CATALOG_PROPERTY", "999")},
		{"duplicate YAML key", "group/sw.yaml", schemaTestGroup + "catalog: CATALOG_PROPERTY\n"},
		{"multiple documents", "group/sw.yaml", schemaTestGroup + "---\n" + schemaTestGroup},
		{"outside kind", "sw.yaml", schemaTestGroup},
		{"stray file", "group/README.md", "not a schema"},
		{"unknown kind", "groups/sw.yaml", schemaTestGroup},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := schemaTestDirectory(t, map[string]string{test.path: test.body})
			if _, err := loadSchemaDirectory(dir); err == nil {
				t.Fatal("expected strict decode error")
			}
			output, code := schemaTestRun(t, "schema", "diff", "--from", dir, "--to", dir, "--target-version", schemadiff.TargetVersion, "-o", "json")
			var report schemadiff.Report
			if err := json.Unmarshal(output, &report); err != nil {
				t.Fatalf("decode error report: %v: %s", err, output)
			}
			if code != 1 || report.Result != schemadiff.ResultError {
				t.Fatalf("exit %d report %+v", code, report)
			}
		})
	}
	t.Run("duplicate resource", func(t *testing.T) {
		dir := schemaTestDirectory(t, map[string]string{"group/a.yaml": schemaTestGroup, "group/b.yaml": schemaTestGroup})
		if _, err := loadSchemaDirectory(dir); err == nil {
			t.Fatal("duplicate resource accepted")
		}
	})
	t.Run("symlink", func(t *testing.T) {
		dir := schemaTestDirectory(t, map[string]string{"group/sw.yaml": schemaTestGroup})
		if err := os.Symlink(filepath.Join(dir, "group", "sw.yaml"), filepath.Join(dir, "group", "other.yaml")); err != nil {
			t.Fatal(err)
		}
		if _, err := loadSchemaDirectory(dir); err == nil {
			t.Fatal("symlink accepted")
		}
	})
	t.Run("file size limit", func(t *testing.T) {
		dir := schemaTestDirectory(t, map[string]string{"group/sw.yaml": strings.Repeat(" ", schemaMaxFileBytes+1)})
		if _, err := loadSchemaDirectory(dir); err == nil {
			t.Fatal("oversized file accepted")
		}
	})
}

func TestSchemaDiffInvalidModes(t *testing.T) {
	dir := t.TempDir()
	tests := [][]string{
		{"--from", dir, "--to", dir},
		{"--from", dir, "--to", dir, "--target-version", "0.13.0"},
		{"--from", dir, "--target-version", schemadiff.TargetVersion},
		{"-f", dir, "--from", dir, "--to", dir, "--target-version", schemadiff.TargetVersion},
		{"-f", dir, "--at", "2026-12-31T00:00:00Z", "--target-version", schemadiff.TargetVersion},
	}
	for _, args := range tests {
		output, code := schemaTestRun(t, append([]string{"schema", "diff", "-o", "json"}, args...)...)
		if code == 0 || code == 9 {
			t.Fatalf("invalid mode accepted: %v", args)
		}
		var report schemadiff.Report
		if err := json.Unmarshal(output, &report); err != nil {
			t.Fatalf("error report: %v %s", err, output)
		}
		if report.Result != schemadiff.ResultError {
			t.Fatalf("not an error report: %s", output)
		}
	}
}

func TestSchemaDiffOfflineDoesNotReadConfigOrConnect(t *testing.T) {
	dir := schemaTestDirectory(t, map[string]string{"group/sw.yaml": schemaTestGroup})
	configPath := filepath.Join(t.TempDir(), "absent.yaml")
	output, code := schemaTestRun(t, "schema", "diff", "--from", dir, "--to", dir, "--target-version", schemadiff.TargetVersion,
		"-o", "json", "--addr", "http://127.0.0.1:1", "--config", configPath)
	if code != 0 {
		t.Fatalf("offline exit %d: %s", code, output)
	}
	if _, err := os.Stat(configPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("offline touched config: %v", err)
	}
}

func TestSchemaCollectionGETOnlyAndRetainedResources(t *testing.T) {
	dir := schemaTestDirectory(t, map[string]string{"group/sw.yaml": schemaTestGroup})
	desired, err := loadSchemaDirectory(dir)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodGet {
			t.Errorf("mutation: %s", r.Method)
		}
		if r.Header.Get("Authorization") != "Basic dXNlcjpwYXNz" {
			t.Errorf("missing auth")
		}
		switch r.URL.Path {
		case "/api/v1/group/schema/sw":
			_, _ = w.Write([]byte(`{"group":{"metadata":{"name":"sw"},"catalog":"CATALOG_PROPERTY","resourceOpts":{"shardNum":1}}}`))
		case "/api/v1/property/schema/lists/sw":
			_, _ = w.Write([]byte(`{"properties":[{"metadata":{"name":"retained","group":"sw"}}]}`))
		default:
			t.Errorf("unexpected endpoint: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	resetSchemaTestGlobals(t)
	viper.Set("addr", server.URL)
	username = "user"
	password = "pass"
	actual, err := collectStableSchema(context.Background(), desired)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 4 || len(actual.Properties) != 1 {
		t.Fatalf("calls=%d properties=%d", calls.Load(), len(actual.Properties))
	}
}

func TestSchemaCollectionFailsClosed(t *testing.T) {
	tests := []string{"revision drift", "membership drift", "denied list", "partial response", "unknown field", "unknown enum", "wrong group", "missing body"}
	for _, test := range tests {
		t.Run(test, func(t *testing.T) {
			desired := schemadiff.NewSchemas()
			desired.Groups["sw"] = &commonv1.Group{Metadata: &commonv1.Metadata{Name: "sw"}}
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Errorf("mutation: %s", r.Method)
				}
				if r.URL.Path == "/api/v1/group/schema/sw" {
					calls.Add(1)
					if test == "membership drift" && calls.Load() == 2 {
						w.WriteHeader(http.StatusNotFound)
						_, _ = w.Write([]byte(`{"code":5,"message":"group not found"}`))
						return
					}
					group := &commonv1.Group{Metadata: &commonv1.Metadata{Name: "sw", ModRevision: 1}, Catalog: commonv1.Catalog_CATALOG_PROPERTY}
					if test == "revision drift" {
						group.Metadata.ModRevision = int64(calls.Load())
					}
					if test == "wrong group" {
						group.Metadata.Name = "other"
					}
					if test == "unknown enum" {
						group.Catalog = commonv1.Catalog(999)
					}
					if test == "missing body" {
						_, _ = w.Write([]byte(`{}`))
						return
					}
					body, marshalErr := protojson.Marshal(&databasev1.GroupRegistryServiceGetResponse{Group: group})
					if marshalErr != nil {
						t.Error(marshalErr)
						return
					}
					_, _ = w.Write(body)
					return
				}
				switch test {
				case "denied list":
					w.WriteHeader(http.StatusForbidden)
				case "partial response":
					w.WriteHeader(http.StatusPartialContent)
				case "unknown field":
					_, _ = w.Write([]byte(`{"properties":[],"nextPageToken":"more"}`))
				default:
					_, _ = w.Write([]byte(`{"properties":[]}`))
				}
			}))
			defer server.Close()
			resetSchemaTestGlobals(t)
			viper.Set("addr", server.URL)
			if _, err := collectStableSchema(context.Background(), &desired); err == nil {
				t.Fatal("incomplete collection accepted")
			}
		})
	}
}

func TestSchemaDiffLiveMissingGroup(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("mutation: %s", r.Method)
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":5,"message":"group not found"}`))
	}))
	defer server.Close()
	dir := schemaTestDirectory(t, map[string]string{"group/sw.yaml": schemaTestGroup})
	output, code := schemaTestRun(t, "schema", "diff", "-f", dir, "--target-version", schemadiff.TargetVersion, "-o", "json", "--addr", server.URL, "--config", "-")
	if code != 9 {
		t.Fatalf("new group exit %d: %s", code, output)
	}
	var report schemadiff.Report
	if err := json.Unmarshal(output, &report); err != nil {
		t.Fatal(err)
	}
	if report.CollectionConsistency != "double-read" {
		t.Fatalf("unexpected consistency: %s", output)
	}
}

func TestSchemaCollectionCatalogs(t *testing.T) {
	tests := map[commonv1.Catalog]int{
		commonv1.Catalog_CATALOG_STREAM:   3,
		commonv1.Catalog_CATALOG_MEASURE:  4,
		commonv1.Catalog_CATALOG_TRACE:    3,
		commonv1.Catalog_CATALOG_PROPERTY: 1,
	}
	for catalog, count := range tests {
		t.Run(fmt.Sprint(catalog), func(t *testing.T) {
			lists, err := schemaLists(catalog)
			if err != nil || len(lists) != count {
				t.Fatalf("lists: %v %v", lists, err)
			}
		})
	}
}

func TestSchemaDiffInvalidCreateIsUsageError(t *testing.T) {
	before := t.TempDir()
	after := schemaTestDirectory(t, map[string]string{"group/sw.yaml": "metadata:\n  name: sw\ncatalog: CATALOG_PROPERTY\n"})
	output, code := schemaTestRun(t, "schema", "diff", "--from", before, "--to", after,
		"--target-version", schemadiff.TargetVersion, "-o", "json")
	if code != 1 {
		t.Fatalf("invalid create exit %d: %s", code, output)
	}
}

func TestSchemaDiffLiveReadsExistingConfig(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Basic dXNlcjpwYXNz" {
			t.Error("config authentication not used")
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":5,"message":"group not found"}`))
	}))
	defer server.Close()
	configPath := filepath.Join(t.TempDir(), "existing.yaml")
	config := []byte("addr: " + server.URL + "\nusername: user\npassword: pass\n")
	if err := os.WriteFile(configPath, config, 0o600); err != nil {
		t.Fatal(err)
	}
	dir := schemaTestDirectory(t, map[string]string{"group/sw.yaml": schemaTestGroup})
	output, code := schemaTestRun(t, "schema", "diff", "-f", dir, "--target-version", schemadiff.TargetVersion,
		"--config", configPath, "-o", "json")
	if code != 9 || calls.Load() != 2 {
		t.Fatalf("exit %d, calls %d: %s", code, calls.Load(), output)
	}
	saved, err := os.ReadFile(configPath)
	if err != nil || !bytes.Equal(saved, config) {
		t.Fatalf("config changed: %v", err)
	}
}

func TestSchemaCollectionGeneric404IsNotAbsence(t *testing.T) {
	desired := schemadiff.NewSchemas()
	desired.Groups["sw"] = &commonv1.Group{Metadata: &commonv1.Metadata{Name: "sw"}}
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	resetSchemaTestGlobals(t)
	viper.Set("addr", server.URL)
	if _, err := collectStableSchema(context.Background(), &desired); err == nil {
		t.Fatal("generic 404 treated as group absence")
	}
}

func resetSchemaTestGlobals(t *testing.T) {
	t.Helper()
	ResetFlags()
	viper.Reset()
	t.Cleanup(func() { ResetFlags(); viper.Reset() })
}
