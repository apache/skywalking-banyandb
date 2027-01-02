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

package backup

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/skywalking-banyandb/banyand/backup/snapshot"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
)

func TestNewCreateCmd(t *testing.T) {
	baseDir := t.TempDir()
	streamDir := filepath.Join(baseDir, "stream")
	measureDir := filepath.Join(baseDir, "measure")
	propertyDir := filepath.Join(baseDir, "property")
	traceDir := filepath.Join(baseDir, "trace")
	schemaPropertyDir := filepath.Join(baseDir, snapshot.SchemaPropertyCatalogName)

	content := "2023-10-12"
	cmd := newCreateCmd()
	cmd.SetArgs([]string{
		content,
		"--stream-root", baseDir,
		"--measure-root", baseDir,
		"--property-root", baseDir,
		"--trace-root", baseDir,
		"--schema-root", baseDir,
	})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("newCreateCmd.Execute() error: %v", err)
	}

	for _, dir := range []struct {
		name string
		root string
	}{
		{"stream", streamDir},
		{"measure", measureDir},
		{"property", propertyDir},
		{"trace", traceDir},
		{snapshot.SchemaPropertyCatalogName, schemaPropertyDir},
	} {
		fp := filepath.Join(dir.root, "time-dir")
		data, err := os.ReadFile(fp)
		if err != nil {
			t.Errorf("Catalog '%s': expected file at %s, error: %v", dir.name, fp, err)
			continue
		}
		if strings.TrimSpace(string(data)) != content {
			t.Errorf("Catalog '%s': expected content '%s', got '%s'", dir.name, content, string(data))
		}
	}
}

func TestNewReadCmd(t *testing.T) {
	baseDir := t.TempDir()
	streamDir := filepath.Join(baseDir, "stream")
	measureDir := filepath.Join(baseDir, "measure")
	propertyDir := filepath.Join(baseDir, "property")
	traceDir := filepath.Join(baseDir, "trace")
	schemaPropertyDir := filepath.Join(baseDir, snapshot.SchemaPropertyCatalogName)
	for _, dir := range []string{streamDir, measureDir, propertyDir, traceDir, schemaPropertyDir} {
		if err := os.MkdirAll(dir, storage.DirPerm); err != nil {
			t.Fatalf("Failed to create dir %s: %v", dir, err)
		}
		fp := filepath.Join(dir, "time-dir")
		if err := os.WriteFile(fp, []byte("dummy-time"), storage.FilePerm); err != nil {
			t.Fatalf("Failed to write file %s: %v", fp, err)
		}
	}

	cmd := newReadCmd()
	var outBuf bytes.Buffer
	cmd.SetOut(&outBuf)
	cmd.SetArgs([]string{
		"--stream-root", baseDir,
		"--measure-root", baseDir,
		"--property-root", baseDir,
		"--trace-root", baseDir,
		"--schema-root", baseDir,
	})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("newReadCmd.Execute() error: %v", err)
	}

	output := outBuf.String()
	for _, catalog := range []string{"stream", "measure", "property", "trace", snapshot.SchemaPropertyCatalogName} {
		if !strings.Contains(output, "Catalog '"+catalog+"'") {
			t.Errorf("Output missing expected catalog '%s'", catalog)
		}
	}
}

func TestNewDeleteCmd(t *testing.T) {
	baseDir := t.TempDir()
	streamDir := filepath.Join(baseDir, "stream")
	measureDir := filepath.Join(baseDir, "measure")
	propertyDir := filepath.Join(baseDir, "property")
	traceDir := filepath.Join(baseDir, "trace")
	schemaPropertyDir := filepath.Join(baseDir, snapshot.SchemaPropertyCatalogName)
	for _, dir := range []string{streamDir, measureDir, propertyDir, traceDir, schemaPropertyDir} {
		if err := os.MkdirAll(dir, storage.DirPerm); err != nil {
			t.Fatalf("Failed to create dir %s: %v", dir, err)
		}
		fp := filepath.Join(dir, "time-dir")
		if err := os.WriteFile(fp, []byte("to-be-deleted"), 0o600); err != nil {
			t.Fatalf("Failed to write file %s: %v", fp, err)
		}
	}

	cmd := newDeleteCmd()
	cmd.SetArgs([]string{
		"--stream-root", baseDir,
		"--measure-root", baseDir,
		"--property-root", baseDir,
		"--trace-root", baseDir,
		"--schema-root", baseDir,
	})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("newDeleteCmd.Execute() error: %v", err)
	}

	for _, dir := range []string{streamDir, measureDir, propertyDir, traceDir, schemaPropertyDir} {
		catalog := filepath.Base(dir)
		fp := filepath.Join(dir, fmt.Sprintf("%s-time-dir", catalog))
		if _, err := os.Stat(fp); !os.IsNotExist(err) {
			t.Errorf("Expected file at %s to be deleted, but it exists", fp)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestRestoreTimeDirListUsesAzureTransport(t *testing.T) {
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "")
	const listing = `<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Blobs>` +
		`<Blob><Name>backups/2023-10-12/stream/a</Name></Blob>` +
		`<Blob><Name>backups/2023-10-13/stream/a</Name></Blob>` +
		`</Blobs><NextMarker /></EnumerationResults>`
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Host+" "+req.URL.Query().Get("sig"))
		resp := &http.Response{StatusCode: http.StatusCreated, Header: http.Header{}, Body: http.NoBody, Request: req}
		if req.Method == http.MethodGet {
			resp.StatusCode = http.StatusOK
			resp.Header.Set("Content-Type", "application/xml")
			resp.Body = io.NopCloser(strings.NewReader(listing))
		}
		return resp, nil
	})

	cmd := NewRestoreCommandWithAzureTransport(transport)
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{
		"timedir", "list",
		"--dest", "azure:///mycontainer/backups",
		"--azure-account-name", "myaccount",
		"--azure-sas-token", "sig=test",
	})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("timedir list error: %v", err)
	}
	if want := "Remote time directories:\n2023-10-12\n2023-10-13\n"; out.String() != want {
		t.Errorf("expected output %q, got %q", want, out.String())
	}
	wantRequests := []string{
		"PUT myaccount.blob.core.windows.net test",
		"GET myaccount.blob.core.windows.net test",
	}
	if !slices.Equal(requests, wantRequests) {
		t.Errorf("expected requests %q, got %q", wantRequests, requests)
	}
}
