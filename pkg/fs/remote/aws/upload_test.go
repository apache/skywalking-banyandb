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

package aws

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/smithy-go"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
)

func setUploadTestAWSEnv(t *testing.T) {
	t.Helper()
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "test-ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-sk")
}

func TestS3FSUpload(t *testing.T) {
	setUploadTestAWSEnv(t)

	t.Run("small_object_single_put_with_crc32c", func(t *testing.T) {
		payload := []byte("small-segment-meta")
		wantCRC := crc32cBase64(payload)
		var gotMethod, gotCRC string
		var sawMPU bool

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("uploads") || r.URL.Query().Has("uploadId") {
				sawMPU = true
			}
			gotMethod = r.Method
			gotCRC = r.Header.Get("X-Amz-Checksum-Crc32c")
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"small-etag"`)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		if err := fs.Upload(context.Background(), "meta.bin", bytes.NewReader(payload)); err != nil {
			t.Fatalf("Upload failed: %v", err)
		}
		if sawMPU || gotMethod != http.MethodPut {
			t.Fatalf("got method=%q sawMPU=%v, want single PUT", gotMethod, sawMPU)
		}
		if gotCRC != wantCRC {
			t.Fatalf("X-Amz-Checksum-Crc32c = %q, want %q", gotCRC, wantCRC)
		}
	})

	t.Run("large_object_multipart_8mib_chunks_with_crc32c", func(t *testing.T) {
		payload := bytes.Repeat([]byte("a"), defaultMultipartUploadThreshold+1024)
		var (
			mu        sync.Mutex
			partSizes = make(map[string]int64)
			partCRCs  = make(map[string]string)
			initiated bool
			completed bool
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodPost && q.Has("uploads"):
				mu.Lock()
				initiated = true
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><Bucket>my-bucket</Bucket><Key>seg-1/big.bin</Key><UploadId>u-1</UploadId></InitiateMultipartUploadResult>`)
			case r.Method == http.MethodPut && q.Get("uploadId") == "u-1":
				partNum := q.Get("partNumber")
				body, _ := io.ReadAll(r.Body)
				crc := r.Header.Get("X-Amz-Checksum-Crc32c")
				mu.Lock()
				partSizes[partNum] = int64(len(body))
				partCRCs[partNum] = crc
				mu.Unlock()
				w.Header().Set("ETag", `"etag-`+partNum+`"`)
				if crc != "" {
					w.Header().Set("X-Amz-Checksum-Crc32c", crc)
				}
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPost && q.Get("uploadId") == "u-1":
				_, _ = io.Copy(io.Discard, r.Body)
				mu.Lock()
				completed = true
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"final-etag"</ETag></CompleteMultipartUploadResult>`)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		if err := fs.Upload(context.Background(), "big.bin", bytes.NewReader(payload)); err != nil {
			t.Fatalf("Upload failed: %v", err)
		}
		if !initiated || !completed {
			t.Fatalf("multipart lifecycle incomplete: initiated=%v completed=%v", initiated, completed)
		}
		if len(partSizes) != 3 || partSizes["1"] != defaultUploadPartSizeBytes || partSizes["2"] != defaultUploadPartSizeBytes || partSizes["3"] != 1024 {
			t.Fatalf("unexpected part sizes: %v", partSizes)
		}
		for partNum, crc := range partCRCs {
			if crc == "" {
				t.Fatalf("part %s missing X-Amz-Checksum-Crc32c header", partNum)
			}
		}
	})

	t.Run("quota_507_not_retried_and_wrapped", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusInsufficientStorage)
			_, _ = io.WriteString(w, `<Error><Code>XMinioStorageFull</Code><Message>disk full</Message></Error>`)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		err = fs.Upload(context.Background(), "meta.bin", strings.NewReader("payload"))
		if !errors.Is(err, remote.ErrQuotaExceeded) {
			t.Fatalf("Upload err = %v, want remote.ErrQuotaExceeded", err)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts = %d, want 1 (zero retries on 507)", got)
		}
	})

	t.Run("multipart_completion_conflict_surfaces_error_and_aborts", func(t *testing.T) {
		payload := bytes.Repeat([]byte("c"), defaultMultipartUploadThreshold+1024)
		var aborted atomic.Bool

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodPost && q.Has("uploads"):
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><Bucket>my-bucket</Bucket><Key>seg-1/conflict.bin</Key><UploadId>u-conflict</UploadId></InitiateMultipartUploadResult>`)
			case r.Method == http.MethodPut && q.Get("uploadId") == "u-conflict":
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("ETag", `"etag-`+q.Get("partNumber")+`"`)
				if crc := r.Header.Get("X-Amz-Checksum-Crc32c"); crc != "" {
					w.Header().Set("X-Amz-Checksum-Crc32c", crc)
				}
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPost && q.Get("uploadId") == "u-conflict":
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>completion conflict</Message></Error>`)
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u-conflict":
				aborted.Store(true)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		err = fs.Upload(context.Background(), "conflict.bin", bytes.NewReader(payload))
		if !errors.Is(err, remote.ErrAlreadyExists) {
			t.Fatalf("Upload err = %v, want remote.ErrAlreadyExists on 412 completion conflict", err)
		}
		if !aborted.Load() {
			t.Fatal("expected AbortMultipartUpload after CompleteMultipartUpload conflict")
		}
	})

	t.Run("multipart_cancellation_aborts_on_fresh_context", func(t *testing.T) {
		payload := bytes.Repeat([]byte("x"), defaultMultipartUploadThreshold+1024)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var aborted atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodPost && q.Has("uploads"):
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><Bucket>my-bucket</Bucket><Key>seg-1/cancel.bin</Key><UploadId>u-cancel</UploadId></InitiateMultipartUploadResult>`)
			case r.Method == http.MethodPut && q.Get("uploadId") == "u-cancel":
				_, _ = io.Copy(io.Discard, r.Body)
				if q.Get("partNumber") == "2" {
					cancel()
					<-r.Context().Done()
					return
				}
				w.Header().Set("ETag", `"etag-`+q.Get("partNumber")+`"`)
				if crc := r.Header.Get("X-Amz-Checksum-Crc32c"); crc != "" {
					w.Header().Set("X-Amz-Checksum-Crc32c", crc)
				}
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u-cancel":
				aborted.Store(true)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		err = fs.Upload(ctx, "cancel.bin", bytes.NewReader(payload))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Upload err = %v, want context.Canceled", err)
		}
		if !aborted.Load() {
			t.Fatal("expected AbortMultipartUpload to run via FailTimeout after ctx cancellation")
		}
	})

	t.Run("multipart_corrupted_part_bad_digest_aborts_without_completing", func(t *testing.T) {
		payload := bytes.Repeat([]byte("b"), defaultMultipartUploadThreshold+1024)
		var aborted, completed atomic.Bool

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodPost && q.Has("uploads"):
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><Bucket>my-bucket</Bucket><Key>seg-1/corrupt-part.bin</Key><UploadId>u-bad-part</UploadId></InitiateMultipartUploadResult>`)
			case r.Method == http.MethodPut && q.Get("uploadId") == "u-bad-part":
				_, _ = io.Copy(io.Discard, r.Body)
				if q.Get("partNumber") == "2" {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(w, `<Error><Code>BadDigest</Code><Message>part checksum mismatch</Message></Error>`)
					return
				}
				w.Header().Set("ETag", `"etag-`+q.Get("partNumber")+`"`)
				if crc := r.Header.Get("X-Amz-Checksum-Crc32c"); crc != "" {
					w.Header().Set("X-Amz-Checksum-Crc32c", crc)
				}
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPost && q.Get("uploadId") == "u-bad-part":
				_, _ = io.Copy(io.Discard, r.Body)
				completed.Store(true)
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"unexpected-complete"</ETag></CompleteMultipartUploadResult>`)
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u-bad-part":
				aborted.Store(true)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		err = fs.Upload(context.Background(), "corrupt-part.bin", bytes.NewReader(payload))
		if err == nil {
			t.Fatal("Upload succeeded, want BadDigest error")
		}
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "BadDigest" {
			t.Fatalf("Upload err = %v, want BadDigest APIError", err)
		}
		if !aborted.Load() {
			t.Fatal("expected AbortMultipartUpload after BadDigest on part 2")
		}
		if completed.Load() {
			t.Fatal("CompleteMultipartUpload must not be called after part BadDigest")
		}
	})

	t.Run("multipart_completion_bad_digest_fails_and_aborts", func(t *testing.T) {
		payload := bytes.Repeat([]byte("d"), defaultMultipartUploadThreshold+1024)
		var aborted atomic.Bool

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodPost && q.Has("uploads"):
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><Bucket>my-bucket</Bucket><Key>seg-1/corrupt-complete.bin</Key><UploadId>u-bad-complete</UploadId></InitiateMultipartUploadResult>`)
			case r.Method == http.MethodPut && q.Get("uploadId") == "u-bad-complete":
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("ETag", `"etag-`+q.Get("partNumber")+`"`)
				if crc := r.Header.Get("X-Amz-Checksum-Crc32c"); crc != "" {
					w.Header().Set("X-Amz-Checksum-Crc32c", crc)
				}
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPost && q.Get("uploadId") == "u-bad-complete":
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `<Error><Code>BadDigest</Code><Message>multipart assembly checksum mismatch</Message></Error>`)
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u-bad-complete":
				aborted.Store(true)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		err = fs.Upload(context.Background(), "corrupt-complete.bin", bytes.NewReader(payload))
		if err == nil {
			t.Fatal("Upload succeeded, want BadDigest error on CompleteMultipartUpload")
		}
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "BadDigest" {
			t.Fatalf("Upload err = %v, want BadDigest APIError", err)
		}
		if !aborted.Load() {
			t.Fatal("expected AbortMultipartUpload after BadDigest on CompleteMultipartUpload")
		}
	})

	t.Run("multipart_failed_abort_preserves_upload_error", func(t *testing.T) {
		payload := bytes.Repeat([]byte("z"), defaultMultipartUploadThreshold+1024)
		var abortAttempted atomic.Bool

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodPost && q.Has("uploads"):
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><Bucket>my-bucket</Bucket><Key>seg-1/abortfail.bin</Key><UploadId>u-abort-fail</UploadId></InitiateMultipartUploadResult>`)
			case r.Method == http.MethodPut && q.Get("uploadId") == "u-abort-fail":
				_, _ = io.Copy(io.Discard, r.Body)
				if q.Get("partNumber") == "2" {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusForbidden)
					_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>part write denied</Message></Error>`)
					return
				}
				w.Header().Set("ETag", `"etag-`+q.Get("partNumber")+`"`)
				if crc := r.Header.Get("X-Amz-Checksum-Crc32c"); crc != "" {
					w.Header().Set("X-Amz-Checksum-Crc32c", crc)
				}
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u-abort-fail":
				abortAttempted.Store(true)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>abort denied</Message></Error>`)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		err = fs.Upload(context.Background(), "abortfail.bin", bytes.NewReader(payload))
		if err == nil {
			t.Fatal("Upload succeeded, want AccessDenied error")
		}
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "AccessDenied" {
			t.Fatalf("Upload err = %v, want preserved AccessDenied APIError", err)
		}
		if !abortAttempted.Load() {
			t.Fatal("expected AbortMultipartUpload attempt even when abort fails")
		}
	})
}

func TestS3FSUploadIfNotExists(t *testing.T) {
	setUploadTestAWSEnv(t)

	t.Run("manifest_not_exists_succeeds_then_exists_returns_already_exists", func(t *testing.T) {
		firstPayload := []byte(`{"snapshot_id":"snap-1","schema_revision":3}`)
		secondPayload := []byte(`{"snapshot_id":"snap-1","schema_revision":99}`)
		wantCRC := crc32cBase64(firstPayload)

		var (
			mu      sync.Mutex
			objects = make(map[string][]byte)
			gotCRC  string
			gotCond string
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			defer mu.Unlock()
			if r.Header.Get("If-None-Match") == "*" {
				if _, exists := objects[r.URL.Path]; exists {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>object already exists</Message></Error>`)
					return
				}
			}
			gotCond = r.Header.Get("If-None-Match")
			gotCRC = r.Header.Get("X-Amz-Checksum-Crc32c")
			objects[r.URL.Path] = body
			w.Header().Set("ETag", `"manifest-etag"`)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		cond, ok := fs.(remote.ConditionalUploader)
		if !ok {
			t.Fatal("s3FS does not implement remote.ConditionalUploader")
		}

		const manifestPath = "replicas/node-1/manifests/snap-1.snp"
		if err := cond.UploadIfNotExists(context.Background(), manifestPath, bytes.NewReader(firstPayload)); err != nil {
			t.Fatalf("first UploadIfNotExists failed: %v", err)
		}
		if gotCond != "*" || gotCRC != wantCRC {
			t.Fatalf("headers = (If-None-Match=%q, CRC32C=%q), want (*, %q)", gotCond, gotCRC, wantCRC)
		}

		err = cond.UploadIfNotExists(context.Background(), manifestPath, bytes.NewReader(secondPayload))
		if !errors.Is(err, remote.ErrAlreadyExists) {
			t.Fatalf("second UploadIfNotExists err = %v, want remote.ErrAlreadyExists", err)
		}
		if got := objects["/my-bucket/seg-1/"+manifestPath]; !bytes.Equal(got, firstPayload) {
			t.Fatalf("stored manifest was overwritten: got %q, want %q", got, firstPayload)
		}
	})

	t.Run("concurrent_conditional_uploads_exactly_one_wins", func(t *testing.T) {
		var (
			mu      sync.Mutex
			objects = make(map[string][]byte)
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			defer mu.Unlock()
			if r.Header.Get("If-None-Match") == "*" {
				if _, exists := objects[r.URL.Path]; exists {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>object already exists</Message></Error>`)
					return
				}
			}
			objects[r.URL.Path] = body
			w.Header().Set("ETag", `"race-etag"`)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		cond := fs.(remote.ConditionalUploader)

		const manifestPath = "replicas/node-1/manifests/race.snp"
		payloadA := []byte(`{"writer":"A"}`)
		payloadB := []byte(`{"writer":"B"}`)

		var wg sync.WaitGroup
		start := make(chan struct{})
		errs := make([]error, 2)
		payloads := [][]byte{payloadA, payloadB}
		for i := range 2 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				errs[idx] = cond.UploadIfNotExists(context.Background(), manifestPath, bytes.NewReader(payloads[idx]))
			}(i)
		}
		close(start)
		wg.Wait()

		var wins, conflicts int
		var winnerPayload []byte
		for i, callErr := range errs {
			if callErr == nil {
				wins++
				winnerPayload = payloads[i]
				continue
			}
			if errors.Is(callErr, remote.ErrAlreadyExists) {
				conflicts++
			}
		}
		if wins != 1 || conflicts != 1 {
			t.Fatalf("concurrent race results: wins=%d conflicts=%d errs=%v, want (1, 1)", wins, conflicts, errs)
		}
		stored := objects["/my-bucket/seg-1/"+manifestPath]
		if !bytes.Equal(stored, winnerPayload) {
			t.Fatalf("stored payload = %q, want winner %q", stored, winnerPayload)
		}
	})

	t.Run("pins_quota_507_and_bad_digest_errors", func(t *testing.T) {
		t.Run("quota_507_not_retried", func(t *testing.T) {
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusInsufficientStorage)
				_, _ = io.WriteString(w, `<Error><Code>XMinioStorageFull</Code><Message>disk full</Message></Error>`)
			}))
			defer srv.Close()

			fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
				S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
			})
			if err != nil {
				t.Fatalf("NewFSWithContext failed: %v", err)
			}
			err = fs.(remote.ConditionalUploader).UploadIfNotExists(context.Background(), "manifests/snap-1.snp", strings.NewReader("{}"))
			if !errors.Is(err, remote.ErrQuotaExceeded) {
				t.Fatalf("err = %v, want remote.ErrQuotaExceeded", err)
			}
			if got := attempts.Load(); got != 1 {
				t.Fatalf("attempts = %d, want 1", got)
			}
		})

		t.Run("bad_digest_400_unwrapped", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `<Error><Code>BadDigest</Code><Message>checksum mismatch</Message></Error>`)
			}))
			defer srv.Close()

			fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
				S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
			})
			if err != nil {
				t.Fatalf("NewFSWithContext failed: %v", err)
			}
			err = fs.(remote.ConditionalUploader).UploadIfNotExists(context.Background(), "manifests/snap-1.snp", strings.NewReader("{}"))
			var apiErr smithy.APIError
			if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "BadDigest" {
				t.Fatalf("err = %v, want BadDigest APIError", err)
			}
			if errors.Is(err, remote.ErrAlreadyExists) || errors.Is(err, remote.ErrQuotaExceeded) {
				t.Fatalf("BadDigest should not match ErrAlreadyExists or ErrQuotaExceeded: %v", err)
			}
		})
	})
}
