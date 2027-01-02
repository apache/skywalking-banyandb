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
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/pkg/test/fakes3"
)

func TestExtractBucketAndBase(t *testing.T) {
	tests := []struct {
		name         string
		path         string
		wantBucket   string
		wantBasePath string
	}{
		{
			name:         "standard URI with prefix (s3://my-bucket/backup-prefix)",
			path:         "my-bucket/backup-prefix",
			wantBucket:   "my-bucket",
			wantBasePath: "backup-prefix",
		},
		{
			name:         "standard URI bucket only (s3://my-bucket)",
			path:         "my-bucket",
			wantBucket:   "my-bucket",
			wantBasePath: "",
		},
		{
			name:         "legacy triple slash URI with prefix (s3:///my-bucket/backup-prefix)",
			path:         "/my-bucket/backup-prefix",
			wantBucket:   "my-bucket",
			wantBasePath: "backup-prefix",
		},
		{
			name:         "legacy triple slash URI bucket only (s3:///my-bucket)",
			path:         "/my-bucket",
			wantBucket:   "my-bucket",
			wantBasePath: "",
		},
		{
			name:         "nested path prefix (s3://my-bucket/dir1/dir2)",
			path:         "my-bucket/dir1/dir2",
			wantBucket:   "my-bucket",
			wantBasePath: "dir1/dir2",
		},
		{
			name:         "empty path",
			path:         "",
			wantBucket:   "",
			wantBasePath: "",
		},
		{
			name:         "slashes only",
			path:         "///",
			wantBucket:   "",
			wantBasePath: "",
		},
		{
			name:         "trailing slash",
			path:         "my-bucket/backup-prefix/",
			wantBucket:   "my-bucket",
			wantBasePath: "backup-prefix",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotBucket, gotBasePath := extractBucketAndBase(tt.path)
			if gotBucket != tt.wantBucket {
				t.Errorf("extractBucketAndBase(%q) gotBucket = %q, want %q", tt.path, gotBucket, tt.wantBucket)
			}
			if gotBasePath != tt.wantBasePath {
				t.Errorf("extractBucketAndBase(%q) gotBasePath = %q, want %q", tt.path, gotBasePath, tt.wantBasePath)
			}
		})
	}
}

func TestNewS3ClientOptions(t *testing.T) {
	t.Run("defaults_unchanged", func(t *testing.T) {
		client := newS3Client(aws.Config{Region: "us-east-1"}, &config2.S3Config{})
		opts := client.Options()
		if opts.BaseEndpoint != nil {
			t.Fatalf("BaseEndpoint = %q, want nil", *opts.BaseEndpoint)
		}
		if opts.UsePathStyle {
			t.Fatal("UsePathStyle = true, want false")
		}
		if opts.Retryer == nil {
			t.Fatal("Retryer = nil, want non-nil custom retryer")
		}
		quotaErr := &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusInsufficientStorage}},
			Err:      &smithy.GenericAPIError{Code: "XMinioStorageFull"},
		}
		if opts.Retryer.IsErrorRetryable(quotaErr) {
			t.Fatal("custom retryer should not retry HTTP 507 quota errors")
		}
	})

	t.Run("custom_endpoint_and_path_style", func(t *testing.T) {
		client := newS3Client(aws.Config{Region: "us-east-1"}, &config2.S3Config{
			Endpoint:     "http://127.0.0.1:9000",
			UsePathStyle: true,
		})
		opts := client.Options()
		if opts.BaseEndpoint == nil || *opts.BaseEndpoint != "http://127.0.0.1:9000" {
			t.Fatalf("BaseEndpoint = %v, want http://127.0.0.1:9000", opts.BaseEndpoint)
		}
		if !opts.UsePathStyle {
			t.Fatal("UsePathStyle = false, want true")
		}
	})
}

func TestLoadAWSConfig(t *testing.T) {
	t.Run("ambient_credentials_when_identity_empty", func(t *testing.T) {
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
		t.Setenv("AWS_ACCESS_KEY_ID", "test-ak")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "test-sk")

		cfg, err := loadAWSConfig(context.Background(), &config2.S3Config{})
		if err != nil {
			t.Fatalf("loadAWSConfig failed: %v", err)
		}
		creds, err := cfg.Credentials.Retrieve(context.Background())
		if err != nil {
			t.Fatalf("Retrieve failed: %v", err)
		}
		if creds.AccessKeyID != "test-ak" {
			t.Fatalf("AccessKeyID = %q, want test-ak", creds.AccessKeyID)
		}
	})

	t.Run("sts_assume_role_exchange", func(t *testing.T) {
		var gotAction, gotRoleARN string
		stsSrv := fakes3.New(nil)
		defer stsSrv.Close()
		stsSrv.OnSTS = func(r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			vals, _ := url.ParseQuery(string(body))
			gotAction = vals.Get("Action")
			gotRoleARN = vals.Get("RoleArn")
		}
		stsSrv.SetEnv(t.Setenv)

		const roleARN = "arn:aws:iam::123456789012:role/StorageRole"
		cfg, err := loadAWSConfig(context.Background(), &config2.S3Config{Identity: roleARN})
		if err != nil {
			t.Fatalf("loadAWSConfig failed: %v", err)
		}
		if _, ok := cfg.Credentials.(*aws.CredentialsCache); !ok {
			t.Fatalf("Credentials type = %T, want *aws.CredentialsCache", cfg.Credentials)
		}
		creds, err := cfg.Credentials.Retrieve(context.Background())
		if err != nil {
			t.Fatalf("Retrieve failed: %v", err)
		}
		if gotAction != "AssumeRole" || gotRoleARN != roleARN {
			t.Fatalf("STS request = (%q, %q), want (AssumeRole, %q)", gotAction, gotRoleARN, roleARN)
		}
		if creds.AccessKeyID != "ASIA-ASSUMED-KEY" || creds.SessionToken != "assumed-token" {
			t.Fatalf("got creds (%q, %q), want assumed temporary credentials", creds.AccessKeyID, creds.SessionToken)
		}
	})

	t.Run("assume_role_respects_canceled_context", func(t *testing.T) {
		stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer stsSrv.Close()

		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
		t.Setenv("AWS_ACCESS_KEY_ID", "base-ak")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "base-sk")
		t.Setenv("AWS_ENDPOINT_URL_STS", stsSrv.URL)

		cfg, err := loadAWSConfig(context.Background(), &config2.S3Config{
			Identity: "arn:aws:iam::123456789012:role/StorageRole",
		})
		if err != nil {
			t.Fatalf("loadAWSConfig failed: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := cfg.Credentials.Retrieve(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})
}

func TestNewFS(t *testing.T) {
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	t.Run("guard_clauses", func(t *testing.T) {
		cases := []struct {
			cfg     *config2.FsConfig
			name    string
			path    string
			wantErr string
		}{
			{name: "empty_bucket", path: "", cfg: &config2.FsConfig{S3: &config2.S3Config{}}, wantErr: "bucket name not provided"},
			{name: "slashes_only", path: "///", cfg: &config2.FsConfig{S3: &config2.S3Config{}}, wantErr: "bucket name not provided"},
			{name: "nil_user_config", path: "bucket/prefix", cfg: nil, wantErr: "userConfig is nil"},
			{name: "nil_s3_config", path: "bucket/prefix", cfg: &config2.FsConfig{}, wantErr: "S3 config is nil"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := NewFSWithContext(context.Background(), tc.path, tc.cfg)
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
				}
			})
		}
	})

	t.Run("backward_compatibility", func(t *testing.T) {
		fs, err := NewFS("legacy-bucket/snap", &config2.FsConfig{
			S3: &config2.S3Config{
				S3ChecksumAlgorithm: "CRC32C",
				S3StorageClass:      "STANDARD_IA",
			},
		})
		if err != nil {
			t.Fatalf("NewFS failed: %v", err)
		}
		s3fs := fs.(*s3FS)
		if s3fs.client.Options().BaseEndpoint != nil || s3fs.client.Options().UsePathStyle {
			t.Fatal("unexpected endpoint/pathStyle override on zero-value S3Config")
		}
		if s3fs.checksumAlgorithm != types.ChecksumAlgorithmCrc32c || s3fs.storageClass != types.StorageClassStandardIa {
			t.Fatalf("got checksum=%q class=%q, want CRC32C / STANDARD_IA", s3fs.checksumAlgorithm, s3fs.storageClass)
		}
	})

	t.Run("custom_endpoint_and_path_style", func(t *testing.T) {
		fs, err := NewFSWithContext(context.Background(), "my-bucket/cluster-a", &config2.FsConfig{
			S3: &config2.S3Config{
				Endpoint:     "http://127.0.0.1:9000",
				UsePathStyle: true,
			},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		s3fs := fs.(*s3FS)
		if s3fs.bucket != "my-bucket" || s3fs.basePath != "cluster-a" {
			t.Fatalf("got bucket=%q basePath=%q, want my-bucket / cluster-a", s3fs.bucket, s3fs.basePath)
		}
		if s3fs.transferClient == nil {
			t.Fatal("transferClient = nil, want initialized client")
		}
		if s3fs.checksumAlgorithm != types.ChecksumAlgorithmCrc32c {
			t.Fatalf("default checksumAlgorithm = %q, want %q", s3fs.checksumAlgorithm, types.ChecksumAlgorithmCrc32c)
		}
		opts := s3fs.client.Options()
		if opts.BaseEndpoint == nil || *opts.BaseEndpoint != "http://127.0.0.1:9000" || !opts.UsePathStyle {
			t.Fatalf("client options = (%v, %v), want endpoint http://127.0.0.1:9000 with path style", opts.BaseEndpoint, opts.UsePathStyle)
		}
	})
}

func crc32cBase64(data []byte) string {
	sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], sum)
	return base64.StdEncoding.EncodeToString(raw[:])
}

func TestS3FSStat(t *testing.T) {
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "test-ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-sk")

	t.Run("returns_size_etag_and_crc32c", testS3FSStatSinglePut)
	t.Run("multipart_composite_crc32c_and_part_size_verify_content_not_just_length", testS3FSStatMultipartCompositeCRC32C)
	t.Run("truncated_remote_object_size_mismatch_detected", testS3FSStatTruncatedObject)
	t.Run("pins_404_and_403_errors", testS3FSStatHTTPStatusErrors)
}

func testS3FSStatSinglePut(t *testing.T) {
	wantCRC := crc32cBase64([]byte("verified-part"))
	var gotMethod, gotMode string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotMode = r.Header.Get("X-Amz-Checksum-Mode")
		w.Header().Set("Content-Length", "4096")
		w.Header().Set("ETag", `"etag-meta"`)
		w.Header().Set("X-Amz-Checksum-Crc32c", wantCRC)
		w.Header().Set("X-Amz-Meta-Banyandb-Part-Size", strconv.Itoa(UploadPartSizeBytes))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
		S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
	})
	if err != nil {
		t.Fatalf("NewFSWithContext failed: %v", err)
	}
	statFS, ok := fs.(remote.StatFS)
	if !ok {
		t.Fatal("s3FS does not implement remote.StatFS")
	}
	info, err := statFS.Stat(context.Background(), "meta.bin")
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}
	if gotMethod != http.MethodHead || gotMode != "ENABLED" {
		t.Fatalf("HEAD request = (method=%q, mode=%q), want (HEAD, ENABLED)", gotMethod, gotMode)
	}
	if info.Size != 4096 || info.ETag != `"etag-meta"` || info.ChecksumCRC32C != wantCRC || info.PartSize != 0 {
		t.Fatalf("Stat = %+v, want Size=4096 ETag=%q CRC32C=%q PartSize=0", info, `"etag-meta"`, wantCRC)
	}
}

func testS3FSStatMultipartCompositeCRC32C(t *testing.T) {
	const (
		partSize    = UploadPartSizeBytes
		payloadSize = 17 * 1024 * 1024
	)
	localGood := bytes.Repeat([]byte("m"), payloadSize)
	wrongSameSize := bytes.Repeat([]byte("w"), payloadSize)

	computeComposite := func(data []byte, chunkSize int) string {
		table := crc32.MakeTable(crc32.Castagnoli)
		var partDigests []byte
		partCount := 0
		for offset := 0; offset < len(data); offset += chunkSize {
			end := offset + chunkSize
			if end > len(data) {
				end = len(data)
			}
			var raw [4]byte
			binary.BigEndian.PutUint32(raw[:], crc32.Checksum(data[offset:end], table))
			partDigests = append(partDigests, raw[:]...)
			partCount++
		}
		return crc32cBase64(partDigests) + "-" + strconv.Itoa(partCount)
	}

	goodCompositeCRC := computeComposite(localGood, partSize)
	wrongCompositeCRC := computeComposite(wrongSameSize, partSize)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(payloadSize))
		w.Header().Set("ETag", `"multipart-etag-3"`)
		w.Header().Set("X-Amz-Checksum-Crc32c", goodCompositeCRC)
		w.Header().Set("X-Amz-Meta-Banyandb-Part-Size", strconv.Itoa(partSize))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
		S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
	})
	if err != nil {
		t.Fatalf("NewFSWithContext failed: %v", err)
	}
	info, err := fs.(remote.StatFS).Stat(context.Background(), "timestamps.bin")
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}
	if info.Size != payloadSize {
		t.Fatalf("Stat.Size = %d, want %d", info.Size, payloadSize)
	}
	if info.PartSize != partSize {
		t.Fatalf("Stat.PartSize = %d, want %d", info.PartSize, partSize)
	}
	if info.ChecksumCRC32C != goodCompositeCRC {
		t.Fatalf("Stat.ChecksumCRC32C = %q, want composite %q", info.ChecksumCRC32C, goodCompositeCRC)
	}
	if info.ChecksumCRC32C == wrongCompositeCRC {
		t.Fatalf("same-size wrong payload composite CRC32C %q unexpectedly matched good %q", wrongCompositeCRC, info.ChecksumCRC32C)
	}
}

func testS3FSStatTruncatedObject(t *testing.T) {
	const (
		expectedLocalSize   int64 = 17 * 1024 * 1024
		truncatedRemoteSize int64 = expectedLocalSize - 4096
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(truncatedRemoteSize, 10))
		w.Header().Set("ETag", `"truncated-etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
		S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
	})
	if err != nil {
		t.Fatalf("NewFSWithContext failed: %v", err)
	}
	info, err := fs.(remote.StatFS).Stat(context.Background(), "timestamps.bin")
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}
	if info.Size != truncatedRemoteSize {
		t.Fatalf("Stat.Size = %d, want truncated %d", info.Size, truncatedRemoteSize)
	}
	if info.Size == expectedLocalSize {
		t.Fatalf("Stat.Size = %d unexpectedly matched expectedLocalSize %d", info.Size, expectedLocalSize)
	}
}

func testS3FSStatHTTPStatusErrors(t *testing.T) {
	cases := []struct {
		name   string
		status int
	}{
		{name: "not_found_404", status: http.StatusNotFound},
		{name: "access_denied_403", status: http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()

			fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
				S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
			})
			if err != nil {
				t.Fatalf("NewFSWithContext failed: %v", err)
			}
			_, err = fs.(remote.StatFS).Stat(context.Background(), "missing.bin")
			if err == nil {
				t.Fatalf("Stat returned nil error, want HTTP %d error", tc.status)
			}
			var respErr *smithyhttp.ResponseError
			if !errors.As(err, &respErr) || respErr.HTTPStatusCode() != tc.status {
				t.Fatalf("Stat err = %v, want HTTP status %d", err, tc.status)
			}
			if errors.Is(err, remote.ErrQuotaExceeded) || errors.Is(err, remote.ErrAlreadyExists) {
				t.Fatalf("Stat err = %v should not match quota or already-exists sentinels", err)
			}
		})
	}
}
