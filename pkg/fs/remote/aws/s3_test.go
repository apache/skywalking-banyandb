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
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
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
		stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			vals, _ := url.ParseQuery(string(body))
			gotAction = vals.Get("Action")
			gotRoleARN = vals.Get("RoleArn")
			w.Header().Set("Content-Type", "text/xml")
			_, _ = io.WriteString(w, `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIA-ASSUMED-KEY</AccessKeyId>
      <SecretAccessKey>assumed-secret</SecretAccessKey>
      <SessionToken>assumed-token</SessionToken>
      <Expiration>2099-01-01T00:00:00Z</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`)
		}))
		defer stsSrv.Close()

		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
		t.Setenv("AWS_ACCESS_KEY_ID", "base-ak")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "base-sk")
		t.Setenv("AWS_ENDPOINT_URL_STS", stsSrv.URL)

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
	})
}
