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

// Package aws provides an AWS S3 file system implementation.
package aws

import (
	"context"
	"fmt"
	"io"
	"path"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

// todo: Maybe we can bring in minio, oss
type s3FS struct {
	client            *s3.Client
	transferClient    *transfermanager.Client
	l                 *logger.Logger
	bucket            string
	basePath          string
	checksumAlgorithm types.ChecksumAlgorithm
	storageClass      types.StorageClass
	rateLimitMu       sync.Mutex
	rateLimited       bool
	quotaExceeded     bool
}

var _ remote.StatFS = (*s3FS)(nil)

// NewFS creates a new instance of the file system for accessing S3 storage.
func NewFS(path string, userConfig *config2.FsConfig) (remote.FS, error) {
	return NewFSWithContext(context.Background(), path, userConfig)
}

// NewFSWithContext creates a new instance of the file system for accessing S3 storage using ctx.
func NewFSWithContext(ctx context.Context, path string, userConfig *config2.FsConfig) (remote.FS, error) {
	bucket, basePath := extractBucketAndBase(path)
	if bucket == "" {
		return nil, fmt.Errorf("bucket name not provided")
	}
	if userConfig == nil {
		return nil, fmt.Errorf("userConfig is nil")
	}
	if userConfig.S3 == nil {
		return nil, fmt.Errorf("S3 config is nil")
	}

	awsCfg, err := loadAWSConfig(ctx, userConfig.S3)
	if err != nil {
		return nil, err
	}

	client := newS3Client(awsCfg, userConfig.S3)
	fs := &s3FS{
		client:            client,
		transferClient:    newTransferClient(client),
		l:                 logger.GetLogger("remote", "s3"),
		bucket:            bucket,
		basePath:          basePath,
		checksumAlgorithm: types.ChecksumAlgorithmCrc32c,
	}

	if userConfig.S3.S3ChecksumAlgorithm != "" {
		fs.checksumAlgorithm = types.ChecksumAlgorithm(userConfig.S3.S3ChecksumAlgorithm)
	}
	if userConfig.S3.S3StorageClass != "" {
		fs.storageClass = types.StorageClass(userConfig.S3.S3StorageClass)
	}
	return fs, nil
}

func loadAWSConfig(ctx context.Context, s3Cfg *config2.S3Config) (aws.Config, error) {
	awsCfg, err := config.LoadDefaultConfig(ctx, buildAWSCfgOptions(s3Cfg)...)
	if err != nil {
		return aws.Config{}, fmt.Errorf("load AWS config: %w", err)
	}
	if s3Cfg.Identity != "" {
		stsClient := sts.NewFromConfig(awsCfg)
		awsCfg.Credentials = aws.NewCredentialsCache(
			stscreds.NewAssumeRoleProvider(stsClient, s3Cfg.Identity),
		)
	}
	return awsCfg, nil
}

func newS3Client(awsCfg aws.Config, s3Cfg *config2.S3Config) *s3.Client {
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.Retryer = newS3Retryer()
		if s3Cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(s3Cfg.Endpoint)
		}
		if s3Cfg.UsePathStyle {
			o.UsePathStyle = true
		}
	})
}

func buildAWSCfgOptions(s3Config *config2.S3Config) []func(*config.LoadOptions) error {
	opts := []func(*config.LoadOptions) error{
		config.WithClientLogMode(aws.LogRetries),
	}

	if s3Config.S3ProfileName != "" {
		opts = append(opts, config.WithSharedConfigProfile(s3Config.S3ProfileName))
	}
	if s3Config.S3ConfigFilePath != "" {
		opts = append(opts, config.WithSharedConfigFiles([]string{s3Config.S3ConfigFilePath}))
	}
	if s3Config.S3CredentialFilePath != "" {
		opts = append(opts, config.WithSharedCredentialsFiles([]string{s3Config.S3CredentialFilePath}))
	}

	return opts
}

func extractBucketAndBase(path string) (bucket, basePath string) {
	trimmedPath := strings.Trim(path, "/")
	if trimmedPath == "" {
		return "", ""
	}

	parts := strings.SplitN(trimmedPath, "/", 2)
	bucket = parts[0]
	if len(parts) > 1 {
		basePath = parts[1]
	}
	return
}

func (s *s3FS) getFullPath(p string) string {
	if s.basePath == "" {
		return p
	}
	return path.Join(s.basePath, p)
}

func (s *s3FS) logger() *logger.Logger {
	if s.l != nil {
		return s.l
	}
	return logger.GetLogger("remote", "s3")
}

func (s *s3FS) handleError(operation string, err error) error {
	if err == nil {
		s.rateLimitMu.Lock()
		s.rateLimited = false
		s.quotaExceeded = false
		s.rateLimitMu.Unlock()
		return nil
	}
	wrapped := wrapS3Error(err)
	statusCode := httpStatusCode(err)
	if isQuotaExceeded(err) {
		s.rateLimitMu.Lock()
		shouldAlert := !s.quotaExceeded
		s.quotaExceeded = true
		s.rateLimitMu.Unlock()
		if shouldAlert {
			s.logger().Error().
				Str("target", s.bucket).
				Str("operation", operation).
				Int("status_code", statusCode).
				Err(wrapped).
				Msg("remote s3 quota exceeded")
		}
		return wrapped
	}
	if isRateLimited(err) {
		s.rateLimitMu.Lock()
		shouldAlert := !s.rateLimited
		s.rateLimited = true
		s.rateLimitMu.Unlock()
		if shouldAlert {
			s.logger().Warn().
				Str("target", s.bucket).
				Str("operation", operation).
				Int("status_code", statusCode).
				Err(wrapped).
				Msg("remote s3 rate-limited")
		}
		return wrapped
	}
	return wrapped
}

// Stat returns object metadata from S3 HeadObject.
// HeadObject returns a plain base64 ChecksumCRC32C for single-PUT objects (< 16 MiB)
// and S3's composite "<base64>-<partCount>" for multipart objects (>= 16 MiB), along
// with PartSize from the recorded x-amz-meta-banyandb-part-size metadata when present.
// Callers verify pre-pruning durability by checking both Size and ChecksumCRC32C
// (plain for single PUTs, composite computed with PartSize for multipart objects).
func (s *s3FS) Stat(ctx context.Context, path string) (remote.ObjectInfo, error) {
	key := s.getFullPath(path)

	resp, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:       aws.String(s.bucket),
		Key:          aws.String(key),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return remote.ObjectInfo{}, s.handleError("Stat", err)
	}
	_ = s.handleError("Stat", nil)

	checksum := aws.ToString(resp.ChecksumCRC32C)
	var partSize int64
	if strings.Contains(checksum, "-") {
		if raw, ok := resp.Metadata[partSizeMetadataKey]; ok {
			if parsed, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil && parsed > 0 {
				partSize = parsed
			}
		}
	}

	return remote.ObjectInfo{
		Size:           aws.ToInt64(resp.ContentLength),
		ETag:           aws.ToString(resp.ETag),
		ChecksumCRC32C: checksum,
		PartSize:       partSize,
	}, nil
}

func (s *s3FS) Download(ctx context.Context, path string) (io.ReadCloser, error) {
	key := s.getFullPath(path)
	resp, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:       aws.String(s.bucket),
		Key:          aws.String(key),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return nil, s.handleError("Download", err)
	}
	_ = s.handleError("Download", nil)
	return resp.Body, nil
}

func (s *s3FS) List(ctx context.Context, prefix string) ([]string, error) {
	fullPrefix := s.getFullPath(prefix)
	var files []string

	paginator := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(fullPrefix),
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, s.handleError("List", err)
		}

		for _, obj := range page.Contents {
			key := *obj.Key
			if s.basePath != "" {
				key = strings.TrimPrefix(key, s.basePath+"/")
			}
			files = append(files, key)
		}
	}
	_ = s.handleError("List", nil)
	return files, nil
}

func (s *s3FS) Delete(ctx context.Context, path string) error {
	key := s.getFullPath(path)
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	return s.handleError("Delete", err)
}

func (s *s3FS) Close() error {
	// No resources to close for S3 client
	return nil
}
