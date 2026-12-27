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
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

const (
	defaultUploadPartSizeBytes      = 8 * 1024 * 1024  // 8 MiB multipart chunks
	defaultMultipartUploadThreshold = 16 * 1024 * 1024 // < 16 MiB uses single PutObject
	defaultUploadConcurrency        = 4
	defaultUploadFailTimeout        = 10 * time.Second
)

var _ remote.ConditionalUploader = (*s3FS)(nil)

func newTransferClient(client *s3.Client) *transfermanager.Client {
	return transfermanager.New(client, func(o *transfermanager.Options) {
		o.PartSizeBytes = defaultUploadPartSizeBytes
		o.MultipartUploadThreshold = defaultMultipartUploadThreshold
		o.Concurrency = defaultUploadConcurrency
		o.FailTimeout = defaultUploadFailTimeout
	})
}

func (s *s3FS) Upload(ctx context.Context, path string, data io.Reader) error {
	key := s.getFullPath(path)

	uploader := s.transferClient
	if uploader == nil {
		uploader = newTransferClient(s.client)
	}

	_, err := uploader.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket:            aws.String(s.bucket),
		Key:               aws.String(key),
		Body:              data,
		ChecksumAlgorithm: tmtypes.ChecksumAlgorithm(s.checksumAlgorithm),
		StorageClass:      tmtypes.StorageClass(s.storageClass),
	})
	return s.handleError("Upload", err)
}

// UploadIfNotExists writes data to path only when no cloud object exists at that key yet.
// If an object already exists at the resolved S3 key, S3 rejects the conditional PutObject
// with 412 PreconditionFailed and this method returns remote.ErrAlreadyExists without overwriting.
func (s *s3FS) UploadIfNotExists(ctx context.Context, path string, data io.Reader) error {
	key := s.getFullPath(path)

	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:            aws.String(s.bucket),
		Key:               aws.String(key),
		Body:              data,
		IfNoneMatch:       aws.String("*"),
		ChecksumAlgorithm: s.checksumAlgorithm,
		StorageClass:      s.storageClass,
	})
	return s.handleError("UploadIfNotExists", err)
}
