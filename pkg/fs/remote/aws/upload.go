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
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

const (
	// UploadPartSizeBytes is the fixed multipart upload chunk size (8 MiB).
	UploadPartSizeBytes = 8 * 1024 * 1024
	// MultipartUploadThreshold is the payload size threshold (16 MiB) at or above
	// which Upload switches from a single PutObject to a multipart upload.
	MultipartUploadThreshold = 16 * 1024 * 1024

	maxUploadParts           = 10000
	defaultUploadConcurrency = 4
	defaultUploadFailTimeout = 10 * time.Second
	partSizeMetadataKey      = "banyandb-part-size"
)

var _ remote.ConditionalUploader = (*s3FS)(nil)

func newTransferClient(client *s3.Client) *transfermanager.Client {
	return transfermanager.New(client, func(o *transfermanager.Options) {
		o.PartSizeBytes = UploadPartSizeBytes
		o.MultipartUploadThreshold = MultipartUploadThreshold
		o.Concurrency = defaultUploadConcurrency
		o.FailTimeout = defaultUploadFailTimeout
	})
}

func partSizeForObjectLength(objectSize int64) int64 {
	if objectSize > 0 && objectSize/UploadPartSizeBytes >= maxUploadParts {
		return objectSize/maxUploadParts + 1
	}
	return UploadPartSizeBytes
}

func effectiveUploadPartSize(data io.Reader) (int64, bool, error) {
	seeker, ok := data.(io.Seeker)
	if !ok {
		// Non-seekable stream: total size is unknown upfront, so attach the fixed
		// part size metadata in case transfermanager promotes it to multipart.
		return UploadPartSizeBytes, true, nil
	}
	cur, err := seeker.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, false, err
	}
	end, err := seeker.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, false, err
	}
	if _, err := seeker.Seek(cur, io.SeekStart); err != nil {
		return 0, false, err
	}
	objectSize := end - cur
	if objectSize < MultipartUploadThreshold {
		return 0, false, nil
	}
	return partSizeForObjectLength(objectSize), true, nil
}

// Upload streams data to S3 via AWS SDK v2 transfermanager, using a single
// PutObject below MultipartUploadThreshold (16 MiB) and concurrent fixed-size
// UploadPartSizeBytes (8 MiB) multipart uploads at or above 16 MiB.
//
// Integrity contract: transfermanager attaches hardware-accelerated CRC32C to
// every single PutObject and every multipart UploadPart (S3 rejects wire
// corruption with 400 BadDigest), commits multipart objects atomically via
// CompleteMultipartUpload (aborting on failure), and records the exact part size
// on multipart uploads in S3 object metadata (x-amz-meta-banyandb-part-size) so
// Stat callers can compute and verify the matching plain or composite
// "<base64>-<partCount>" CRC32C before deleting local data.
func (s *s3FS) Upload(ctx context.Context, path string, data io.Reader) error {
	key := s.getFullPath(path)

	uploader := s.transferClient
	if uploader == nil {
		uploader = newTransferClient(s.client)
	}

	partSize, recordPartSize, err := effectiveUploadPartSize(data)
	if err != nil {
		return err
	}

	var metadata map[string]string
	if recordPartSize {
		metadata = map[string]string{
			partSizeMetadataKey: strconv.FormatInt(partSize, 10),
		}
	}

	_, err = uploader.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket:            aws.String(s.bucket),
		Key:               aws.String(key),
		Body:              data,
		ChecksumAlgorithm: tmtypes.ChecksumAlgorithm(s.checksumAlgorithm),
		StorageClass:      tmtypes.StorageClass(s.storageClass),
		Metadata:          metadata,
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
