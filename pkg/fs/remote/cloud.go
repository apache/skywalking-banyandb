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

package remote

import (
	"context"
	"io"
)

// ObjectInfo holds cloud object metadata returned without downloading the object body.
//
// ChecksumCRC32C is plain base64 for single-PUT objects (< 16 MiB) and an S3
// part-size-dependent composite "<base64>-<partCount>" for multipart objects
// (>= 16 MiB). Callers must not compare ChecksumCRC32C against a whole-file
// CRC32C for multipart objects; pre-pruning verification relies on in-flight
// per-part CRC32C enforcement, atomic CompleteMultipartUpload, and exact Size
// match instead.
type ObjectInfo struct {
	ETag           string
	ChecksumCRC32C string
	Size           int64
}

// StatFS inspects cloud object metadata without downloading object content.
// Pre-pruning verification and crash recovery check exact Size match alongside
// upload-time per-part CRC32C enforcement and atomic CompleteMultipartUpload,
// because ChecksumCRC32C is a part-size-dependent composite ("<base64>-<partCount>")
// on multipart objects (>= 16 MiB) rather than a whole-file CRC32C.
type StatFS interface {
	FS
	Stat(ctx context.Context, path string) (ObjectInfo, error)
}

// ConditionalUploader writes an object to cloud storage only if no object exists at path yet.
// Used for immutable .snp manifests so a collision fails with ErrAlreadyExists instead of overwriting.
type ConditionalUploader interface {
	FS
	UploadIfNotExists(ctx context.Context, path string, data io.Reader) error
}
