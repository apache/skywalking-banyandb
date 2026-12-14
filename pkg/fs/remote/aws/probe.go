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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/aws/smithy-go"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
)

const maxProbeReadBytes = int64(len(remote.ProbePayload) + 64)

// Probe verifies that the configured S3 identity can write, read, and delete an object.
func Probe(ctx context.Context, bucket, prefix string, userConfig *config2.FsConfig) error {
	if strings.TrimSpace(bucket) == "" {
		return fmt.Errorf("bucket name not provided")
	}
	if userConfig == nil || userConfig.S3 == nil {
		return fmt.Errorf("S3 config is nil")
	}

	probeCtx, cancel := context.WithTimeout(ctx, remote.ProbeTimeout)
	defer cancel()

	fs, err := NewFSWithContext(probeCtx, bucket+"/"+strings.Trim(prefix, "/"), userConfig)
	if err != nil {
		return err
	}
	defer fs.Close()
	suffix, err := newProbeSuffix()
	if err != nil {
		return fmt.Errorf("generate probe key suffix: %w", err)
	}
	key := remote.ProbeObjectPrefix + suffix
	return runProbe(probeCtx, fs, path.Join(bucket, prefix), key)
}

func runProbe(ctx context.Context, fs remote.FS, bucket, key string) error {
	if err := fs.Upload(ctx, key, strings.NewReader(remote.ProbePayload)); err != nil {
		return formatProbeErr("s3:PutObject", bucket, key, err)
	}
	body, err := fs.Download(ctx, key)
	if err != nil {
		cleanupProbeObject(ctx, fs, key)
		return formatProbeErr("s3:GetObject", bucket, key, err)
	}
	data, readErr := readProbeBody(body)
	if readErr != nil {
		cleanupProbeObject(ctx, fs, key)
		return fmt.Errorf("cloud storage probe s3:GetObject read failed for s3://%s/%s: %w", bucket, key, readErr)
	}
	if !bytes.Equal(data, []byte(remote.ProbePayload)) {
		cleanupProbeObject(ctx, fs, key)
		return fmt.Errorf("cloud storage probe payload mismatch for s3://%s/%s", bucket, key)
	}
	if err := fs.Delete(ctx, key); err != nil {
		return formatProbeErr("s3:DeleteObject", bucket, key, err)
	}
	return nil
}

func readProbeBody(body io.ReadCloser) ([]byte, error) {
	defer body.Close()
	return io.ReadAll(io.LimitReader(body, maxProbeReadBytes))
}

func cleanupProbeObject(ctx context.Context, fs remote.FS, key string) {
	if ctx.Err() == nil {
		_ = fs.Delete(ctx, key)
	}
}

func newProbeSuffix() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func formatProbeErr(action, bucket, key string, err error) error {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return fmt.Errorf("cloud storage probe failed at %s on s3://%s/%s (%s: %s): %w",
			action, bucket, key, apiErr.ErrorCode(), apiErr.ErrorMessage(), err)
	}
	return fmt.Errorf("cloud storage probe failed at %s on s3://%s/%s: %w", action, bucket, key, err)
}
