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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
)

const maxProbeReadBytes = int64(len(remote.ProbePayload) + 64)

type probeAPI interface {
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

func Probe(ctx context.Context, bucket, prefix string, userConfig *config2.FsConfig) error {
	if strings.TrimSpace(bucket) == "" {
		return fmt.Errorf("bucket name not provided")
	}
	if userConfig == nil || userConfig.S3 == nil {
		return fmt.Errorf("S3 config is nil")
	}

	probeCtx, cancel := context.WithTimeout(ctx, remote.ProbeTimeout)
	defer cancel()

	awsCfg, err := loadAWSConfig(probeCtx, userConfig.S3)
	if err != nil {
		return err
	}
	suffix, err := newProbeSuffix()
	if err != nil {
		return fmt.Errorf("generate probe key suffix: %w", err)
	}
	return runProbe(probeCtx, newS3Client(awsCfg, userConfig.S3), bucket, buildProbeKey(prefix, suffix))
}

func runProbe(ctx context.Context, client probeAPI, bucket, key string) error {
	_, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   strings.NewReader(remote.ProbePayload),
	})
	if err != nil {
		return formatProbeErr("s3:PutObject", bucket, key, err)
	}

	getOut, err := client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		cleanupProbeObject(ctx, client, bucket, key)
		return formatProbeErr("s3:GetObject", bucket, key, err)
	}
	data, readErr := readProbeBody(getOut.Body)
	if readErr != nil {
		cleanupProbeObject(ctx, client, bucket, key)
		return fmt.Errorf("cloud storage probe s3:GetObject read failed for s3://%s/%s: %w", bucket, key, readErr)
	}
	if !bytes.Equal(data, []byte(remote.ProbePayload)) {
		cleanupProbeObject(ctx, client, bucket, key)
		return fmt.Errorf("cloud storage probe payload mismatch for s3://%s/%s", bucket, key)
	}

	_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return formatProbeErr("s3:DeleteObject", bucket, key, err)
	}
	return nil
}

func readProbeBody(body io.ReadCloser) ([]byte, error) {
	defer body.Close()
	return io.ReadAll(io.LimitReader(body, maxProbeReadBytes))
}

func cleanupProbeObject(ctx context.Context, client probeAPI, bucket, key string) {
	if ctx.Err() != nil {
		return
	}
	_, _ = client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
}

func buildProbeKey(prefix, suffix string) string {
	trimmed := strings.Trim(prefix, "/")
	if trimmed == "" {
		return remote.ProbeObjectPrefix + suffix
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == "/" {
		return remote.ProbeObjectPrefix + suffix
	}
	return path.Join(cleaned, remote.ProbeObjectPrefix+suffix)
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
