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

package cloudoffload_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/ory/dockertest/v3"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote/aws"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/test/integration/dockertesthelper"
)

type minioHarness struct {
	proxy        *s3FaultProxy
	localCmd     *exec.Cmd
	localLogs    *bytes.Buffer
	upstreamURL  string
	bucket       string
	tempDir      string
	configPath   string
	credsPath    string
	useContainer bool
}

const (
	harnessConfigContent = `[default]
output = json
region = us-east-1
`
	minioStartupTimeout = 15 * time.Second
)

func startMinIOHarness() (*minioHarness, error) {
	tempDir, err := os.MkdirTemp("", "banyandb-cloud-offload-")
	if err != nil {
		return nil, fmt.Errorf("create harness temp dir: %w", err)
	}

	h := &minioHarness{
		bucket:     dockertesthelper.BucketName,
		tempDir:    tempDir,
		configPath: filepath.Join(tempDir, "config"),
		credsPath:  filepath.Join(tempDir, "credentials"),
	}

	if writeErr := os.WriteFile(h.configPath, []byte(harnessConfigContent), 0o600); writeErr != nil {
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("write aws config: %w", writeErr)
	}
	if writeErr := os.WriteFile(h.credsPath, []byte(dockertesthelper.CredentialsContent), 0o600); writeErr != nil {
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("write aws credentials: %w", writeErr)
	}

	if err = h.startBackend(); err != nil {
		_ = h.Close()
		return nil, err
	}

	proxy, err := newS3FaultProxy(h.upstreamURL)
	if err != nil {
		_ = h.Close()
		return nil, fmt.Errorf("start fault proxy: %w", err)
	}
	h.proxy = proxy

	return h, nil
}

func (h *minioHarness) startBackend() error {
	if dockerAvailable() {
		if err := dockertesthelper.InitMinIOContainer(); err != nil {
			return fmt.Errorf("init MinIO docker container: %w", err)
		}
		h.useContainer = true
		h.upstreamURL = "http://" + dockertesthelper.MinioEndpoint
		return nil
	}

	minioBin, lookErr := exec.LookPath("minio")
	if lookErr != nil {
		return fmt.Errorf("docker daemon unavailable and minio binary not found in PATH: %w", lookErr)
	}

	return h.startLocalMinIO(minioBin)
}

func dockerAvailable() bool {
	pool, err := dockertest.NewPool("")
	if err != nil {
		return false
	}
	return pool.Client.Ping() == nil
}

func (h *minioHarness) startLocalMinIO(minioBin string) error {
	ports, err := test.AllocateFreePorts(2)
	if err != nil {
		return fmt.Errorf("allocate free ports for local minio: %w", err)
	}

	dataDir := filepath.Join(h.tempDir, "minio-data")
	if mkErr := os.MkdirAll(dataDir, 0o700); mkErr != nil {
		return fmt.Errorf("create local minio data dir: %w", mkErr)
	}

	apiAddr := fmt.Sprintf("127.0.0.1:%d", ports[0])
	consoleAddr := fmt.Sprintf("127.0.0.1:%d", ports[1])
	h.localLogs = &bytes.Buffer{}

	// #nosec G204 -- minioBin is resolved via exec.LookPath("minio") for local test execution.
	cmd := exec.Command(minioBin, "server", dataDir, "--address", apiAddr, "--console-address", consoleAddr)
	cmd.Env = append(os.Environ(),
		"MINIO_ROOT_USER="+dockertesthelper.MinioRootUser,
		"MINIO_ROOT_PASSWORD="+dockertesthelper.MinioRootPassword,
	)
	cmd.Stdout = h.localLogs
	cmd.Stderr = h.localLogs

	if startErr := cmd.Start(); startErr != nil {
		return fmt.Errorf("start local minio: %w", startErr)
	}
	h.localCmd = cmd
	h.upstreamURL = "http://" + apiAddr

	if readyErr := h.waitAndCreateBucket(apiAddr); readyErr != nil {
		return fmt.Errorf("local minio readiness failed: %w (logs: %s)", readyErr, h.localLogs.String())
	}
	return nil
}

func (h *minioHarness) waitAndCreateBucket(endpoint string) error {
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(dockertesthelper.MinioRootUser, dockertesthelper.MinioRootPassword, ""),
		Secure: false,
	})
	if err != nil {
		return fmt.Errorf("create minio client: %w", err)
	}

	deadline := time.Now().Add(minioStartupTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		lastErr = ensureBucket(ctx, client, h.bucket)
		cancel()
		if lastErr == nil {
			return nil
		}
		time.Sleep(150 * time.Millisecond)
	}
	return lastErr
}

func ensureBucket(ctx context.Context, client *minio.Client, bucket string) error {
	exists, err := client.BucketExists(ctx, bucket)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	return client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{})
}

func (h *minioHarness) newProxiedFS(ctx context.Context, basePath string) (remote.FS, error) {
	return h.newFS(ctx, h.proxy.URL(), basePath)
}

func (h *minioHarness) newDirectFS(ctx context.Context, basePath string) (remote.FS, error) {
	return h.newFS(ctx, h.upstreamURL, basePath)
}

func (h *minioHarness) newFS(ctx context.Context, endpoint, basePath string) (remote.FS, error) {
	fullPath := h.bucket
	if basePath != "" {
		fullPath = path.Join(h.bucket, basePath)
	}
	return aws.NewFSWithContext(ctx, fullPath, &config.FsConfig{
		S3: &config.S3Config{
			S3ConfigFilePath:     h.configPath,
			S3CredentialFilePath: h.credsPath,
			Endpoint:             endpoint,
			UsePathStyle:         true,
		},
	})
}

func (h *minioHarness) Close() error {
	var errs []error
	if h.proxy != nil {
		h.proxy.Close()
		h.proxy = nil
	}
	if h.useContainer {
		if err := dockertesthelper.CloseMinioContainer(); err != nil {
			errs = append(errs, err)
		}
		h.useContainer = false
	}
	if h.localCmd != nil && h.localCmd.Process != nil {
		_ = h.localCmd.Process.Kill()
		_, _ = h.localCmd.Process.Wait()
		h.localCmd = nil
	}
	if h.tempDir != "" {
		if err := os.RemoveAll(h.tempDir); err != nil {
			errs = append(errs, err)
		}
		h.tempDir = ""
	}
	return errors.Join(errs...)
}

func readAllAndClose(rc io.ReadCloser) ([]byte, error) {
	defer func() {
		_ = rc.Close()
	}()
	return io.ReadAll(rc)
}
