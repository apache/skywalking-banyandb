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
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
)

type fakeProbeClient struct {
	putErr    error
	getErr    error
	deleteErr error
	getBody   io.ReadCloser
	stored    string
	override  *string
	calls     []string
}

func (f *fakeProbeClient) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	f.calls = append(f.calls, "put:"+aws.ToString(in.Key))
	if f.putErr != nil {
		return nil, f.putErr
	}
	b, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	f.stored = string(b)
	return &s3.PutObjectOutput{}, nil
}

func (f *fakeProbeClient) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	f.calls = append(f.calls, "get:"+aws.ToString(in.Key))
	if f.getErr != nil {
		return nil, f.getErr
	}
	if f.getBody != nil {
		return &s3.GetObjectOutput{Body: f.getBody}, nil
	}
	body := f.stored
	if f.override != nil {
		body = *f.override
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(strings.NewReader(body))}, nil
}

func (f *fakeProbeClient) DeleteObject(_ context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	f.calls = append(f.calls, "delete:"+aws.ToString(in.Key))
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &s3.DeleteObjectOutput{}, nil
}

type failingReadCloser struct {
	err error
}

func (f failingReadCloser) Read(_ []byte) (int, error) {
	return 0, f.err
}

func (failingReadCloser) Close() error {
	return nil
}

func TestBuildProbeKey(t *testing.T) {
	cases := []struct {
		name   string
		prefix string
		want   string
	}{
		{name: "empty", prefix: "", want: remote.ProbeObjectPrefix + "abc"},
		{name: "simple", prefix: "prod", want: "prod/" + remote.ProbeObjectPrefix + "abc"},
		{name: "trailing_slash", prefix: "prod/", want: "prod/" + remote.ProbeObjectPrefix + "abc"},
		{name: "duplicate_slashes", prefix: "a//b/", want: "a/b/" + remote.ProbeObjectPrefix + "abc"},
		{name: "slashes_only", prefix: "///", want: remote.ProbeObjectPrefix + "abc"},
		{name: "dot_only", prefix: ".", want: remote.ProbeObjectPrefix + "abc"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := buildProbeKey(tc.prefix, "abc"); got != tc.want {
				t.Fatalf("buildProbeKey(%q) = %q, want %q", tc.prefix, got, tc.want)
			}
		})
	}
}

func TestNewProbeSuffix(t *testing.T) {
	first, err := newProbeSuffix()
	if err != nil {
		t.Fatalf("newProbeSuffix failed: %v", err)
	}
	second, err := newProbeSuffix()
	if err != nil {
		t.Fatalf("newProbeSuffix failed: %v", err)
	}
	if len(first) != 16 || len(second) != 16 {
		t.Fatalf("got lengths (%d, %d), want 16", len(first), len(second))
	}
	if first == second {
		t.Fatalf("expected unique suffixes, got duplicate %q", first)
	}
}

func TestRunProbe(t *testing.T) {
	const (
		bucket = "banyandb-cold"
		key    = "prod/" + remote.ProbeObjectPrefix + "01"
	)

	t.Run("success_put_get_delete", func(t *testing.T) {
		client := &fakeProbeClient{}
		if err := runProbe(context.Background(), client, bucket, key); err != nil {
			t.Fatalf("runProbe failed: %v", err)
		}
		wantCalls := []string{"put:" + key, "get:" + key, "delete:" + key}
		if !reflect.DeepEqual(client.calls, wantCalls) {
			t.Fatalf("calls = %v, want %v", client.calls, wantCalls)
		}
		if client.stored != remote.ProbePayload {
			t.Fatalf("stored = %q, want %q", client.stored, remote.ProbePayload)
		}
	})

	t.Run("put_access_denied", func(t *testing.T) {
		apiErr := &smithy.GenericAPIError{Code: "AccessDenied", Message: "put denied"}
		client := &fakeProbeClient{putErr: apiErr}
		err := runProbe(context.Background(), client, bucket, key)
		if err == nil || !strings.Contains(err.Error(), "s3:PutObject") || !strings.Contains(err.Error(), "AccessDenied") {
			t.Fatalf("err = %v, want s3:PutObject AccessDenied", err)
		}
		if !errors.Is(err, apiErr) {
			t.Fatalf("err does not wrap apiErr: %v", err)
		}
		if !reflect.DeepEqual(client.calls, []string{"put:" + key}) {
			t.Fatalf("calls = %v, want only put", client.calls)
		}
	})

	t.Run("put_no_such_bucket", func(t *testing.T) {
		apiErr := &smithy.GenericAPIError{Code: "NoSuchBucket", Message: "missing bucket"}
		client := &fakeProbeClient{putErr: apiErr}
		err := runProbe(context.Background(), client, bucket, key)
		if err == nil || !strings.Contains(err.Error(), "s3:PutObject") || !strings.Contains(err.Error(), "NoSuchBucket") {
			t.Fatalf("err = %v, want s3:PutObject NoSuchBucket", err)
		}
	})

	t.Run("delete_access_denied", func(t *testing.T) {
		apiErr := &smithy.GenericAPIError{Code: "AccessDenied", Message: "delete denied"}
		client := &fakeProbeClient{deleteErr: apiErr}
		err := runProbe(context.Background(), client, bucket, key)
		if err == nil || !strings.Contains(err.Error(), "s3:DeleteObject") || !strings.Contains(err.Error(), "AccessDenied") {
			t.Fatalf("err = %v, want s3:DeleteObject AccessDenied", err)
		}
	})

	t.Run("wraps_non_smithy_transport_error", func(t *testing.T) {
		netErr := errors.New("connection refused")
		client := &fakeProbeClient{putErr: netErr}
		err := runProbe(context.Background(), client, bucket, key)
		if err == nil || !strings.Contains(err.Error(), "s3:PutObject") || !errors.Is(err, netErr) {
			t.Fatalf("err = %v, want wrapped transport error", err)
		}
	})
}

func TestRunProbeCleanup(t *testing.T) {
	const (
		bucket = "banyandb-cold"
		key    = "prod/" + remote.ProbeObjectPrefix + "01"
	)

	t.Run("get_access_denied_cleans_up", func(t *testing.T) {
		apiErr := &smithy.GenericAPIError{Code: "AccessDenied", Message: "get denied"}
		client := &fakeProbeClient{getErr: apiErr}
		err := runProbe(context.Background(), client, bucket, key)
		if err == nil || !strings.Contains(err.Error(), "s3:GetObject") || !strings.Contains(err.Error(), "AccessDenied") {
			t.Fatalf("err = %v, want s3:GetObject AccessDenied", err)
		}
		wantCalls := []string{"put:" + key, "get:" + key, "delete:" + key}
		if !reflect.DeepEqual(client.calls, wantCalls) {
			t.Fatalf("calls = %v, want %v", client.calls, wantCalls)
		}
	})

	t.Run("get_body_read_error_cleans_up", func(t *testing.T) {
		readErr := errors.New("stream reset")
		client := &fakeProbeClient{getBody: failingReadCloser{err: readErr}}
		err := runProbe(context.Background(), client, bucket, key)
		if err == nil || !strings.Contains(err.Error(), "s3:GetObject read failed") || !errors.Is(err, readErr) {
			t.Fatalf("err = %v, want wrapped read error", err)
		}
		wantCalls := []string{"put:" + key, "get:" + key, "delete:" + key}
		if !reflect.DeepEqual(client.calls, wantCalls) {
			t.Fatalf("calls = %v, want %v", client.calls, wantCalls)
		}
	})

	t.Run("payload_mismatch_cleans_up", func(t *testing.T) {
		corrupt := "corrupt-bytes"
		client := &fakeProbeClient{override: &corrupt}
		err := runProbe(context.Background(), client, bucket, key)
		if err == nil || !strings.Contains(err.Error(), "payload mismatch") {
			t.Fatalf("err = %v, want payload mismatch", err)
		}
		wantCalls := []string{"put:" + key, "get:" + key, "delete:" + key}
		if !reflect.DeepEqual(client.calls, wantCalls) {
			t.Fatalf("calls = %v, want %v", client.calls, wantCalls)
		}
	})

	t.Run("skips_cleanup_when_context_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		client := &fakeProbeClient{getErr: context.Canceled}
		err := runProbe(ctx, client, bucket, key)
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		wantCalls := []string{"put:" + key, "get:" + key}
		if !reflect.DeepEqual(client.calls, wantCalls) {
			t.Fatalf("calls = %v, want %v (cleanup skipped)", client.calls, wantCalls)
		}
	})
}

func TestProbeGuardClauses(t *testing.T) {
	cases := []struct {
		cfg     *config2.FsConfig
		name    string
		bucket  string
		wantErr string
	}{
		{name: "empty_bucket", bucket: "", cfg: &config2.FsConfig{S3: &config2.S3Config{}}, wantErr: "bucket name not provided"},
		{name: "whitespace_bucket", bucket: "   ", cfg: &config2.FsConfig{S3: &config2.S3Config{}}, wantErr: "bucket name not provided"},
		{name: "nil_user_config", bucket: "bucket", cfg: nil, wantErr: "S3 config is nil"},
		{name: "nil_s3_config", bucket: "bucket", cfg: &config2.FsConfig{}, wantErr: "S3 config is nil"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Probe(context.Background(), tc.bucket, "prefix", tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestProbeHTTPRoundTrip(t *testing.T) {
	var (
		mu      sync.Mutex
		objects = make(map[string][]byte)
		methods []string
	)
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		methods = append(methods, r.Method)
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[r.URL.Path] = body
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			delete(objects, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer s3Srv.Close()

	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "test-ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-sk")

	err := Probe(context.Background(), "test-bucket", "cluster/", &config2.FsConfig{
		S3: &config2.S3Config{
			Endpoint:     s3Srv.URL,
			UsePathStyle: true,
		},
	})
	if err != nil {
		t.Fatalf("Probe failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(methods, []string{http.MethodPut, http.MethodGet, http.MethodDelete}) {
		t.Fatalf("HTTP methods = %v, want [PUT GET DELETE]", methods)
	}
	if len(objects) != 0 {
		t.Fatalf("expected temporary probe object cleaned up, remaining = %d", len(objects))
	}
}
