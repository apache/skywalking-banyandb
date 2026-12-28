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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/rs/zerolog"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

func TestIsQuotaExceeded(t *testing.T) {
	httpErr := func(status int, inner error) error {
		return &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
			Err:      inner,
		}
	}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "plain_error", err: errors.New("boom"), want: false},
		{name: "http_507", err: httpErr(http.StatusInsufficientStorage, errors.New("full")), want: true},
		{name: "http_503_throttling", err: httpErr(http.StatusServiceUnavailable, &smithy.GenericAPIError{Code: "SlowDown"}), want: false},
		{name: "ceph_quota_exceeded", err: fmt.Errorf("put failed: %w", &smithy.GenericAPIError{Code: "QuotaExceeded"}), want: true},
		{name: "minio_bucket_quota", err: &smithy.GenericAPIError{Code: "BucketQuotaExceeded"}, want: true},
		{name: "minio_storage_full", err: &smithy.GenericAPIError{Code: "XMinioStorageFull"}, want: true},
		{name: "access_denied", err: &smithy.GenericAPIError{Code: "AccessDenied"}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isQuotaExceeded(tc.err); got != tc.want {
				t.Fatalf("isQuotaExceeded(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestNewS3Retryer(t *testing.T) {
	r := newS3Retryer()

	quota507 := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusInsufficientStorage}},
		Err:      &smithy.GenericAPIError{Code: "XMinioStorageFull"},
	}
	if r.IsErrorRetryable(quota507) {
		t.Fatal("507 quota error should not be retryable")
	}

	quotaCode := &smithy.GenericAPIError{Code: "QuotaExceeded"}
	if r.IsErrorRetryable(quotaCode) {
		t.Fatal("QuotaExceeded should not be retryable")
	}

	slowDown := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}},
		Err:      &smithy.GenericAPIError{Code: "SlowDown"},
	}
	if !r.IsErrorRetryable(slowDown) {
		t.Fatal("503 SlowDown should remain retryable")
	}
}

func TestWrapS3Error(t *testing.T) {
	if err := wrapS3Error(nil); err != nil {
		t.Fatalf("wrapS3Error(nil) = %v, want nil", err)
	}

	quotaErr := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusInsufficientStorage}},
		Err:      &smithy.GenericAPIError{Code: "XMinioStorageFull"},
	}
	if got := wrapS3Error(quotaErr); !errors.Is(got, remote.ErrQuotaExceeded) {
		t.Fatalf("wrapS3Error(507) = %v, want remote.ErrQuotaExceeded", got)
	}

	precondErr := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusPreconditionFailed}},
		Err:      &smithy.GenericAPIError{Code: "PreconditionFailed"},
	}
	if got := wrapS3Error(precondErr); !errors.Is(got, remote.ErrAlreadyExists) {
		t.Fatalf("wrapS3Error(412) = %v, want remote.ErrAlreadyExists", got)
	}

	otherErr := &smithy.GenericAPIError{Code: "AccessDenied"}
	if got := wrapS3Error(otherErr); !errors.Is(got, otherErr) || errors.Is(got, remote.ErrQuotaExceeded) || errors.Is(got, remote.ErrAlreadyExists) {
		t.Fatalf("wrapS3Error(AccessDenied) = %v, want original unwrapped error", got)
	}
}

type s3LogRecord struct {
	fields map[string]any
	module string
	level  zerolog.Level
}

type s3LogSink struct {
	records []s3LogRecord
	mu      sync.Mutex
}

func (s *s3LogSink) Admit(level zerolog.Level, module string, line []byte) {
	var fields map[string]any
	_ = json.Unmarshal(line, &fields)
	s.mu.Lock()
	s.records = append(s.records, s3LogRecord{module: module, level: level, fields: fields})
	s.mu.Unlock()
}

func (s *s3LogSink) matching(module string) []s3LogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []s3LogRecord
	for _, r := range s.records {
		if r.module == module {
			out = append(out, r)
		}
	}
	return out
}

func TestS3FSCruiseLogging(t *testing.T) {
	sink := &s3LogSink{}
	detach := logger.AttachNativeSink(sink)
	if err := logger.Init(logger.Logging{
		Env:   "prod",
		Level: "info",
		Native: logger.NativeLogging{
			Enabled: true,
			Level:   "info",
			TTLDays: 7,
		},
	}); err != nil {
		t.Fatalf("logger.Init: %v", err)
	}
	t.Cleanup(func() {
		detach()
		_ = logger.Init(logger.Logging{Env: "prod", Level: "info"})
	})

	fs := &s3FS{bucket: "banyandb-cold", l: logger.GetLogger("remote", "s3")}

	// Normal requests remain completely silent.
	if err := fs.handleError("Upload", nil); err != nil {
		t.Fatalf("handleError(nil) = %v", err)
	}
	if got := sink.matching("REMOTE.S3"); len(got) != 0 {
		t.Fatalf("expected 0 logs on normal request, got %d", len(got))
	}

	// Quota / 507 emits Error once on transition, stays quiet on repeated quota rejections, and re-arms after recovery.
	quotaErr := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusInsufficientStorage}},
		Err:      &smithy.GenericAPIError{Code: "XMinioStorageFull"},
	}
	quotaCodeErr := &smithy.GenericAPIError{Code: "QuotaExceeded"}
	if err := fs.handleError("Upload", quotaErr); !errors.Is(err, remote.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded, got %v", err)
	}
	if err := fs.handleError("Upload", quotaErr); !errors.Is(err, remote.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on repeated 507, got %v", err)
	}
	if err := fs.handleError("Upload", quotaCodeErr); !errors.Is(err, remote.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on repeated QuotaExceeded, got %v", err)
	}
	records := sink.matching("REMOTE.S3")
	if len(records) != 1 || records[0].level != zerolog.ErrorLevel {
		t.Fatalf("expected single transition Error record for repeated quota rejections, got %+v", records)
	}
	if records[0].fields["target"] != "banyandb-cold" || records[0].fields["operation"] != "Upload" || records[0].fields["status_code"] != float64(http.StatusInsufficientStorage) {
		t.Fatalf("unexpected quota log fields: %+v", records[0].fields)
	}

	// Recovery resets quota alert so next 507 logs a fresh Error record.
	if err := fs.handleError("Upload", nil); err != nil {
		t.Fatalf("handleError(nil) = %v", err)
	}
	if err := fs.handleError("Upload", quotaErr); !errors.Is(err, remote.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded after recovery, got %v", err)
	}
	records = sink.matching("REMOTE.S3")
	if len(records) != 2 || records[1].level != zerolog.ErrorLevel {
		t.Fatalf("expected re-armed Error record after recovery, got %+v", records)
	}
	if records[1].fields["operation"] != "Upload" || records[1].fields["status_code"] != float64(http.StatusInsufficientStorage) {
		t.Fatalf("unexpected re-armed quota log fields: %+v", records[1].fields)
	}

	// Rate-limit emits Warn once on transition, stays quiet on repeated 429/503, and re-arms after recovery.
	rateErr := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusTooManyRequests}},
		Err:      &smithy.GenericAPIError{Code: "SlowDown"},
	}
	_ = fs.handleError("Stat", rateErr)
	_ = fs.handleError("Stat", rateErr)
	records = sink.matching("REMOTE.S3")
	if len(records) != 3 || records[2].level != zerolog.WarnLevel {
		t.Fatalf("expected single transition Warn for repeated 429, got %d records", len(records))
	}
	if records[2].fields["operation"] != "Stat" || records[2].fields["status_code"] != float64(http.StatusTooManyRequests) {
		t.Fatalf("unexpected rate-limit log fields: %+v", records[2].fields)
	}

	// Recovery resets rate-limit alert so next episode warns again.
	_ = fs.handleError("Stat", nil)
	_ = fs.handleError("Download", rateErr)
	records = sink.matching("REMOTE.S3")
	if len(records) != 4 || records[3].level != zerolog.WarnLevel || records[3].fields["operation"] != "Download" {
		t.Fatalf("expected re-armed Warn after recovery, got %d records", len(records))
	}
}
