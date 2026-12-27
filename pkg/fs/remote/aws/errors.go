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
	"errors"
	"fmt"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

func isQuotaExceeded(err error) bool {
	if err == nil {
		return false
	}

	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusInsufficientStorage {
		return true
	}

	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}

	switch apiErr.ErrorCode() {
	case "QuotaExceeded", "BucketQuotaExceeded", "InsufficientStorage", "XMinioStorageFull":
		return true
	default:
		return false
	}
}

func newS3Retryer() aws.Retryer {
	return retry.NewStandard(func(o *retry.StandardOptions) {
		noQuotaRetry := retry.IsErrorRetryableFunc(func(err error) aws.Ternary {
			if isQuotaExceeded(err) {
				return aws.FalseTernary
			}
			return aws.UnknownTernary
		})
		// Prepend ahead of SDK defaults so HTTP 507 is rejected before the default 5xx retry rule runs.
		o.Retryables = append([]retry.IsErrorRetryable{noQuotaRetry}, o.Retryables...)
	})
}

func isPreconditionFailed(err error) bool {
	if err == nil {
		return false
	}

	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusPreconditionFailed {
		return true
	}

	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}

	return apiErr.ErrorCode() == "PreconditionFailed"
}

func httpStatusCode(err error) int {
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode()
	}
	return 0
}

func isRateLimited(err error) bool {
	if err == nil {
		return false
	}

	if code := httpStatusCode(err); code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable {
		return true
	}

	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}

	switch apiErr.ErrorCode() {
	case "SlowDown", "Throttling", "ThrottlingException", "RequestLimitExceeded":
		return true
	default:
		return false
	}
}

func wrapS3Error(err error) error {
	if err == nil {
		return nil
	}
	if isQuotaExceeded(err) {
		return fmt.Errorf("%w: %w", remote.ErrQuotaExceeded, err)
	}
	if isPreconditionFailed(err) {
		return fmt.Errorf("%w: %w", remote.ErrAlreadyExists, err)
	}
	return err
}
