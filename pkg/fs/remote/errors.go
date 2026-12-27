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

// Error is an immutable sentinel error returned by cloud storage implementations.
type Error string

// Error implements the error interface.
func (e Error) Error() string { return string(e) }

const (
	// ErrAlreadyExists is returned by ConditionalUploader when the target cloud key already exists.
	ErrAlreadyExists Error = "cloud object already exists"
	// ErrQuotaExceeded is returned when cloud storage rejects a write due to full quota or disk.
	ErrQuotaExceeded Error = "cloud storage quota exceeded"
)
