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

// Package exitcode defines command process exit codes and maps errors to them.
package exitcode

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Exit codes of data export and import; codes 1 to 3 and 6 are shared, 4, 5 and 7 are import only,
// 8 is of rca collect, which also uses 1 to 3; schema diff adds 9 and 10.
const (
	// ExitUsage is a parameter or usage error.
	ExitUsage = 1
	// ExitPreflight is a read-only preflight rejection: nothing was written anywhere.
	ExitPreflight = 2
	// ExitRuntime is a failure during execution, after the preflight passed.
	ExitRuntime = 3
	// ExitVerify is an import whose --verify found the target's row counts inconsistent with
	// the rows sent, or could not complete the check.
	ExitVerify = 4
	// ExitPlanChanged is an import stopped by --abort-on-plan-change: the plan re-checked after
	// writing the schema differed, so the schema is written but no data was sent.
	ExitPlanChanged = 5
	// ExitResume is a resume that is impossible: the progress file is unusable, a binding
	// differs, the export session is gone, the exported schema changed, or the plan differs
	// from the recorded one. No data was sent, nothing was deleted, and the progress file is
	// kept; an import may have written the schema already.
	ExitResume = 6
	// ExitHalted is an import halted by its resume duplication policy (block); what was
	// imported before is valid.
	ExitHalted = 7
	// ExitIncomplete is an rca collect that saved its evidence, which has or may have gaps.
	ExitIncomplete = 8
	// ExitCompatible denotes schema differences that are all compatible.
	ExitCompatible = 9
	// ExitBreaking denotes a known or unproven schema incompatibility.
	ExitBreaking = 10
)

// ExitError carries a process exit code alongside the error.
type ExitError struct {
	Err  error
	Code int
}

func (e *ExitError) Error() string { return e.Err.Error() }

// Unwrap exposes the wrapped error to errors.Is / errors.As.
func (e *ExitError) Unwrap() error { return e.Err }

// Exit wraps a formatted error with an exit code.
func Exit(code int, format string, args ...any) *ExitError {
	return &ExitError{Code: code, Err: fmt.Errorf(format, args...)}
}

// For maps an error to the exit code of its cause: an ExitError keeps its code,
// INVALID_ARGUMENT is a usage error, a refusal the server made before writing anything
// (permission, authentication, precondition, not found, or UNIMPLEMENTED from a server
// without data export) is a preflight rejection, and everything else failed at run time.
func For(err error) int {
	var exitErr *ExitError
	if errors.As(err, &exitErr) {
		return exitErr.Code
	}
	switch status.Code(err) {
	case codes.InvalidArgument:
		return ExitUsage
	case codes.PermissionDenied, codes.Unauthenticated, codes.FailedPrecondition, codes.NotFound, codes.Unimplemented:
		return ExitPreflight
	default:
		return ExitRuntime
	}
}
