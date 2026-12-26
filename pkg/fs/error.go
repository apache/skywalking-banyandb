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

// Package fs (file system) is an independent component to operate file and directory.
package fs

import (
	"errors"
	"fmt"
	iofs "io/fs"
)

// FileSystemError code.
const (
	isExistError = iota
	IsNotExistError
	permissionError
	openError
	deleteError
	writeError
	readError
	flushError
	closeError
	lockError
	otherError
)

// ErrLockHeld matches, through errors.Is, the error of CreateLockFile when another open file
// holds the lock. Any other failure to open or lock the file does not match it.
var ErrLockHeld = errors.New("the file is locked by another process")

// ErrLockUnsupported matches, through errors.Is, the error of CreateLockFile on a file system
// without locks. Other failures do not match it: SMB reports a held lock as a missing permission.
var ErrLockUnsupported = errors.New("the file system has no locks")

// FileSystemError implements the Error interface.
type FileSystemError struct {
	Message string
	Code    int
	// held marks a lockError whose lock another open file holds.
	held bool
	// unsupported marks a lockError of a file system without locks.
	unsupported bool
}

func (err *FileSystemError) Error() string {
	return fmt.Sprintf("File system return error: %s, error code: %d", err.Message, err.Code)
}

// Is reports whether the error matches one of the standard io/fs sentinel
// errors, so callers can use errors.Is with iofs.ErrNotExist, iofs.ErrExist
// and iofs.ErrPermission regardless of the underlying OS error wrapping,
// with ErrLockHeld for a lock another open file holds and with ErrLockUnsupported on
// a file system without locks.
// The target is compared directly (no recursive errors.Is) to mirror the
// convention used by syscall.Errno.Is in the standard library.
func (err *FileSystemError) Is(target error) bool {
	switch target {
	case iofs.ErrNotExist:
		return err.Code == IsNotExistError
	case iofs.ErrExist:
		return err.Code == isExistError
	case iofs.ErrPermission:
		return err.Code == permissionError
	case ErrLockHeld:
		return err.Code == lockError && err.held
	case ErrLockUnsupported:
		return err.Code == lockError && err.unsupported
	}
	return false
}
