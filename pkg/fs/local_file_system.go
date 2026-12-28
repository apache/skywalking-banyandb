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
	"bufio"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/shirou/gopsutil/v3/disk"

	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/pool"
)

// localFileSystem implements the File System interface.
type localFileSystem struct {
	logger *logger.Logger
	ioSize int
}

// LocalFile implements the File interface.
type LocalFile struct {
	file      *os.File
	ioSize    int
	cached    bool // Caching decision from upper layer
	writable  bool
	seqSynced bool
	locked    bool
}

// IsLocked reports whether this file was acquired through CreateLockFile.
// It is used by ownership-bound storage adapters; callers cannot set the
// private marker on a LocalFile obtained through any other constructor.
func (file *LocalFile) IsLocked() bool {
	return file != nil && file.locked
}

// createLockFile opens the lock file name, takes its exclusive lock without waiting through lock,
// which also reports whether a failure means another open file holds it, and returns the locked file.
func createLockFile(name string, permission Mode, opts []LockOption, lock func(*os.File) (held bool, err error)) (File, error) {
	var o lockOptions
	for _, opt := range opts {
		opt(&o)
	}
	flags := os.O_RDWR | os.O_CREATE
	if o.preserve {
		flags |= preservedLockOpenFlags
	} else {
		flags |= os.O_TRUNC
	}
	file, err := os.OpenFile(name, flags, os.FileMode(permission))
	switch {
	case err == nil:
		return lockOpenedFile(file, name, o.preserve, lock)
	case os.IsExist(err):
		return nil, &FileSystemError{
			Code:    isExistError,
			Message: fmt.Sprintf("File is exist, file name: %s,error message: %s", name, err),
		}
	case os.IsPermission(err):
		return nil, &FileSystemError{
			Code:    permissionError,
			Message: fmt.Sprintf("There is not enough permission, file name: %s, permission: %d,error message: %s", name, permission, err),
		}
	default:
		return nil, &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Create file return error, file name: %s,error message: %s", name, err),
		}
	}
}

func lockOpenedFile(file *os.File, name string, preserve bool, lock func(*os.File) (bool, error)) (File, error) {
	if preserve {
		info, err := file.Stat()
		if err == nil && !info.Mode().IsRegular() {
			err = fmt.Errorf("%s is not a regular file (%s)", name, info.Mode().Type())
		}
		if err != nil {
			_ = file.Close()
			return nil, &FileSystemError{
				Code:    otherError,
				Message: fmt.Sprintf("Create file return error, file name: %s,error message: %s", name, err),
			}
		}
	}
	if held, err := lock(file); err != nil {
		_ = file.Close()
		return nil, &FileSystemError{
			Code:        lockError,
			Message:     fmt.Sprintf("Cannot lock file, file name: %s, error message: %s", name, err),
			held:        held,
			unsupported: errors.Is(err, errors.ErrUnsupported) || errors.Is(err, syscall.ENOLCK),
		}
	}
	if preserve {
		if err := file.Truncate(0); err != nil {
			_ = file.Close()
			return nil, &FileSystemError{
				Code:    otherError,
				Message: fmt.Sprintf("Create file return error, file name: %s,error message: %s", name, err),
			}
		}
	}
	return &LocalFile{file: file, locked: true}, nil
}

// NewLocalFileSystem is used to create the Local File system.
func NewLocalFileSystem() FileSystem {
	return &localFileSystem{
		logger: logger.GetLogger(moduleName),
		ioSize: 0,
	}
}

// NewLocalFileSystemWithLogger is used to create the Local File system with logger.
func NewLocalFileSystemWithLogger(parent *logger.Logger) FileSystem {
	return &localFileSystem{
		logger: parent.Named(moduleName),
		ioSize: 0,
	}
}

// NewLocalFileSystemWithLoggerAndLimit is used to create the Local File system with logger and limit,
// limit is used to set the IO size.
func NewLocalFileSystemWithLoggerAndLimit(parent *logger.Logger, limit uint64) FileSystem {
	ioSize := limit2IOSize(limit)
	return &localFileSystem{
		logger: parent.Named(moduleName),
		ioSize: ioSize,
	}
}

// Limit2IOSize is used to transfer protector memory limit to IO size.
func limit2IOSize(limit uint64) int {
	ioSize := limit / 1024 / 10
	return max(4*1024, min(256*1024, int(ioSize)))
}

func applyFadviseBestEffort(file *os.File, offset, length int64) {
	if adviseErr := applyFadviseToFD(file.Fd(), offset, length); adviseErr != nil {
		return
	}
}

func readErrorHandle(operation string, err error, name string, size int) (int, error) {
	switch {
	case errors.Is(err, io.EOF):
		return size, err
	case os.IsNotExist(err):
		return size, &FileSystemError{
			Code:    IsNotExistError,
			Message: fmt.Sprintf("%s failed, file is not exist, file name: %s, error message: %s", operation, name, err),
		}
	case os.IsPermission(err):
		return size, &FileSystemError{
			Code:    permissionError,
			Message: fmt.Sprintf("%s failed, there is not enough permission, file name: %s, error message: %s", operation, name, err),
		}
	default:
		return size, &FileSystemError{
			Code:    readError,
			Message: fmt.Sprintf("%s failed, read file error, file name: %s, read file size: %d, error message: %s", operation, name, size, err),
		}
	}
}

func (fs *localFileSystem) MkdirIfNotExist(path string, permission Mode) {
	if fs.pathExist(path) {
		return
	}
	fs.mkdir(path, permission)
}

func (fs *localFileSystem) MkdirPanicIfExist(path string, permission Mode) {
	if fs.pathExist(path) {
		fs.logger.Panic().Str("path", path).Msg("directory is exist")
	}
	fs.mkdir(path, permission)
}

func (fs *localFileSystem) mkdir(path string, permission Mode) {
	if err := os.MkdirAll(path, os.FileMode(permission)); err != nil {
		fs.logger.Panic().Str("path", path).Err(err).Msg("failed to create directory")
	}
	parentDirPath := filepath.Dir(path)
	fs.SyncPath(parentDirPath)
}

func (fs *localFileSystem) pathExist(path string) bool {
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return false
		}
		fs.logger.Panic().Str("path", path).Err(err).Msg("failed to stat path")
	}
	return true
}

func (fs *localFileSystem) ReadDir(dirname string) []DirEntry {
	des, err := os.ReadDir(dirname)
	if err != nil {
		fs.logger.Panic().Str("dirname", dirname).Err(err).Msg("failed to read directory")
	}
	result := make([]DirEntry, len(des))
	for i, de := range des {
		result[i] = DirEntry(de)
	}
	return result
}

// ReadDirLimit reads at most limit entries of dirname, or all of them when limit is not positive.
func (fs *localFileSystem) ReadDirLimit(dirname string, limit int) ([]DirEntry, error) {
	directory, err := os.Open(dirname)
	if err != nil {
		return nil, pathError("Open directory", dirname, err)
	}
	des, readErr := directory.ReadDir(limit)
	closeErr := directory.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return nil, pathError("Read directory", dirname, readErr)
	}
	if closeErr != nil {
		return nil, &FileSystemError{
			Code:    closeError,
			Message: fmt.Sprintf("Close directory error, directory name: %s, error message: %s", dirname, closeErr),
		}
	}
	result := make([]DirEntry, len(des))
	for i, de := range des {
		result[i] = DirEntry(de)
	}
	return result, nil
}

// MkdirAll creates path and any missing parents.
func (fs *localFileSystem) MkdirAll(path string, permission Mode) error {
	if err := os.MkdirAll(path, os.FileMode(permission)); err != nil {
		return pathError("Create directory", path, err)
	}
	return nil
}

// Lstat describes the named file without following a final symbolic link.
func (fs *localFileSystem) Lstat(name string) (iofs.FileInfo, error) {
	info, err := os.Lstat(name)
	if err != nil {
		return nil, pathError("Stat", name, err)
	}
	return info, nil
}

// pathError classifies err from operation on name so that errors.Is keeps
// matching the io/fs sentinels.
func pathError(operation, name string, err error) error {
	code := otherError
	switch {
	case os.IsNotExist(err):
		code = IsNotExistError
	case os.IsExist(err):
		code = isExistError
	case os.IsPermission(err):
		code = permissionError
	}
	return &FileSystemError{
		Code:    code,
		Message: fmt.Sprintf("%s error, name: %s, error message: %s", operation, name, err),
	}
}

// CreateFile is used to create and open the file by specified name and mode.
func (fs *localFileSystem) CreateFile(name string, permission Mode) (File, error) {
	file, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, os.FileMode(permission))
	switch {
	case err == nil:
		return &LocalFile{
			file:     file,
			ioSize:   fs.ioSize,
			writable: true,
		}, nil
	case os.IsExist(err):
		return nil, &FileSystemError{
			Code:    isExistError,
			Message: fmt.Sprintf("File is exist, file name: %s,error message: %s", name, err),
		}
	case os.IsPermission(err):
		return nil, &FileSystemError{
			Code:    permissionError,
			Message: fmt.Sprintf("There is not enough permission, file name: %s, permission: %d,error message: %s", name, permission, err),
		}
	default:
		return nil, &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Create file return error, file name: %s,error message: %s", name, err),
		}
	}
}

func (fs *localFileSystem) OpenFile(name string) (File, error) {
	file, err := os.Open(name)
	switch {
	case err == nil:
		return &LocalFile{
			file:   file,
			ioSize: fs.ioSize,
		}, nil
	case os.IsNotExist(err):
		return nil, &FileSystemError{
			Code:    IsNotExistError,
			Message: fmt.Sprintf("File is not exist, file name: %s,error message: %s", name, err),
		}
	case os.IsPermission(err):
		return nil, &FileSystemError{
			Code:    permissionError,
			Message: fmt.Sprintf("There is not enough permission, file name: %s, error message: %s", name, err),
		}
	default:
		return nil, &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Create file return error, file name: %s,error message: %s", name, err),
		}
	}
}

// Write flushes all data to one file.
func (fs *localFileSystem) Write(buffer []byte, name string, permission Mode) (int, error) {
	file, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, os.FileMode(permission))
	if err != nil {
		switch {
		case os.IsExist(err):
			return 0, &FileSystemError{
				Code:    isExistError,
				Message: fmt.Sprintf("File is exist, file name: %s,error message: %s", name, err),
			}
		case os.IsPermission(err):
			return 0, &FileSystemError{
				Code:    permissionError,
				Message: fmt.Sprintf("There is not enough permission, file name: %s, permission: %d,error message: %s", name, permission, err),
			}
		default:
			return 0, &FileSystemError{
				Code:    otherError,
				Message: fmt.Sprintf("Create file return error, file name: %s,error message: %s", name, err),
			}
		}
	}
	defer file.Close()

	size, err := file.Write(buffer)
	if err != nil {
		return size, &FileSystemError{
			Code:    flushError,
			Message: fmt.Sprintf("Flush file return error, file name: %s,error message: %s", name, err),
		}
	}
	if syncErr := file.Sync(); syncErr != nil {
		return size, &FileSystemError{
			Code:    flushError,
			Message: fmt.Sprintf("Sync file return error, file name: %s, error message: %s", name, syncErr),
		}
	}

	return size, nil
}

// invokeTestHookAfterTmpFsync is a no-op in production. The test build
// overrides it via pkg/fs/local_file_system_testhook_test.go to simulate a
// crash between WriteAtomic's fsync(tmp) and rename.
var invokeTestHookAfterTmpFsync = func() {}

// WriteAtomic writes buffer to name+".tmp", fsyncs it, renames over name, and
// fsyncs the parent directory. See FileSystem.WriteAtomic for semantics.
//
// On a re-tried call after a prior crash mid-rename, a stale ".tmp" sibling
// from the prior attempt is overwritten via O_TRUNC. The "next-boot
// inspection" semantics in the FileSystem interface docstring still hold:
// CleanupLeftoverTmp on the next part open will remove the .tmp once a
// matching final exists, and a .tmp without its final remains until the
// next successful WriteAtomic to the same name.
func (fs *localFileSystem) WriteAtomic(buffer []byte, name string, permission Mode) (int, error) {
	tmpName := name + ".tmp"
	parentDir := filepath.Dir(name)
	file, err := os.OpenFile(tmpName, os.O_RDWR|os.O_CREATE|os.O_TRUNC, os.FileMode(permission))
	if err != nil {
		if os.IsPermission(err) {
			return 0, &FileSystemError{
				Code:    permissionError,
				Message: fmt.Sprintf("There is not enough permission, file name: %s, permission: %d, error message: %s", tmpName, permission, err),
			}
		}
		return 0, &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Create tmp file return error, file name: %s, error message: %s", tmpName, err),
		}
	}
	size, writeErr := file.Write(buffer)
	if writeErr != nil {
		_ = file.Close()
		_ = os.Remove(tmpName)
		return size, &FileSystemError{
			Code:    flushError,
			Message: fmt.Sprintf("Write tmp file return error, file name: %s, error message: %s", tmpName, writeErr),
		}
	}
	if syncErr := file.Sync(); syncErr != nil {
		_ = file.Close()
		_ = os.Remove(tmpName)
		return size, &FileSystemError{
			Code:    flushError,
			Message: fmt.Sprintf("Sync tmp file return error, file name: %s, error message: %s", tmpName, syncErr),
		}
	}
	if closeErr := file.Close(); closeErr != nil {
		_ = os.Remove(tmpName)
		return size, &FileSystemError{
			Code:    closeError,
			Message: fmt.Sprintf("Close tmp file return error, file name: %s, error message: %s", tmpName, closeErr),
		}
	}
	invokeTestHookAfterTmpFsync()
	if renameErr := os.Rename(tmpName, name); renameErr != nil {
		// Do NOT remove the .tmp on rename failure: it is fully written
		// and fsynced — the only durable record of what we tried to
		// commit — and an operator may need it for forensic recovery.
		// The next successful WriteAtomic call to the same name will
		// overwrite it via O_TRUNC, so no orphan accumulates.
		return size, &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Rename %s -> %s return error: %s", tmpName, name, renameErr),
		}
	}
	if err := syncDir(parentDir); err != nil {
		return size, &FileSystemError{
			Code:    flushError,
			Message: fmt.Sprintf("Sync parent dir return error, dir name: %s, error message: %s", parentDir, err),
		}
	}
	return size, nil
}

// Read is used to read the entire file using streaming read.
func (fs *localFileSystem) Read(name string) ([]byte, error) {
	data, err := os.ReadFile(name)
	switch {
	case err == nil:
		return data, nil
	case os.IsNotExist(err):
		return data, &FileSystemError{
			Code:    IsNotExistError,
			Message: fmt.Sprintf("File is not exist, file name: %s, error message: %s", name, err),
		}
	case os.IsPermission(err):
		return data, &FileSystemError{
			Code:    permissionError,
			Message: fmt.Sprintf("There is not enough permission, file name: %s, error message: %s", name, err),
		}
	default:
		return data, &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Read file error, file name: %s, error message: %s", name, err),
		}
	}
}

// Rename renames oldPath to newPath atomically.
func (fs *localFileSystem) Rename(oldPath, newPath string) error {
	if err := os.Rename(oldPath, newPath); err != nil {
		if os.IsNotExist(err) {
			return &FileSystemError{
				Code:    IsNotExistError,
				Message: fmt.Sprintf("Rename failed, file does not exist, old: %s, new: %s, error: %s", oldPath, newPath, err),
			}
		}
		if os.IsPermission(err) {
			return &FileSystemError{
				Code:    permissionError,
				Message: fmt.Sprintf("Rename failed, permission denied, old: %s, new: %s, error: %s", oldPath, newPath, err),
			}
		}
		return &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Rename failed, old: %s, new: %s, error: %s", oldPath, newPath, err),
		}
	}
	return nil
}

// DeleteFile is used to delete the file.
func (fs *localFileSystem) DeleteFile(name string) error {
	err := os.Remove(name)
	switch {
	case err == nil:
		return nil
	case os.IsNotExist(err):
		return &FileSystemError{
			Code:    IsNotExistError,
			Message: fmt.Sprintf("File is not exist, file name: %s, error message: %s", name, err),
		}
	case os.IsPermission(err):
		return &FileSystemError{
			Code:    permissionError,
			Message: fmt.Sprintf("There is not enough permission, file name: %s, error message: %s", name, err),
		}
	default:
		return &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Delete file error, file name: %s, error message: %s", name, err),
		}
	}
}

func (fs *localFileSystem) MustRMAll(path string) {
	if err := os.RemoveAll(path); err == nil {
		return
	}
	for i := 0; i < 5; i++ {
		time.Sleep(time.Second)
		if err := os.RemoveAll(path); err == nil {
			return
		}
	}
	fs.logger.Panic().Str("path", path).Msg("failed to remove all files under path")
}

func (fs *localFileSystem) MustGetFreeSpace(path string) uint64 {
	usage, err := disk.Usage(path)
	if err != nil {
		fs.logger.Panic().Str("path", path).Err(err).Msg("failed to get disk usage")
	}
	return usage.Free
}

func (fs *localFileSystem) MustGetTotalSpace(path string) uint64 {
	usage, err := disk.Usage(path)
	if err != nil {
		fs.logger.Panic().Str("path", path).Err(err).Msg("failed to get disk usage")
	}
	return usage.Total
}

func (fs *localFileSystem) IsExist(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func (fs *localFileSystem) CreateHardLink(srcPath, destPath string, filter func(string) bool) error {
	fi, err := os.Stat(srcPath)
	if err != nil {
		return &FileSystemError{
			Code:    IsNotExistError,
			Message: fmt.Sprintf("Source path does not exist: %s, error: %v", srcPath, err),
		}
	}
	if !fi.IsDir() {
		if err = os.Link(srcPath, destPath); err != nil {
			code := otherError
			if os.IsExist(err) {
				code = isExistError
			} else if os.IsPermission(err) {
				code = permissionError
			}
			return &FileSystemError{
				Code:    code,
				Message: fmt.Sprintf("Failed to create hard link from %s to %s: %v", srcPath, destPath, err),
			}
		}
		return nil
	}

	err = filepath.Walk(srcPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return &FileSystemError{
				Code:    otherError,
				Message: fmt.Sprintf("Error accessing path %s: %v", path, err),
			}
		}

		if path == srcPath {
			if info.IsDir() {
				if err = os.MkdirAll(destPath, info.Mode()); err != nil {
					return &FileSystemError{
						Code:    otherError,
						Message: fmt.Sprintf("Failed to create destination root directory %s: %v", destPath, err),
					}
				}
			}
			return nil
		}

		relPath, err := filepath.Rel(srcPath, path)
		if err != nil {
			return &FileSystemError{
				Code:    otherError,
				Message: fmt.Sprintf("Failed to get relative path for %s: %v", path, err),
			}
		}
		destFullPath := filepath.Join(destPath, relPath)

		if info.IsDir() {
			// A filter that rejects a directory skips the whole subtree.
			if filter != nil && !filter(path) {
				return filepath.SkipDir
			}
			if err := os.MkdirAll(destFullPath, info.Mode()); err != nil {
				return &FileSystemError{
					Code:    otherError,
					Message: fmt.Sprintf("Failed to create directory %s: %v", destFullPath, err),
				}
			}
			return nil
		}
		if filter != nil && !filter(path) {
			return nil
		}

		parentDir := filepath.Dir(destFullPath)
		if err := os.MkdirAll(parentDir, 0o755); err != nil {
			return &FileSystemError{
				Code:    otherError,
				Message: fmt.Sprintf("Failed to create parent directory %s: %v", parentDir, err),
			}
		}

		if err := os.Link(path, destFullPath); err != nil {
			code := otherError
			if os.IsExist(err) {
				code = isExistError
			} else if os.IsPermission(err) {
				code = permissionError
			}
			return &FileSystemError{
				Code:    code,
				Message: fmt.Sprintf("Failed to create hard link from %s to %s: %v", path, destFullPath, err),
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	fs.SyncPath(destPath)
	return nil
}

// Write adds new data to the end of a file.
func (file *LocalFile) Write(buffer []byte) (int, error) {
	size, err := file.file.Write(buffer)
	if size > 0 {
		file.seqSynced = false
	}
	switch {
	case err == nil:
		return size, nil
	case os.IsNotExist(err):
		return size, &FileSystemError{
			Code:    IsNotExistError,
			Message: fmt.Sprintf("File is not exist, file name: %s, error message: %s", file.file.Name(), err),
		}
	case os.IsPermission(err):
		return size, &FileSystemError{
			Code:    permissionError,
			Message: fmt.Sprintf("There is not enough permission, file name: %s, error message: %s", file.file.Name(), err),
		}
	default:
		// include io.ErrShortWrite
		return size, &FileSystemError{
			Code:    writeError,
			Message: fmt.Sprintf("Write file error, file name: %s, error message: %s", file.file.Name(), err),
		}
	}
}

// Writev supports appending consecutive buffers to the end of the file.
func (file *LocalFile) Writev(iov *[][]byte) (int, error) {
	var size int
	for _, buffer := range *iov {
		wsize, err := file.file.Write(buffer)
		if wsize > 0 {
			file.seqSynced = false
		}
		switch {
		case err == nil:
			size += wsize
		case os.IsNotExist(err):
			return size, &FileSystemError{
				Code:    IsNotExistError,
				Message: fmt.Sprintf("File is not exist, file name: %s, error message: %s", file.file.Name(), err),
			}
		case os.IsPermission(err):
			return size, &FileSystemError{
				Code:    permissionError,
				Message: fmt.Sprintf("There is not enough permission, file name: %s, error message: %s", file.file.Name(), err),
			}
		default:
			// include io.ErrShortWrite
			return size, &FileSystemError{
				Code:    writeError,
				Message: fmt.Sprintf("Write file error, file name: %s, error message: %s", file.file.Name(), err),
			}
		}
	}
	return size, nil
}

// SequentialWrite supports appending consecutive buffers to the end of the file.
func (file *LocalFile) SequentialWrite() SeqWriter {
	file.seqSynced = false
	writer := generateWriter(file.file, file.ioSize)
	return &seqWriter{writer: writer, file: file.file, owner: file, fileName: file.file.Name(), skipFadvise: file.cached}
}

// SequentialRead is used to read the entire file using streaming read.
// If cached is true, fadvise will not be applied.
func (file *LocalFile) SequentialRead() SeqReader {
	// Use the cached parameter from upper layer instead of local file's cached field
	// This allows override when needed (e.g. metadata always cached)

	// Reset file position to beginning to ensure each SeqReader starts from the beginning
	// If seek fails, we'll still try to create the reader and the error will be handled when reading
	_, _ = file.file.Seek(0, 0)

	reader, pooled := generateReader(file.file, file.ioSize)
	return &seqReader{reader: reader, file: file.file, fileName: file.file.Name(), skipFadvise: file.cached, pooled: pooled}
}

// Read is used to read a specified location of file.
func (file *LocalFile) Read(offset int64, buffer []byte) (int, error) {
	rsize, err := file.file.ReadAt(buffer, offset)
	if err != nil {
		return readErrorHandle("Read operation", err, file.file.Name(), rsize)
	}

	return rsize, nil
}

// Readv is used to read contiguous regions of a file and disperse them into discontinuous buffers.
func (file *LocalFile) Readv(offset int64, iov *[][]byte) (int, error) {
	var size int
	currentOffset := offset
	for _, buffer := range *iov {
		rsize, err := file.file.ReadAt(buffer, currentOffset)
		if err != nil {
			return readErrorHandle("Readv operation", err, file.file.Name(), rsize)
		}
		size += rsize
		currentOffset += int64(rsize)
	}

	return size, nil
}

// Size is used to get the file written data's size and return an error if the file does not exist. The unit of file size is Byte.
func (file *LocalFile) Size() (int64, error) {
	fileInfo, err := os.Stat(file.file.Name())
	if err != nil {
		if os.IsNotExist(err) {
			return -1, &FileSystemError{
				Code:    IsNotExistError,
				Message: fmt.Sprintf("File is not exist, file name: %s, error message: %s", file.file.Name(), err),
			}
		} else if os.IsPermission(err) {
			return -1, &FileSystemError{
				Code:    permissionError,
				Message: fmt.Sprintf("There is not enough permission, file name: %s, error message: %s", file.file.Name(), err),
			}
		}
		return -1, &FileSystemError{
			Code:    otherError,
			Message: fmt.Sprintf("Get file size error, file name: %s, error message: %s", file.file.Name(), err),
		}
	}
	return fileInfo.Size(), nil
}

// Path returns the absolute path of the file.
func (file *LocalFile) Path() string {
	return file.file.Name()
}

// Close is used to close File.
func (file *LocalFile) Close() error {
	if file.writable && !file.seqSynced {
		if err := syncFile(file.file); err != nil {
			return err
		}
	}

	if err := file.file.Close(); err != nil {
		return &FileSystemError{
			Code:    closeError,
			Message: fmt.Sprintf("Close File error, directory name: %s, error message: %s", file.file.Name(), err),
		}
	}
	return nil
}

type seqReader struct {
	reader      *bufio.Reader
	file        *os.File
	fileName    string
	length      int64
	skipFadvise bool
	pooled      bool
}

func (i *seqReader) Read(p []byte) (int, error) {
	rsize, err := i.reader.Read(p)
	if rsize > 0 {
		if i.file != nil && !i.skipFadvise {
			applyFadviseBestEffort(i.file, i.length, int64(rsize))
		}
		i.length += int64(rsize)
	}
	if err != nil {
		return readErrorHandle("ReadStream operation", err, i.fileName, rsize)
	}

	return rsize, nil
}

func (i *seqReader) Path() string {
	return i.fileName
}

func (i *seqReader) Close() error {
	if i.reader == nil {
		return nil
	}
	if i.file != nil {
		if !i.skipFadvise {
			applyFadviseBestEffort(i.file, 0, 0)
		}
	}
	if i.pooled {
		releaseReader(i.reader)
	}
	i.reader = nil
	return nil
}

type seqWriter struct {
	writer      *bufio.Writer
	file        *os.File
	owner       *LocalFile
	fileName    string
	length      int64
	skipFadvise bool
}

func (w *seqWriter) Write(p []byte) (n int, err error) {
	n, err = w.writer.Write(p)
	if n > 0 {
		w.length += int64(n)
	}
	if err != nil {
		return n, &FileSystemError{
			Code:    writeError,
			Message: fmt.Sprintf("Write File error, directory: %s, error: %s", w.fileName, err),
		}
	}
	return n, nil
}

func (w *seqWriter) Path() string {
	return w.fileName
}

func (w *seqWriter) Close() error {
	if w.writer == nil {
		return nil
	}
	defer func() {
		releaseWriter(w.writer)
		w.writer = nil
	}()
	if err := w.writer.Flush(); err != nil {
		return &FileSystemError{
			Code:    closeError,
			Message: fmt.Sprintf("Flush File error, directory name: %s, error message: %s", w.fileName, err),
		}
	}
	if w.file == nil {
		return nil
	}
	if !w.skipFadvise {
		if syncErr := SyncAndDropCache(w.file.Fd(), 0, 0); syncErr != nil {
			return &FileSystemError{
				Code:    flushError,
				Message: fmt.Sprintf("Sync File error, directory name: %s, error message: %s", w.fileName, syncErr),
			}
		}
	} else if syncErr := w.file.Sync(); syncErr != nil {
		return &FileSystemError{
			Code:    flushError,
			Message: fmt.Sprintf("Sync File error, directory name: %s, error message: %s", w.fileName, syncErr),
		}
	}
	if w.owner != nil {
		w.owner.seqSynced = true
	}
	return nil
}

// generateReader returns a reader with a buffer that fits the file. A merge opens one reader per file of every part,
// so a full ioSize buffer for a small file would be held, and pooled afterwards, for nothing. pooled tells whether the
// reader goes back to the pool: only full-size ones do.
func generateReader(f *os.File, ioSize int) (br *bufio.Reader, pooled bool) {
	if size := readerSize(f, ioSize); size < ioSize {
		return bufio.NewReaderSize(f, size), false
	}
	if br = bufReaderPool.Get(); br == nil {
		return bufio.NewReaderSize(f, ioSize), true
	}
	br.Reset(f)
	return br, true
}

// readerSize is the file size rounded up to a page, at most ioSize. It is ioSize when the size is unknown.
func readerSize(f *os.File, ioSize int) int {
	const page = 4096
	info, err := f.Stat()
	if err != nil || info.Size() >= int64(ioSize) {
		return ioSize
	}
	return min(ioSize, max(page, int(info.Size()+page-1)/page*page))
}

func releaseReader(br *bufio.Reader) {
	br.Reset(nil)
	bufReaderPool.Put(br)
}

var bufReaderPool = pool.Register[*bufio.Reader]("fs-bufReader")

func generateWriter(f *os.File, ioSize int) *bufio.Writer {
	v := bufWriterPool.Get()
	if v == nil {
		return bufio.NewWriterSize(f, ioSize)
	}
	bw := v
	bw.Reset(f)
	return bw
}

func releaseWriter(bw *bufio.Writer) {
	bw.Reset(nil)
	bufWriterPool.Put(bw)
}

var bufWriterPool = pool.Register[*bufio.Writer]("fs-bufWriter")
