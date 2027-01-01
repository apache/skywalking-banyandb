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

package sidx

import (
	"fmt"
	"path/filepath"

	"github.com/apache/skywalking-banyandb/banyand/protector"
)

// Options contains configuration options for the Secondary Index File System (SIDX).
// Path and Memory are mandatory fields that must be provided during construction.
type Options struct {
	// Memory is the memory protector that controls resource limits.
	// It monitors memory usage and prevents OOM by applying backpressure
	// when memory consumption exceeds configured thresholds.
	// MANDATORY: Must be provided and cannot be nil.
	Memory protector.Memory

	// Path is the directory where SIDX files are stored.
	// This includes part directories, metadata files, and temporary files.
	// MANDATORY: Must be provided, non-empty, and an absolute path.
	Path string

	// AvailablePartIDs is the list of available part IDs.
	// It is used to load the snapshot and validate the part IDs.
	// MANDATORY: Must be provided and cannot be nil.
	AvailablePartIDs []uint64

	// Metrics, when set together with MetricLabels, makes the instance report
	// its writes, flushes, merges, queries and snapshot state. Optional: a nil
	// Metrics disables reporting.
	Metrics *Metrics

	// MetricLabels are the label values this instance reports under, in the
	// label order Metrics was created with.
	MetricLabels []string
}

// MergePolicy defines the strategy for merging parts in SIDX.
// It aims to choose an optimal combination that has the lowest write amplification.
type MergePolicy struct {
	// MaxParts is the maximum number of parts that can be merged in a single operation.
	// Higher values allow more aggressive merging but consume more resources.
	MaxParts int

	// MinMergeMultiplier is the minimum ratio between output size and largest input part size
	// required to proceed with a merge. This prevents merging parts with too small benefit.
	MinMergeMultiplier float64

	// MaxFanOutSize is the maximum total size of parts that can be merged together.
	// This limits the memory and disk I/O requirements of merge operations.
	MaxFanOutSize uint64
}

// NewOptions creates Options with required path and memory parameters.
// Path and Memory are mandatory and must be provided by the caller.
// Returns an error if path is empty/relative or memory is nil.
func NewOptions(path string, memory protector.Memory) (*Options, error) {
	if path == "" {
		return nil, fmt.Errorf("path must not be empty")
	}
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("path must be absolute, got: %s", path)
	}
	if memory == nil {
		return nil, fmt.Errorf("memory protector must not be nil")
	}

	return &Options{
		Path:   path,
		Memory: memory,
	}, nil
}

// NewDefaultOptions creates Options with a default path but requires memory to be set.
// This method is deprecated - use NewOptions instead for explicit configuration.
// Memory must be set using WithMemory() before using the Options.
func NewDefaultOptions() *Options {
	return &Options{
		Path:   "/tmp/sidx",
		Memory: nil, // Must be provided by caller using WithMemory()
	}
}

// Validate validates the options and returns an error if any configuration is invalid.
func (o *Options) Validate() error {
	if o.Path == "" {
		return fmt.Errorf("path must not be empty")
	}

	if !filepath.IsAbs(o.Path) {
		return fmt.Errorf("path must be absolute, got: %s", o.Path)
	}

	if o.Memory == nil {
		return fmt.Errorf("memory protector must not be nil")
	}

	return nil
}

// WithPath returns a copy of the options with the specified path.
func (o *Options) WithPath(path string) *Options {
	opts := *o
	opts.Path = path
	return &opts
}

// WithMemory returns a copy of the options with the specified memory protector.
func (o *Options) WithMemory(memory protector.Memory) *Options {
	opts := *o
	opts.Memory = memory
	return &opts
}
