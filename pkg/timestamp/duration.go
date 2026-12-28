// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package timestamp

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// ParseDuration parses a duration string.
// A duration string is a possibly signed sequence of
// decimal numbers, each with optional fraction and a unit suffix,
// such as "300ms", "-1.5h" or "2h45m".
// Valid time units are "ns", "us" (or "µs"), "ms", "s", "m", "h", "d".
// Days must be a whole number and come first, such as "1d" or "1d12h".
func ParseDuration(s string) (time.Duration, error) {
	i := strings.Index(s, "d")
	if i <= 0 {
		return time.ParseDuration(s)
	}
	orig := s
	neg := false
	if c := s[0]; c == '-' || c == '+' {
		neg = c == '-'
		s = s[1:]
		i--
	}
	days, err := strconv.Atoi(s[:i])
	if err != nil {
		return 0, err
	}
	// Accumulate the magnitude in uint64 so the negative limit
	// (math.MinInt64, one nanosecond past math.MaxInt64) stays exact.
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	const day = uint64(24 * time.Hour)
	if days < 0 || uint64(days) > limit/day {
		return 0, fmt.Errorf("invalid duration %q", orig)
	}
	total := uint64(days) * day
	if rest := s[i+1:]; rest != "" {
		if rest[0] == '-' || rest[0] == '+' {
			return 0, fmt.Errorf("invalid duration %q", orig)
		}
		restDuration, restErr := time.ParseDuration(rest)
		if restErr != nil {
			return 0, fmt.Errorf("invalid duration %q: %w", orig, restErr)
		}
		if uint64(restDuration) > limit-total {
			return 0, fmt.Errorf("invalid duration %q", orig)
		}
		total += uint64(restDuration)
	}
	if neg {
		if total == uint64(1)<<63 {
			return time.Duration(math.MinInt64), nil
		}
		return -time.Duration(total), nil
	}
	return time.Duration(total), nil
}
