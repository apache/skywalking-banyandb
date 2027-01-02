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

package convert

import (
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

var units = map[string]int64{
	"B":   1,
	"K":   1000,
	"KB":  1000,
	"M":   1000 * 1000,
	"MB":  1000 * 1000,
	"G":   1000 * 1000 * 1000,
	"GB":  1000 * 1000 * 1000,
	"T":   1000 * 1000 * 1000 * 1000,
	"TB":  1000 * 1000 * 1000 * 1000,
	"P":   1000 * 1000 * 1000 * 1000 * 1000,
	"PB":  1000 * 1000 * 1000 * 1000 * 1000,
	"KI":  1 << 10,
	"KIB": 1 << 10,
	"MI":  1 << 20,
	"MIB": 1 << 20,
	"GI":  1 << 30,
	"GIB": 1 << 30,
	"TI":  1 << 40,
	"TIB": 1 << 40,
	"PI":  1 << 50,
	"PIB": 1 << 50,
}

// ParseSize parses a string like "1.5GB" or "1000" and returns the
// number of bytes. The following units are supported:
//
//	B, K, KB, M, MB, G, GB, T, TB, P, PB
//	KI, KIB, MI, MIB, GI, GIB, TI, TIB, PI, PIB
//
// The units are case insensitive. A whole number of units is computed exactly,
// while a fractional or exponent value is computed as a float64. It returns an
// error when the size does not fit in an int64, so the result is never negative.
func ParseSize(sizeStr string) (int64, error) {
	sep := strings.LastIndexAny(sizeStr, "01234567890. ")
	if sep == -1 {
		return -1, fmt.Errorf("invalid size: '%s'", sizeStr)
	}
	var num, sfx string
	if sizeStr[sep] != ' ' {
		num = sizeStr[:sep+1]
		sfx = sizeStr[sep+1:]
	} else {
		num = sizeStr[:sep]
		sfx = sizeStr[sep+1:]
	}
	value, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return -1, fmt.Errorf("invalid size: '%s'", sizeStr)
	}

	unit := int64(1)
	if len(sfx) > 0 {
		var ok bool
		unit, ok = units[strings.ToUpper(sfx)]
		if !ok {
			return -1, fmt.Errorf("invalid size: '%s'", sizeStr)
		}
	}
	if n, intErr := strconv.ParseInt(num, 10, 64); intErr == nil {
		// A whole number is multiplied exactly, so no digit is lost to float64.
		// n is never negative here: negative values were rejected above.
		hi, lo := bits.Mul64(uint64(n), uint64(unit))
		if hi != 0 || lo > math.MaxInt64 {
			return -1, fmt.Errorf("size is too large: '%s'", sizeStr)
		}
		return int64(lo), nil
	}
	size := value * float64(unit)
	// float64(math.MaxInt64) is 2^63, the first value that does not fit in an int64.
	if size >= float64(math.MaxInt64) {
		return -1, fmt.Errorf("size is too large: '%s'", sizeStr)
	}
	return int64(size), nil
}
