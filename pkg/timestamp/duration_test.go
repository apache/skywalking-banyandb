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
	"math"
	"testing"
	"time"
)

func TestParseDuration(t *testing.T) {
	tests := []struct {
		name    string
		arg     string
		want    time.Duration
		wantErr bool
	}{
		{
			name: "one day",
			arg:  "1d",
			want: time.Hour * 24,
		},
		{
			name: "negative one day",
			arg:  "-1d",
			want: -time.Hour * 24,
		},
		{
			name: "5 hours",
			arg:  "5h",
			want: time.Hour * 5,
		},
		{
			name: "one day and 12 hours",
			arg:  "1d12h",
			want: time.Hour * 36,
		},
		{
			name: "negative one day and 12 hours",
			arg:  "-1d12h",
			want: -time.Hour * 36,
		},
		{
			name: "two days and 30 minutes",
			arg:  "2d30m",
			want: time.Hour*48 + time.Minute*30,
		},
		{
			name:    "unknown unit after day",
			arg:     "1day",
			wantErr: true,
		},
		{
			name:    "day repeated",
			arg:     "1d1d",
			wantErr: true,
		},
		{
			name:    "sign after day",
			arg:     "1d-2h",
			wantErr: true,
		},
		{
			name:    "fractional day",
			arg:     "1.5d",
			wantErr: true,
		},
		{
			name: "largest whole days",
			arg:  "106751d",
			want: time.Hour * 24 * 106751,
		},
		{
			name: "negative largest whole days",
			arg:  "-106751d",
			want: -time.Hour * 24 * 106751,
		},
		{
			name: "exact max duration",
			arg:  "106751d23h47m16s854775807ns",
			want: time.Duration(math.MaxInt64),
		},
		{
			name: "exact min duration",
			arg:  "-106751d23h47m16s854775808ns",
			want: time.Duration(math.MinInt64),
		},
		{
			name:    "one nanosecond beyond max",
			arg:     "106751d23h47m16s854775808ns",
			wantErr: true,
		},
		{
			name:    "one nanosecond beyond min",
			arg:     "-106751d23h47m16s854775809ns",
			wantErr: true,
		},
		{
			name:    "rest addition overflow",
			arg:     "106751d24h",
			wantErr: true,
		},
		{
			name:    "days overflow reported",
			arg:     "106752d",
			wantErr: true,
		},
		{
			name:    "days overflow wraps negative",
			arg:     "200000d",
			wantErr: true,
		},
		{
			name:    "days overflow wraps small positive",
			arg:     "213504d",
			wantErr: true,
		},
		{
			name:    "negative days overflow flips positive",
			arg:     "-200000d",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseDuration(tt.arg)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseDuration() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("ParseDuration() = %v, want %v", got, tt.want)
			}
		})
	}
}
