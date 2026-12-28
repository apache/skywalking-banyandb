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

// Package rca collects the evidence of `bydbctl rca collect` into an export folder.
package rca

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

// maxReplyBytes bounds the reply of one pod, and with it the memory of a run.
const maxReplyBytes = 32 << 20

// errReplyTooBig is a reply body over its limit.
var errReplyTooBig = errors.New("the reply is too big")

// errAmbiguous is a reply with the series of more than one agent.
var errAmbiguous = errors.New("more than one agent has this pod name")

// series is what the samples of one metric series share. labels is JSON with sorted keys.
type series struct {
	name, labels, agentID string
}

// sample is one value; series is its index in reply.series.
type sample struct {
	unixNano int64
	value    float64
	series   int
}

// reply is what a pod returned for the window, in time order.
type reply struct {
	series  []series
	samples []sample
}

// readReply decodes the /metrics-windows reply for pod sample by sample and keeps what is in
// [start, end). An empty body is malformed: the proxy sends it with a 200 when encoding fails.
func readReply(body io.Reader, limit int64, pod string, start, end time.Time) (*reply, error) {
	limited := &io.LimitedReader{R: body, N: limit + 1}
	r := &reply{}
	err := r.decode(json.NewDecoder(limited), pod, start, end)
	if limited.N <= 0 {
		return nil, errReplyTooBig
	}
	if err != nil {
		return nil, err
	}
	r.sort()
	return r, nil
}

func (r *reply) decode(dec *json.Decoder, pod string, start, end time.Time) error {
	if err := expect(dec, '['); err != nil {
		return err
	}
	var agentID string
	for first := true; dec.More(); first = false {
		s, err := r.decodeSeries(dec, pod, start, end)
		if err != nil {
			return err
		}
		if !first && s.agentID != agentID {
			return errAmbiguous
		}
		agentID = s.agentID
	}
	if err := expect(dec, ']'); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the reply")
	}
	return nil
}

// decodeSeries reads one series and keeps it if it has a sample in the window.
func (r *reply) decodeSeries(dec *json.Decoder, pod string, start, end time.Time) (series, error) {
	var s series
	var podName string
	if err := expect(dec, '{'); err != nil {
		return s, err
	}
	kept := len(r.samples)
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return s, err
		}
		switch key {
		case "name":
			err = dec.Decode(&s.name)
		case "agent_id":
			err = dec.Decode(&s.agentID)
		case "pod_name":
			err = dec.Decode(&podName)
		case "labels":
			labels := map[string]string{}
			if err = dec.Decode(&labels); err == nil {
				var text strings.Builder
				enc := json.NewEncoder(&text)
				enc.SetEscapeHTML(false) // it would make them up to six times as long
				err = enc.Encode(labels)
				s.labels = strings.TrimSuffix(text.String(), "\n")
			}
		case "data":
			err = r.decodeSamples(dec, start, end)
		default:
			err = dec.Decode(&json.RawMessage{})
		}
		if err != nil {
			return s, err
		}
	}
	if err := expect(dec, '}'); err != nil {
		return s, err
	}
	if s.name == "" || podName != pod {
		return s, fmt.Errorf("series %q of pod %q", s.name, podName)
	}
	if len(r.samples) > kept {
		r.series = append(r.series, s)
	}
	return s, nil
}

func (r *reply) decodeSamples(dec *json.Decoder, start, end time.Time) error {
	if err := expect(dec, '['); err != nil {
		return err
	}
	for dec.More() {
		var in struct {
			Timestamp *time.Time `json:"timestamp"`
			Value     *float64   `json:"value"`
		}
		if err := dec.Decode(&in); err != nil {
			return err
		}
		if in.Timestamp == nil || in.Value == nil {
			return errors.New("a sample without a time or a value")
		}
		if in.Timestamp.Before(start) || !in.Timestamp.Before(end) {
			continue
		}
		r.samples = append(r.samples, sample{unixNano: in.Timestamp.UnixNano(), value: *in.Value, series: len(r.series)})
	}
	return expect(dec, ']')
}

// sort orders the samples by time, then by series, as the proxy returns the series in any order.
func (r *reply) sort() {
	// Rank the series first: comparing long labels for every sample could take minutes.
	order := make([]int, len(r.series))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		x, y := r.series[a], r.series[b]
		return cmp.Or(cmp.Compare(x.name, y.name), cmp.Compare(x.labels, y.labels))
	})
	rank := make([]int, len(order))
	for i, s := range order {
		rank[s] = i
	}
	slices.SortStableFunc(r.samples, func(a, b sample) int {
		return cmp.Or(cmp.Compare(a.unixNano, b.unixNano), cmp.Compare(rank[a.series], rank[b.series]))
	})
}

func expect(dec *json.Decoder, want json.Delim) error {
	got, err := dec.Token()
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("want %v, got %T", want, got)
	}
	return nil
}
