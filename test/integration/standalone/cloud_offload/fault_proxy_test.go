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

package cloudoffload_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
)

type recordedRequest struct {
	Headers        http.Header
	Query          url.Values
	Method         string
	Path           string
	RawQuery       string
	RawBodyLen     int64
	DecodedBodyLen int64
	StatusCode     int
}

type faultRule func(r *http.Request) faultAction

type faultAction struct {
	beforeForward      func(r *http.Request, body []byte)
	shortCircuitBody   string
	shortCircuitStatus int
	corruptBody        bool
}

type s3FaultProxy struct {
	server   *httptest.Server
	proxy    *httputil.ReverseProxy
	rule     faultRule
	requests []recordedRequest
	mu       sync.Mutex
}

type statusCaptureWriter struct {
	http.ResponseWriter
	statusCode int
}

func (w *statusCaptureWriter) WriteHeader(code int) {
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}

func newS3FaultProxy(upstreamURL string) (*s3FaultProxy, error) {
	target, err := url.Parse(upstreamURL)
	if err != nil {
		return nil, fmt.Errorf("parse upstream URL %q: %w", upstreamURL, err)
	}

	p := &s3FaultProxy{
		proxy: httputil.NewSingleHostReverseProxy(target),
	}
	p.server = httptest.NewServer(http.HandlerFunc(p.serveHTTP))
	return p, nil
}

func (p *s3FaultProxy) URL() string {
	return p.server.URL
}

func (p *s3FaultProxy) Close() {
	p.server.Close()
}

func (p *s3FaultProxy) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rule = nil
	p.requests = nil
}

func (p *s3FaultProxy) SetRule(rule faultRule) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rule = rule
}

func (p *s3FaultProxy) Requests() []recordedRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]recordedRequest, len(p.requests))
	copy(out, p.requests)
	return out
}

func (p *s3FaultProxy) serveHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	rule := p.rule
	p.mu.Unlock()

	var action faultAction
	if rule != nil {
		action = rule(r)
	}

	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "proxy read body failed", http.StatusBadGateway)
		return
	}
	_ = r.Body.Close()

	rec := recordedRequest{
		Method:         r.Method,
		Path:           r.URL.Path,
		RawQuery:       r.URL.RawQuery,
		Query:          r.URL.Query(),
		Headers:        r.Header.Clone(),
		RawBodyLen:     int64(len(rawBody)),
		DecodedBodyLen: decodedPayloadLen(r.Header, int64(len(rawBody))),
	}

	if action.shortCircuitStatus != 0 {
		rec.StatusCode = action.shortCircuitStatus
		p.appendRequest(rec)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(action.shortCircuitStatus)
		_, _ = io.WriteString(w, action.shortCircuitBody)
		return
	}

	if action.beforeForward != nil {
		action.beforeForward(r, rawBody)
	}

	if action.corruptBody {
		corruptPayloadBytes(r.Header, rawBody)
	}

	r.Body = io.NopCloser(bytes.NewReader(rawBody))
	r.ContentLength = int64(len(rawBody))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(rawBody)), nil
	}

	cw := &statusCaptureWriter{
		ResponseWriter: w,
		statusCode:     http.StatusOK,
	}
	p.proxy.ServeHTTP(cw, r)

	rec.StatusCode = cw.statusCode
	p.appendRequest(rec)
}

func (p *s3FaultProxy) appendRequest(rec recordedRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests = append(p.requests, rec)
}

func decodedPayloadLen(h http.Header, rawLen int64) int64 {
	if raw := h.Get("X-Amz-Decoded-Content-Length"); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return parsed
		}
	}
	return rawLen
}

// corruptPayloadBytes flips a single payload byte in place while keeping aws-chunked framing valid,
// so the upstream S3 server parses the stream and rejects the upload specifically on checksum mismatch.
func corruptPayloadBytes(h http.Header, body []byte) {
	if len(body) == 0 {
		return
	}
	isAWSChunked := strings.Contains(h.Get("Content-Encoding"), "aws-chunked") ||
		strings.HasPrefix(h.Get("X-Amz-Content-Sha256"), "STREAMING-")
	if !isAWSChunked {
		body[len(body)/2] ^= 0xff
		return
	}
	// aws-chunked format: "<hex-len>[;chunk-signature=...]\r\n<payload>\r\n...0\r\n<trailers>\r\n\r\n"
	idx := bytes.Index(body, []byte("\r\n"))
	if idx >= 0 && idx+2 < len(body) {
		body[idx+2] ^= 0xff
		return
	}
	body[0] ^= 0xff
}

const minioStorageFullXML = `<?xml version="1.0" encoding="UTF-8"?>` +
	`<Error><Code>XMinioStorageFull</Code><Message>Storage backend has reached its minimum free drive threshold.</Message></Error>`

func injectQuota507Rule() faultRule {
	return func(r *http.Request) faultAction {
		if r.Method == http.MethodPut || r.Method == http.MethodPost {
			return faultAction{
				shortCircuitStatus: http.StatusInsufficientStorage,
				shortCircuitBody:   minioStorageFullXML,
			}
		}
		return faultAction{}
	}
}
