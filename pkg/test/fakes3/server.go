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

// Package fakes3 provides an in-memory S3 and STS server for tests.
package fakes3

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
)

// Server provides a fake S3 and STS endpoint.
type Server struct {
	*httptest.Server
	objects map[string][]byte
	errors  map[string]string
	// OnSTS observes an STS request before the response is sent.
	OnSTS   func(*http.Request)
	methods []string
	mu      sync.Mutex
}

// New starts a fake server with optional bucket error codes.
func New(bucketErrors map[string]string) *Server {
	s := &Server{objects: make(map[string][]byte), errors: bucketErrors}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	return s
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		if s.OnSTS != nil {
			s.OnSTS(r)
		}
		w.Header().Set("Content-Type", "text/xml")
		_, _ = io.WriteString(w, `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">`+
			`<AssumeRoleResult><Credentials><AccessKeyId>ASIA-ASSUMED-KEY</AccessKeyId>`+
			`<SecretAccessKey>assumed-secret</SecretAccessKey><SessionToken>assumed-token</SessionToken>`+
			`<Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`)
		return
	}
	bucket := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 2)[0]
	if code := s.errors[bucket]; code != "" {
		w.Header().Set("Content-Type", "application/xml")
		status := http.StatusForbidden
		if code == "NoSuchBucket" {
			status = http.StatusNotFound
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, "<Error><Code>"+code+"</Code><Message>"+code+"</Message></Error>")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.methods = append(s.methods, r.Method)
	switch r.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		s.objects[r.URL.Path] = body
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		data, ok := s.objects[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(data)
	case http.MethodDelete:
		delete(s.objects, r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// Snapshot returns the request methods and remaining object count.
func (s *Server) Snapshot() ([]string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.methods...), len(s.objects)
}

// SetEnv configures AWS credentials and the STS endpoint using a test's Setenv method.
func (s *Server) SetEnv(setenv func(string, string)) {
	for k, v := range map[string]string{
		"AWS_REGION":                "us-east-1",
		"AWS_EC2_METADATA_DISABLED": "true",
		"AWS_ACCESS_KEY_ID":         "test-ak",
		"AWS_SECRET_ACCESS_KEY":     "test-sk",
		"AWS_ENDPOINT_URL_STS":      s.URL,
	} {
		setenv(k, v)
	}
}
