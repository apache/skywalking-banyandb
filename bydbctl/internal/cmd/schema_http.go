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

package cmd

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/spf13/viper"
	stpb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/schemadiff"
	"github.com/apache/skywalking-banyandb/pkg/transfer/exitcode"
)

type schemaHTTP struct {
	client        *http.Client
	address       string
	authorization string
	totalBytes    int
}

func newSchemaHTTP() (*schemaHTTP, error) {
	address := strings.TrimRight(viper.GetString("addr"), "/")
	parsed, err := url.Parse(address)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return nil, fmt.Errorf("--addr must be an HTTP or HTTPS endpoint without credentials, query or fragment")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if enableTLS {
		transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: insecure} // #nosec G402 -- explicit CLI option.
		if cert != "" {
			certificate, readErr := os.ReadFile(cert)
			if readErr != nil {
				return nil, readErr
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(certificate) {
				return nil, fmt.Errorf("invalid TLS certificate")
			}
			transport.TLSClientConfig.RootCAs = pool
		}
	}
	client := &http.Client{
		Transport: transport, Timeout: 30 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &schemaHTTP{client: client, address: address, authorization: getAuthHeader()}, nil
}

func collectStableSchema(ctx context.Context, desired *schemadiff.Schemas) (*schemadiff.Schemas, error) {
	client, err := newSchemaHTTP()
	if err != nil {
		return nil, exitcode.Exit(exitcode.ExitUsage, "%w", err)
	}
	defer client.client.CloseIdleConnections()
	groups := schemaScope(desired)
	before, err := client.collect(ctx, groups)
	if err != nil {
		return nil, err
	}
	after, err := client.collect(ctx, groups)
	if err != nil {
		return nil, err
	}
	left, right := before.All(), after.All()
	if len(left) != len(right) {
		return nil, fmt.Errorf("schema changed between collections; retry while schema installers are serialized")
	}
	for id, message := range left {
		if !proto.Equal(message, right[id]) {
			return nil, fmt.Errorf("schema changed between collections at %s/%s/%s", id.Kind, id.Group, id.Name)
		}
	}
	return after, nil
}

func schemaScope(schemas *schemadiff.Schemas) []string {
	groups := map[string]bool{}
	for id := range schemas.All() {
		groups[id.Group] = true
	}
	result := make([]string, 0, len(groups))
	for group := range groups {
		result = append(result, group)
	}
	slices.Sort(result)
	return result
}

func (client *schemaHTTP) collect(ctx context.Context, groups []string) (*schemadiff.Schemas, error) {
	loader := newSchemaLoader()
	client.totalBytes = 0
	for _, group := range groups {
		response := &databasev1.GroupRegistryServiceGetResponse{}
		present, err := client.get(ctx, "/api/v1/group/schema/"+url.PathEscape(group), response, true)
		if err != nil {
			return nil, err
		}
		if !present {
			continue
		}
		if response.Group == nil {
			return nil, fmt.Errorf("group %s response is missing its group", group)
		}
		if err = loader.add("group", response.Group, group); err != nil {
			return nil, err
		}
		resources, resourceErr := schemaLists(response.Group.Catalog)
		if resourceErr != nil {
			return nil, resourceErr
		}
		for _, resource := range resources {
			_, err = client.get(ctx, resource.path+url.PathEscape(group), resource.response, false)
			if err != nil {
				return nil, err
			}
			reflected := resource.response.ProtoReflect()
			fields := reflected.Descriptor().Fields()
			// These registry List APIs have exactly one repeated field and no pagination token.
			// Strict decoding rejects future pagination/truncation fields rather than silently omitting pages.
			if fields.Len() != 1 || !fields.Get(0).IsList() {
				return nil, fmt.Errorf("unsupported list response for %s", resource.kind)
			}
			list := reflected.Get(fields.Get(0)).List()
			for i := 0; i < list.Len(); i++ {
				if err = loader.add(resource.kind, list.Get(i).Message().Interface(), group); err != nil {
					return nil, err
				}
			}
		}
	}
	return &loader.schemas, nil
}

type schemaList struct {
	response proto.Message
	kind     string
	path     string
}

func schemaLists(catalog commonv1.Catalog) ([]schemaList, error) {
	var lists []schemaList
	switch catalog {
	case commonv1.Catalog_CATALOG_STREAM:
		lists = append(lists, schemaList{&databasev1.StreamRegistryServiceListResponse{}, "stream", "/api/v1/stream/schema/lists/"})
	case commonv1.Catalog_CATALOG_MEASURE:
		lists = append(lists, schemaList{&databasev1.MeasureRegistryServiceListResponse{}, "measure", "/api/v1/measure/schema/lists/"},
			schemaList{&databasev1.TopNAggregationRegistryServiceListResponse{}, "topn", "/api/v1/topn-agg/schema/lists/"})
	case commonv1.Catalog_CATALOG_TRACE:
		lists = append(lists, schemaList{&databasev1.TraceRegistryServiceListResponse{}, "trace", "/api/v1/trace/schema/lists/"})
	case commonv1.Catalog_CATALOG_PROPERTY:
		return []schemaList{{&databasev1.PropertyRegistryServiceListResponse{}, "property", "/api/v1/property/schema/lists/"}}, nil
	default:
		return nil, fmt.Errorf("unsupported catalog %s", catalog)
	}
	return append(lists, schemaList{&databasev1.IndexRuleRegistryServiceListResponse{}, "indexRule", "/api/v1/index-rule/schema/lists/"},
		schemaList{&databasev1.IndexRuleBindingRegistryServiceListResponse{}, "indexRuleBinding", "/api/v1/index-rule-binding/schema/lists/"}), nil
}

func (client *schemaHTTP) get(ctx context.Context, path string, message proto.Message, allowMissing bool) (bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, client.address+path, nil)
	if err != nil {
		return false, err
	}
	request.Header.Set("Accept", "application/json")
	if client.authorization != "" {
		request.Header.Set("Authorization", client.authorization)
	}
	response, err := client.client.Do(request)
	if err != nil {
		return false, exitcode.Exit(exitcode.ExitPreflight, "GET %s: %w", path, err)
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound && allowMissing {
		body, readErr := io.ReadAll(io.LimitReader(response.Body, schemaMaxFileBytes+1))
		if readErr != nil {
			return false, readErr
		}
		client.totalBytes += len(body)
		if client.totalBytes > schemaMaxTotalBytes {
			return false, fmt.Errorf("schema collection exceeds %d bytes", schemaMaxTotalBytes)
		}
		missing := &stpb.Status{}
		if len(body) > schemaMaxFileBytes || protojson.Unmarshal(body, missing) != nil || missing.Code != 5 {
			return false, fmt.Errorf("GET %s: unrecognized not-found response; cannot establish group absence", path)
		}
		return false, nil
	}
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return false, exitcode.Exit(exitcode.ExitPreflight, "GET %s: credentials refused (HTTP %d)", path, response.StatusCode)
	}
	if response.StatusCode != http.StatusOK {
		return false, fmt.Errorf("GET %s: incomplete collection (HTTP %d)", path, response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, schemaMaxTotalBytes+1))
	if err != nil {
		return false, err
	}
	client.totalBytes += len(body)
	if client.totalBytes > schemaMaxTotalBytes {
		return false, fmt.Errorf("schema collection exceeds %d bytes", schemaMaxTotalBytes)
	}
	if err = protojson.Unmarshal(body, message); err != nil {
		return false, fmt.Errorf("GET %s: %w", path, err)
	}
	if err = schemadiff.ValidateKnown(message); err != nil {
		return false, fmt.Errorf("GET %s: %w", path, err)
	}
	return true, nil
}
