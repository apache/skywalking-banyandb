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

package azure

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote/checksum"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
)

func TestSASEndpoint(t *testing.T) {
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "")

	t.Run("account name", func(t *testing.T) {
		client, err := buildClient(&config.FsConfig{Azure: &config.AzureConfig{
			AzureAccountName: "myaccount",
			AzureSASToken:    "?sig=test",
		}})
		require.NoError(t, err)
		require.Equal(t, "https://myaccount.blob.core.windows.net/?sig=test", client.URL())
	})

	t.Run("explicit endpoint", func(t *testing.T) {
		client, err := buildClient(&config.FsConfig{Azure: &config.AzureConfig{
			AzureAccountName: "myaccount",
			AzureEndpoint:    "https://example.com/storage?existing=value",
			AzureSASToken:    "sig=test",
		}})
		require.NoError(t, err)
		require.Equal(t, "https://example.com/storage?existing=value&sig=test", client.URL())
	})

	t.Run("missing account and endpoint", func(t *testing.T) {
		_, err := NewFS("mycontainer/backups", &config.FsConfig{Azure: &config.AzureConfig{
			AzureSASToken: "sig=test",
		}})
		require.ErrorContains(t, err, "account name or endpoint")
	})
}

// unreachableError keeps the SDK from retrying.
type unreachableError struct{}

func (unreachableError) Error() string { return "no such host" }
func (unreachableError) NonRetriable() {}

type unreachableTransport struct{}

func (unreachableTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, unreachableError{}
}

func TestErrorsDoNotContainSASToken(t *testing.T) {
	const query = "sv=2024-01-01&sig=topsecret"
	configs := map[string]struct{ connectionString, token string }{
		"token":             {token: query},
		"connection string": {connectionString: "BlobEndpoint=https://myaccount.blob.core.windows.net/;SharedAccessSignature=" + query},
	}
	for name, c := range configs {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AZURE_STORAGE_CONNECTION_STRING", c.connectionString)
			cfg := &config.FsConfig{Azure: &config.AzureConfig{
				AzureAccountName: "myaccount",
				AzureSASToken:    c.token,
				Transport:        unreachableTransport{},
			}}
			client, err := buildClient(cfg)
			require.NoError(t, err)
			require.Contains(t, client.URL(), "topsecret")
			verifier, err := checksum.DefaultSHA256Verifier()
			require.NoError(t, err)
			fs := &blobFS{client: client, container: "mycontainer", verifier: verifier}

			_, createErr := NewFS("mycontainer/backups", cfg)
			_, downloadErr := fs.Download(t.Context(), "file")
			_, listErr := fs.List(t.Context(), "")
			for operation, err := range map[string]error{
				"create container": createErr,
				"upload":           fs.Upload(t.Context(), "file", strings.NewReader("data")),
				"download":         downloadErr,
				"list":             listErr,
				"delete":           fs.Delete(t.Context(), "file"),
			} {
				require.ErrorIs(t, err, unreachableError{}, operation)
				require.ErrorContains(t, err, "https://myaccount.blob.core.windows.net/mycontainer", operation)
				require.NotContains(t, err.Error(), "topsecret", operation)
			}
		})
	}

	t.Run("token with a line break", func(t *testing.T) {
		t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "")
		_, err := NewFS("mycontainer/backups", &config.FsConfig{Azure: &config.AzureConfig{
			AzureAccountName: "myaccount",
			AzureSASToken:    query + "\n",
			Transport:        unreachableTransport{},
		}})
		require.ErrorContains(t, err, "invalid Azure endpoint or SAS token")
		require.NotContains(t, err.Error(), "topsecret")
	})
}
