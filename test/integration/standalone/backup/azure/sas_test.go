// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you
// under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package azure

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/apache/skywalking-banyandb/banyand/backup"
	remoteazure "github.com/apache/skywalking-banyandb/pkg/fs/remote/azure"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/test/integration/dockertesthelper"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

var _ = ginkgo.Describe("Azure SAS backup and restore", func() {
	ginkgo.It("uses the default account endpoint with a signed SAS", ginkgo.Serial, func() {
		oldConn, hadConn := os.LookupEnv("AZURE_STORAGE_CONNECTION_STRING")
		gomega.Expect(os.Setenv("AZURE_STORAGE_CONNECTION_STRING", "")).To(gomega.Succeed())
		defer func() {
			if hadConn {
				gomega.Expect(os.Setenv("AZURE_STORAGE_CONNECTION_STRING", oldConn)).To(gomega.Succeed())
			} else {
				gomega.Expect(os.Unsetenv("AZURE_STORAGE_CONNECTION_STRING")).To(gomega.Succeed())
			}
		}()

		const account = "devstoreaccount1"
		const host = account + ".blob.core.windows.net"
		key := strings.Split(strings.Split(dockertesthelper.AzuriteConnStr, "AccountKey=")[1], ";")[0]
		credential, err := azblob.NewSharedKeyCredential(account, key)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		query, err := (sas.AccountSignatureValues{
			ExpiryTime: time.Now().UTC().Add(time.Hour),
			Permissions: (&sas.AccountPermissions{
				Read: true, Write: true, Delete: true, List: true, Add: true, Create: true,
			}).String(),
			ResourceTypes: (&sas.AccountResourceTypes{Service: true, Container: true, Object: true}).String(),
		}).SignWithSharedKey(credential)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		token := query.Encode()

		var routed atomic.Int64
		base := http.DefaultTransport.(*http.Transport).Clone()
		base.Proxy = nil
		defer base.CloseIdleConnections()
		transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Scheme != "https" || req.URL.Host != host || req.URL.Query().Get("sig") == "" {
				return nil, fmt.Errorf("unexpected original Azure request: %s", req.URL.Redacted())
			}
			clone := req.Clone(req.Context())
			u := *req.URL
			u.Scheme = "http"
			u.Host = dockertesthelper.AzuriteEndpoint
			u.Path = "/" + account + u.Path
			u.RawPath = ""
			clone.URL = &u
			clone.Host = u.Host
			routed.Add(1)
			return base.RoundTrip(clone)
		})

		prefix := strings.TrimPrefix(testVars.DestDir+"-sas", "/")
		fsConfig := &config.FsConfig{Azure: &config.AzureConfig{
			AzureAccountName: account,
			AzureSASToken:    token,
			Container:        dockertesthelper.AzuriteContainer,
			Transport:        transport,
		}}
		fs, err := remoteazure.NewFS(prefix, fsConfig)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		defer fs.Close()
		gomega.Expect(routed.Load()).To(gomega.BeNumerically(">", 0))

		bad, err := url.ParseQuery(token)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		bad.Set("sig", "invalid")
		_, err = remoteazure.NewFS(prefix, &config.FsConfig{Azure: &config.AzureConfig{
			AzureAccountName: account,
			AzureSASToken:    bad.Encode(),
			Container:        dockertesthelper.AzuriteContainer,
			Transport:        transport,
		}})
		var responseErr *azcore.ResponseError
		gomega.Expect(errors.As(err, &responseErr)).To(gomega.BeTrue())
		gomega.Expect(responseErr.StatusCode).To(gomega.Equal(http.StatusForbidden))

		control, err := remoteazure.NewFS(prefix, &config.FsConfig{Azure: &config.AzureConfig{
			AzureAccountName: account,
			AzureSASToken:    token,
			AzureEndpoint:    "http://" + dockertesthelper.AzuriteEndpoint + "/" + account,
			Container:        dockertesthelper.AzuriteContainer,
		}})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(control.Close()).To(gomega.Succeed())

		dest := "azure:///" + dockertesthelper.AzuriteContainer + "/" + prefix
		args := []string{"--azure-account-name", account, "--azure-sas-token", token}
		backupCmd := backup.NewBackupCommandWithAzureTransport(transport)
		backupCmd.SetArgs(append([]string{
			"--grpc-addr", testVars.Connection.Target(),
			"--stream-root-path", testVars.Dir,
			"--measure-root-path", testVars.Dir,
			"--property-root-path", testVars.Dir,
			"--trace-root-path", testVars.Dir,
			"--schema-root-path", testVars.Dir,
			"--dest", dest,
			"--time-style", "daily",
		}, args...))
		gomega.Expect(backupCmd.Execute()).To(gomega.Succeed())

		entries, err := fs.List(context.Background(), "")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		var date string
		for _, entry := range entries {
			part := strings.SplitN(entry, "/", 2)[0]
			if len(part) == len("2006-01-02") && strings.Count(part, "-") == 2 {
				date = part
				break
			}
		}
		gomega.Expect(date).NotTo(gomega.BeEmpty())

		list := backup.NewRestoreCommandWithAzureTransport(transport)
		listOut := &bytes.Buffer{}
		list.SetOut(listOut)
		list.SetArgs(append([]string{"timedir", "list", "--dest", dest}, args...))
		gomega.Expect(list.Execute()).To(gomega.Succeed())
		gomega.Expect(strings.Split(listOut.String(), "\n")).To(gomega.ContainElement(date))

		restoreRoot, err := os.MkdirTemp("", "sas-restore-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		defer os.RemoveAll(restoreRoot)
		create := backup.NewTimeDirCommand()
		create.SetArgs([]string{"create", "--property-root", restoreRoot, "--catalog", "property", date})
		gomega.Expect(create.Execute()).To(gomega.Succeed())
		restore := backup.NewRestoreCommandWithAzureTransport(transport)
		restore.SetArgs(append([]string{
			"run", "--source", dest,
			"--property-root-path", restoreRoot,
			"--stream-root-path=", "--measure-root-path=", "--trace-root-path=", "--schema-root-path=",
		}, args...))
		gomega.Expect(restore.Execute()).To(gomega.Succeed())

		files, err := fs.List(context.Background(), date+"/property/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(files).NotTo(gomega.BeEmpty())
		for _, name := range files {
			reader, readErr := fs.Download(context.Background(), name)
			gomega.Expect(readErr).NotTo(gomega.HaveOccurred())
			want, readErr := io.ReadAll(reader)
			gomega.Expect(readErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(reader.Close()).To(gomega.Succeed())
			rel := strings.TrimPrefix(name, date+"/property/")
			got, readErr := os.ReadFile(filepath.Join(restoreRoot, "property", "data", rel))
			gomega.Expect(readErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(got).To(gomega.Equal(want), name)
		}
		gomega.Expect(routed.Load()).To(gomega.BeNumerically(">", 3))
	})
})
