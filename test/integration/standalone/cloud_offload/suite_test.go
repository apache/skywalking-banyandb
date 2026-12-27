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

// Package cloudoffload_test verifies Subsystem 2 cloud storage offload contracts against MinIO.
package cloudoffload_test

import (
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/apache/skywalking-banyandb/test/integration/dockertesthelper"
	integration_standalone "github.com/apache/skywalking-banyandb/test/integration/standalone"
)

var suiteHarness *minioHarness

func TestCloudOffload(t *testing.T) {
	// Pin AWS SDK env vars to MinIO credentials so developer shell AWS settings cannot interfere.
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", dockertesthelper.MinioRootUser)
	t.Setenv("AWS_SECRET_ACCESS_KEY", dockertesthelper.MinioRootPassword)
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_ENDPOINT_URL", "")
	t.Setenv("AWS_ENDPOINT_URL_S3", "")

	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Cloud Offload Suite", ginkgo.Label(integration_standalone.Labels...))
}

var _ = ginkgo.BeforeSuite(func() {
	var err error
	suiteHarness, err = startMinIOHarness()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
})

var _ = ginkgo.AfterSuite(func() {
	if suiteHarness != nil {
		gomega.Expect(suiteHarness.Close()).To(gomega.Succeed())
	}
})
