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
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/rs/zerolog"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const (
	mib                  = 1024 * 1024
	expectedPartSize     = 8 * mib
	multipartThreshold   = 16 * mib
	smallPayloadSize     = 256 * 1024
	largePayloadTailSize = 128 * 1024
	largePayloadSize     = multipartThreshold + largePayloadTailSize
)

var prefixSeq atomic.Uint64

func nextTestPrefix(tag string) string {
	return fmt.Sprintf("i0-%s-%d", tag, prefixSeq.Add(1))
}

func deterministicPayload(size int, seed byte) []byte {
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte((i*31 + int(seed)*17 + (i >> 8)) & 0xff)
	}
	return buf
}

func crc32cBase64(data []byte) string {
	sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], sum)
	return base64.StdEncoding.EncodeToString(raw[:])
}

func compositeCRC32CBase64(parts ...[]byte) string {
	table := crc32.MakeTable(crc32.Castagnoli)
	concat := make([]byte, 0, len(parts)*4)
	for _, part := range parts {
		var raw [4]byte
		binary.BigEndian.PutUint32(raw[:], crc32.Checksum(part, table))
		concat = append(concat, raw[:]...)
	}
	return fmt.Sprintf("%s-%d", crc32cBase64(concat), len(parts))
}

func isChecksumMismatchErr(err error) bool {
	if err == nil {
		return false
	}
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.ErrorCode() {
	case "BadDigest", "InvalidDigest", "XAmzContentSHA256Mismatch":
		return true
	default:
		return false
	}
}

func isCompleteMultipartRejectionErr(err error) bool {
	if err == nil {
		return false
	}
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.ErrorCode() {
	case "InvalidPart", "BadDigest", "InvalidDigest":
		return true
	default:
		return false
	}
}

func isNotFoundErr(err error) bool {
	var respErr *smithyhttp.ResponseError
	return errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound
}

type capturedLogRecord struct {
	fields map[string]any
	module string
	level  zerolog.Level
}

type capturedLogSink struct {
	records []capturedLogRecord
	mu      sync.Mutex
}

func (s *capturedLogSink) Admit(level zerolog.Level, module string, line []byte) {
	var fields map[string]any
	_ = json.Unmarshal(line, &fields)
	s.mu.Lock()
	s.records = append(s.records, capturedLogRecord{module: module, level: level, fields: fields})
	s.mu.Unlock()
}

func (s *capturedLogSink) matching(module string) []capturedLogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []capturedLogRecord
	for _, r := range s.records {
		if r.module == module {
			out = append(out, r)
		}
	}
	return out
}

func countMultipartLifecycle(reqs []recordedRequest) (completeCount, abortCount int) {
	for _, req := range reqs {
		if !req.Query.Has("uploadId") {
			continue
		}
		if req.Method == http.MethodPost {
			completeCount++
		}
		if req.Method == http.MethodDelete {
			abortCount++
		}
	}
	return completeCount, abortCount
}

var _ = ginkgo.Describe("I-0 Cloud Storage Transport & Semantics", func() {
	var (
		ctx      context.Context
		basePath string
		fs       remote.FS
		directFS remote.FS
	)

	ginkgo.BeforeEach(func() {
		ctx = context.Background()
		suiteHarness.proxy.Reset()
		basePath = nextTestPrefix("storage")

		var err error
		fs, err = suiteHarness.newProxiedFS(ctx, basePath)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		directFS, err = suiteHarness.newDirectFS(ctx, basePath)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	})

	ginkgo.It("uploads payloads below 16 MiB via single PutObject and verifies Stat size + CRC32C", func() {
		payload := deterministicPayload(smallPayloadSize, 1)
		wantCRC := crc32cBase64(payload)

		const key = "segments/seg-0001/meta.bin"
		gomega.Expect(fs.Upload(ctx, key, bytes.NewReader(payload))).To(gomega.Succeed())

		reqs := suiteHarness.proxy.Requests()
		var putCount int
		for _, req := range reqs {
			gomega.Expect(req.Query.Has("uploads")).To(gomega.BeFalse(), "small payload must not initiate multipart upload")
			gomega.Expect(req.Query.Has("uploadId")).To(gomega.BeFalse(), "small payload must not use uploadId")
			if req.Method == http.MethodPut {
				putCount++
				gomega.Expect(req.DecodedBodyLen).To(gomega.Equal(int64(len(payload))))
				gomega.Expect(req.Headers.Get("X-Amz-Checksum-Crc32c")).To(gomega.Equal(wantCRC))
			}
		}
		gomega.Expect(putCount).To(gomega.Equal(1))

		statFS, ok := fs.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue(), "S3 FS must implement remote.StatFS")

		info, err := statFS.Stat(ctx, key)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(info.Size).To(gomega.Equal(int64(len(payload))))
		gomega.Expect(info.PartSize).To(gomega.Equal(int64(0)))
		gomega.Expect(info.ETag).NotTo(gomega.BeEmpty())
		gomega.Expect(info.ChecksumCRC32C).To(gomega.Equal(wantCRC))

		rc, err := directFS.Download(ctx, key)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		got, err := readAllAndClose(rc)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(got).To(gomega.Equal(payload))
	})

	ginkgo.It("uploads payloads at or above 16 MiB via 8 MiB multipart chunks and verifies Stat PartSize and composite CRC32C", func() {
		payload := deterministicPayload(largePayloadSize, 2)
		wantSHA := sha256.Sum256(payload)

		const key = "segments/seg-0002/primary.bin"
		gomega.Expect(fs.Upload(ctx, key, bytes.NewReader(payload))).To(gomega.Succeed())

		reqs := suiteHarness.proxy.Requests()
		var (
			createMPUCount   int
			completeMPUCount int
			partLengths      = make(map[string]int64)
			partCRCs         = make(map[string]string)
		)
		for _, req := range reqs {
			switch {
			case req.Method == http.MethodPost && req.Query.Has("uploads"):
				createMPUCount++
			case req.Method == http.MethodPut && req.Query.Has("uploadId") && req.Query.Has("partNumber"):
				partNum := req.Query.Get("partNumber")
				partLengths[partNum] = req.DecodedBodyLen
				partCRCs[partNum] = req.Headers.Get("X-Amz-Checksum-Crc32c")
			case req.Method == http.MethodPost && req.Query.Has("uploadId"):
				completeMPUCount++
			}
		}

		part1 := payload[:expectedPartSize]
		part2 := payload[expectedPartSize : 2*expectedPartSize]
		part3 := payload[2*expectedPartSize:]
		wantCompositeCRC := compositeCRC32CBase64(part1, part2, part3)

		gomega.Expect(createMPUCount).To(gomega.Equal(1))
		gomega.Expect(completeMPUCount).To(gomega.Equal(1))
		gomega.Expect(partLengths).To(gomega.Equal(map[string]int64{
			"1": expectedPartSize,
			"2": expectedPartSize,
			"3": largePayloadTailSize,
		}))
		gomega.Expect(partCRCs).To(gomega.Equal(map[string]string{
			"1": crc32cBase64(part1),
			"2": crc32cBase64(part2),
			"3": crc32cBase64(part3),
		}))

		statFS, ok := fs.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue(), "S3 FS must implement remote.StatFS")

		info, err := statFS.Stat(ctx, key)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(info.Size).To(gomega.Equal(int64(len(payload))))
		gomega.Expect(info.PartSize).To(gomega.Equal(int64(expectedPartSize)))
		gomega.Expect(info.ETag).NotTo(gomega.BeEmpty())
		gomega.Expect(info.ChecksumCRC32C).To(gomega.Equal(wantCompositeCRC))
		gomega.Expect(info.ChecksumCRC32C).NotTo(gomega.Equal(crc32cBase64(payload)),
			"multipart Stat returns composite CRC32C rather than whole-file CRC32C")
		ginkgo.GinkgoWriter.Printf("MinIO multipart Stat observed: Size=%d PartSize=%d ETag=%s ChecksumCRC32C=%q\n",
			info.Size, info.PartSize, info.ETag, info.ChecksumCRC32C)

		rc, err := directFS.Download(ctx, key)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		got, err := readAllAndClose(rc)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(sha256.Sum256(got)).To(gomega.Equal(wantSHA))
	})

	ginkgo.It("rejects proxy-corrupted single PutObject bytes with checksum mismatch", func() {
		payload := deterministicPayload(smallPayloadSize, 3)
		suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
			if r.Method == http.MethodPut {
				return faultAction{corruptBody: true}
			}
			return faultAction{}
		})

		const key = "segments/seg-0003/corrupt-small.bin"
		err := fs.Upload(ctx, key, bytes.NewReader(payload))
		gomega.Expect(err).To(gomega.HaveOccurred())
		gomega.Expect(isChecksumMismatchErr(err)).To(gomega.BeTrue(), "unexpected error on corrupted PutObject: %v", err)
		ginkgo.GinkgoWriter.Printf("MinIO corrupted PutObject error: %v\n", err)

		_, statErr := directFS.(remote.StatFS).Stat(ctx, key)
		gomega.Expect(isNotFoundErr(statErr)).To(gomega.BeTrue(), "corrupted upload must not persist object in MinIO, got statErr=%v", statErr)
	})

	ginkgo.It("rejects proxy-corrupted multipart UploadPart bytes with checksum mismatch", func() {
		payload := deterministicPayload(largePayloadSize, 4)
		suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
			if r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "2" {
				return faultAction{corruptBody: true}
			}
			return faultAction{}
		})

		const key = "segments/seg-0004/corrupt-multipart.bin"
		err := fs.Upload(ctx, key, bytes.NewReader(payload))
		gomega.Expect(err).To(gomega.HaveOccurred())
		gomega.Expect(isChecksumMismatchErr(err)).To(gomega.BeTrue(), "unexpected error on corrupted UploadPart: %v", err)
		ginkgo.GinkgoWriter.Printf("MinIO corrupted UploadPart error: %v\n", err)

		completeCount, abortCount := countMultipartLifecycle(suiteHarness.proxy.Requests())
		gomega.Expect(completeCount).To(gomega.Equal(0), "corrupted UploadPart must never invoke CompleteMultipartUpload")
		gomega.Expect(abortCount).To(gomega.BeNumerically(">=", 1), "corrupted UploadPart must invoke AbortMultipartUpload")

		_, statErr := directFS.(remote.StatFS).Stat(ctx, key)
		gomega.Expect(isNotFoundErr(statErr)).To(gomega.BeTrue(), "corrupted multipart upload must not commit object in MinIO, got statErr=%v", statErr)
	})

	ginkgo.It("rejects tampered CompleteMultipartUpload assembly, aborts the upload, and commits no object", func() {
		payload := deterministicPayload(largePayloadSize, 5)
		suiteHarness.proxy.SetRule(tamperCompleteMultipartPartRule(2))

		const key = "segments/seg-0006/corrupt-complete.bin"
		err := fs.Upload(ctx, key, bytes.NewReader(payload))
		gomega.Expect(err).To(gomega.HaveOccurred())
		gomega.Expect(isCompleteMultipartRejectionErr(err)).To(gomega.BeTrue(),
			"unexpected error on tampered CompleteMultipartUpload: %v", err)
		ginkgo.GinkgoWriter.Printf("MinIO tampered CompleteMultipartUpload error: %v\n", err)

		reqs := suiteHarness.proxy.Requests()
		completeCount, abortCount := countMultipartLifecycle(reqs)
		gomega.Expect(completeCount).To(gomega.BeNumerically(">=", 1), "expected CompleteMultipartUpload attempt")
		gomega.Expect(abortCount).To(gomega.BeNumerically(">=", 1), "failed CompleteMultipartUpload must invoke AbortMultipartUpload")

		_, statErr := directFS.(remote.StatFS).Stat(ctx, key)
		gomega.Expect(isNotFoundErr(statErr)).To(gomega.BeTrue(),
			"rejected CompleteMultipartUpload must not commit object in MinIO, got statErr=%v", statErr)
	})

	ginkgo.It("detects a same-size wrong multipart object via recorded PartSize and composite CRC32C mismatch", func() {
		localGood := deterministicPayload(largePayloadSize, 6)
		wrongSameSize := deterministicPayload(largePayloadSize, 7)

		const key = "segments/seg-0007/wrong-same-size.bin"
		gomega.Expect(fs.Upload(ctx, key, bytes.NewReader(wrongSameSize))).To(gomega.Succeed())

		info, err := directFS.(remote.StatFS).Stat(ctx, key)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(info.Size).To(gomega.Equal(int64(len(localGood))))
		gomega.Expect(info.PartSize).To(gomega.Equal(int64(expectedPartSize)))

		localExpectedCRC := compositeCRC32CBase64(
			localGood[:info.PartSize],
			localGood[info.PartSize:2*info.PartSize],
			localGood[2*info.PartSize:],
		)
		remoteExpectedCRC := compositeCRC32CBase64(
			wrongSameSize[:info.PartSize],
			wrongSameSize[info.PartSize:2*info.PartSize],
			wrongSameSize[2*info.PartSize:],
		)
		gomega.Expect(info.ChecksumCRC32C).To(gomega.Equal(remoteExpectedCRC))
		gomega.Expect(info.ChecksumCRC32C).NotTo(gomega.Equal(localExpectedCRC))
	})

	ginkgo.It("enforces UploadIfNotExists atomicity on .snp manifests and preserves original bytes", func() {
		excl, ok := fs.(remote.ConditionalUploader)
		gomega.Expect(ok).To(gomega.BeTrue(), "S3 FS must implement remote.ConditionalUploader")

		const manifestKey = "replicas/node-1/manifests/snap-0001.snp"
		firstManifest := []byte(`{"snapshot_id":"snap-0001","schema_revision":1,"files":["meta.bin"]}`)
		secondManifest := []byte(`{"snapshot_id":"snap-0001","schema_revision":99,"files":["overwritten.bin"]}`)

		gomega.Expect(excl.UploadIfNotExists(ctx, manifestKey, bytes.NewReader(firstManifest))).To(gomega.Succeed())

		reqs := suiteHarness.proxy.Requests()
		gomega.Expect(reqs).To(gomega.HaveLen(1))
		gomega.Expect(reqs[0].Method).To(gomega.Equal(http.MethodPut))
		gomega.Expect(reqs[0].Headers.Get("If-None-Match")).To(gomega.Equal("*"))
		gomega.Expect(reqs[0].Headers.Get("X-Amz-Checksum-Crc32c")).To(gomega.Equal(crc32cBase64(firstManifest)))

		err := excl.UploadIfNotExists(ctx, manifestKey, bytes.NewReader(secondManifest))
		gomega.Expect(errors.Is(err, remote.ErrAlreadyExists)).To(gomega.BeTrue(), "expected remote.ErrAlreadyExists, got: %v", err)

		rc, err := directFS.Download(ctx, manifestKey)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		got, err := readAllAndClose(rc)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(got).To(gomega.Equal(firstManifest))

		info, err := directFS.(remote.StatFS).Stat(ctx, manifestKey)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(info.Size).To(gomega.Equal(int64(len(firstManifest))))
		gomega.Expect(info.ChecksumCRC32C).To(gomega.Equal(crc32cBase64(firstManifest)))
	})

	ginkgo.It("fails fast with ErrQuotaExceeded and zero SDK retries on proxy-injected 507", func() {
		suiteHarness.proxy.SetRule(injectQuota507Rule())

		err := fs.Upload(ctx, "segments/seg-0005/quota.bin", bytes.NewReader([]byte("quota-test-payload")))
		gomega.Expect(errors.Is(err, remote.ErrQuotaExceeded)).To(gomega.BeTrue(), "Upload expected ErrQuotaExceeded, got: %v", err)
		gomega.Expect(suiteHarness.proxy.Requests()).To(gomega.HaveLen(1), "Upload must not retry HTTP 507")

		suiteHarness.proxy.Reset()
		suiteHarness.proxy.SetRule(injectQuota507Rule())

		excl := fs.(remote.ConditionalUploader)
		err = excl.UploadIfNotExists(ctx, "replicas/node-1/manifests/quota.snp", bytes.NewReader([]byte(`{"snapshot_id":"q"}`)))
		gomega.Expect(errors.Is(err, remote.ErrQuotaExceeded)).To(gomega.BeTrue(), "UploadIfNotExists expected ErrQuotaExceeded, got: %v", err)
		gomega.Expect(suiteHarness.proxy.Requests()).To(gomega.HaveLen(1), "UploadIfNotExists must not retry HTTP 507")
	})

	ginkgo.It("emits one REMOTE.S3 Error per quota outage episode and re-arms after live recovery", func() {
		sink := &capturedLogSink{}
		detach := logger.AttachNativeSink(sink)
		ginkgo.DeferCleanup(func() {
			detach()
			_ = logger.Init(logger.Logging{Env: "prod", Level: "info"})
		})
		gomega.Expect(logger.Init(logger.Logging{
			Env:   "prod",
			Level: "info",
			Native: logger.NativeLogging{
				Enabled: true,
				Level:   "info",
				TTLDays: 7,
			},
		})).To(gomega.Succeed())

		trackedFS, err := suiteHarness.newProxiedFS(ctx, basePath)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		suiteHarness.proxy.SetRule(injectQuota507Rule())

		err = trackedFS.Upload(ctx, "segments/seg-0008/quota-1.bin", bytes.NewReader([]byte("quota-episode-1a")))
		gomega.Expect(errors.Is(err, remote.ErrQuotaExceeded)).To(gomega.BeTrue(), "first 507 Upload expected ErrQuotaExceeded, got: %v", err)
		gomega.Expect(suiteHarness.proxy.Requests()).To(gomega.HaveLen(1), "first 507 Upload must not retry")

		suiteHarness.proxy.Reset()
		suiteHarness.proxy.SetRule(injectQuota507Rule())

		err = trackedFS.Upload(ctx, "segments/seg-0008/quota-2.bin", bytes.NewReader([]byte("quota-episode-1b")))
		gomega.Expect(errors.Is(err, remote.ErrQuotaExceeded)).To(gomega.BeTrue(), "second 507 Upload expected ErrQuotaExceeded, got: %v", err)
		gomega.Expect(suiteHarness.proxy.Requests()).To(gomega.HaveLen(1), "second 507 Upload must not retry")

		records := sink.matching("REMOTE.S3")
		gomega.Expect(records).To(gomega.HaveLen(1), "repeated 507 rejections must emit only 1 transition Error record")
		gomega.Expect(records[0].level).To(gomega.Equal(zerolog.ErrorLevel))
		gomega.Expect(records[0].fields["target"]).To(gomega.Equal(suiteHarness.bucket))
		gomega.Expect(records[0].fields["operation"]).To(gomega.Equal("Upload"))
		gomega.Expect(records[0].fields["status_code"]).To(gomega.Equal(float64(http.StatusInsufficientStorage)))

		// Clear fault rule and perform a real upload to MinIO to prove recovery re-arms the alert.
		suiteHarness.proxy.Reset()
		recoveryPayload := []byte("quota-recovery-payload")
		const recoveryKey = "segments/seg-0008/recovered.bin"
		gomega.Expect(trackedFS.Upload(ctx, recoveryKey, bytes.NewReader(recoveryPayload))).To(gomega.Succeed())

		info, statErr := directFS.(remote.StatFS).Stat(ctx, recoveryKey)
		gomega.Expect(statErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(info.Size).To(gomega.Equal(int64(len(recoveryPayload))))

		// Re-inject 507 after recovery and confirm a second REMOTE.S3 Error is emitted.
		suiteHarness.proxy.Reset()
		suiteHarness.proxy.SetRule(injectQuota507Rule())

		err = trackedFS.Upload(ctx, "segments/seg-0008/quota-3.bin", bytes.NewReader([]byte("quota-episode-2")))
		gomega.Expect(errors.Is(err, remote.ErrQuotaExceeded)).To(gomega.BeTrue(), "post-recovery 507 Upload expected ErrQuotaExceeded, got: %v", err)
		gomega.Expect(suiteHarness.proxy.Requests()).To(gomega.HaveLen(1), "post-recovery 507 Upload must not retry")

		records = sink.matching("REMOTE.S3")
		gomega.Expect(records).To(gomega.HaveLen(2), "recovery must re-arm REMOTE.S3 quota Error logging")
		gomega.Expect(records[1].level).To(gomega.Equal(zerolog.ErrorLevel))
		gomega.Expect(records[1].fields["target"]).To(gomega.Equal(suiteHarness.bucket))
		gomega.Expect(records[1].fields["operation"]).To(gomega.Equal("Upload"))
		gomega.Expect(records[1].fields["status_code"]).To(gomega.Equal(float64(http.StatusInsufficientStorage)))
	})
})
