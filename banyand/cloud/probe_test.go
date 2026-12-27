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

package cloud

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	remoteconfig "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
)

func TestProbeServicePubSubDispatch(t *testing.T) {
	pipeline := queue.Local()
	svc := NewProbeService(pipeline)
	if err := svc.FlagSet().Parse([]string{"--s3-endpoint=http://127.0.0.1:9000", "--s3-use-path-style=true"}); err != nil {
		t.Fatalf("FlagSet.Parse failed: %v", err)
	}

	var gotBucket, gotPrefix string
	var gotCfg *remoteconfig.FsConfig
	svc.probeFn = func(_ context.Context, bucket, prefix string, cfg *remoteconfig.FsConfig) error {
		gotBucket, gotPrefix, gotCfg = bucket, prefix, cfg
		return nil
	}
	if err := svc.PreRun(context.Background()); err != nil {
		t.Fatalf("PreRun failed: %v", err)
	}

	want := &commonv1.CloudStorage{
		Provider: "s3",
		Target:   "banyandb-cold",
		Identity: "arn:aws:iam::123456789012:role/StorageRole",
		Prefix:   "prod",
	}
	fut, err := pipeline.Publish(context.Background(), data.TopicCloudStorageProbe, bus.NewMessage(bus.MessageID(1), want))
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	reply, err := fut.Get()
	if err != nil {
		t.Fatalf("future.Get failed: %v", err)
	}
	got, ok := reply.Data().(*commonv1.CloudStorage)
	if !ok || !proto.Equal(got, want) {
		t.Fatalf("reply = %T (%v), want %v", reply.Data(), reply.Data(), want)
	}
	if gotBucket != "banyandb-cold" || gotPrefix != "prod" {
		t.Fatalf("probe args = (%q, %q), want (banyandb-cold, prod)", gotBucket, gotPrefix)
	}
	if gotCfg == nil || gotCfg.S3 == nil ||
		gotCfg.S3.Endpoint != "http://127.0.0.1:9000" ||
		!gotCfg.S3.UsePathStyle ||
		gotCfg.S3.Identity != want.Identity {
		t.Fatalf("forwarded S3Config = %+v, want endpoint+pathStyle+identity preserved", gotCfg)
	}
}

func TestProbeServiceErrorBoundaries(t *testing.T) {
	t.Run("nil_pipeline", func(t *testing.T) {
		err := NewProbeService(nil).PreRun(context.Background())
		if err == nil || !strings.Contains(err.Error(), "pipeline is nil") {
			t.Fatalf("err = %v, want pipeline is nil", err)
		}
	})

	t.Run("invalid_or_nil_payload", func(t *testing.T) {
		called := false
		svc := NewProbeService(queue.Local())
		svc.probeFn = func(context.Context, string, string, *remoteconfig.FsConfig) error {
			called = true
			return nil
		}
		for _, payload := range []any{"wrong-type", (*commonv1.CloudStorage)(nil)} {
			reply := svc.Rev(context.Background(), bus.NewMessage(bus.MessageID(1), payload))
			busErr, ok := reply.Data().(*common.Error)
			if !ok || !strings.Contains(busErr.Error(), "invalid cloud storage probe payload") {
				t.Fatalf("payload %T: reply = %T (%v), want invalid payload error", payload, reply.Data(), reply.Data())
			}
		}
		if called {
			t.Fatal("probeFn should not run on invalid payload")
		}
	})

	t.Run("unsupported_provider", func(t *testing.T) {
		called := false
		svc := NewProbeService(queue.Local())
		svc.probeFn = func(context.Context, string, string, *remoteconfig.FsConfig) error {
			called = true
			return nil
		}
		for _, provider := range []string{"gcs", "azure"} {
			reply := svc.Rev(context.Background(), bus.NewMessage(bus.MessageID(1), &commonv1.CloudStorage{
				Provider: provider,
				Target:   "bucket",
			}))
			busErr, ok := reply.Data().(*common.Error)
			if !ok || !strings.Contains(busErr.Error(), "not yet supported for provider") {
				t.Fatalf("provider %q: reply = %T (%v), want unsupported provider error", provider, reply.Data(), reply.Data())
			}
		}
		if called {
			t.Fatal("probeFn should not run for unsupported providers")
		}
	})

	t.Run("probe_error_preserved", func(t *testing.T) {
		svc := NewProbeService(queue.Local())
		svc.probeFn = func(context.Context, string, string, *remoteconfig.FsConfig) error {
			return errors.New("cloud storage probe failed at s3:PutObject (AccessDenied)")
		}
		reply := svc.Rev(context.Background(), bus.NewMessage(bus.MessageID(1), &commonv1.CloudStorage{
			Provider: "s3",
			Target:   "bucket",
		}))
		busErr, ok := reply.Data().(*common.Error)
		if !ok || !strings.Contains(busErr.Error(), "s3:PutObject (AccessDenied)") {
			t.Fatalf("reply = %T (%v), want preserved probe error", reply.Data(), reply.Data())
		}
	})
}

func TestProbeServiceCruiseLogging(t *testing.T) {
	sink := attachCloudLogSink(t)

	svc := NewProbeService(queue.Local())
	svc.probeFn = func(context.Context, string, string, *remoteconfig.FsConfig) error {
		return nil
	}
	require.NoError(t, svc.PreRun(context.Background()))

	svc.Rev(context.Background(), bus.NewMessage(bus.MessageID(1), &commonv1.CloudStorage{
		Provider: "s3",
		Target:   "banyandb-cold",
	}))

	svc.probeFn = func(context.Context, string, string, *remoteconfig.FsConfig) error {
		return errors.New("AccessDenied")
	}
	svc.Rev(context.Background(), bus.NewMessage(bus.MessageID(2), &commonv1.CloudStorage{
		Provider: "s3",
		Target:   "banyandb-cold",
	}))

	records := sink.matching("CLOUD.PROBE")
	require.Len(t, records, 2)

	require.Equal(t, zerolog.InfoLevel, records[0].level)
	require.NotEmpty(t, records[0].fields["op_id"])
	require.Equal(t, "s3", records[0].fields["provider"])
	require.Equal(t, "banyandb-cold", records[0].fields["target"])
	require.Contains(t, records[0].fields, "duration")

	require.Equal(t, zerolog.ErrorLevel, records[1].level)
	require.NotEmpty(t, records[1].fields["op_id"])
	require.Equal(t, "s3", records[1].fields["provider"])
	require.Equal(t, "banyandb-cold", records[1].fields["target"])
	require.Contains(t, records[1].fields, "duration")
	require.Contains(t, records[1].fields, "error")
}
