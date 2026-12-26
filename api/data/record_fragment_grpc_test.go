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

//go:build recordfragment

package data

import (
	"context"
	"errors"
	"hash/crc32"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

const (
	grpcRecordBytes   = 8 << 20
	grpcCeilingBytes  = 256 << 10
	grpcReceiveLimit  = 1 << 20
	grpcBarrierOffset = 512 << 10
	grpcWaitTimeout   = 30 * time.Second
)

// rawBytesCodec passes []byte through unchanged, so messages are exactly the encoded wrapper bytes.
type rawBytesCodec struct{}

func (rawBytesCodec) Name() string { return "fragment-raw" }

func (rawBytesCodec) Marshal(v any) (mem.BufferSlice, error) {
	b, ok := v.([]byte)
	if !ok {
		return nil, errors.New("rawBytesCodec: want []byte")
	}
	return mem.BufferSlice{mem.SliceBuffer(b)}, nil
}

func (rawBytesCodec) Unmarshal(data mem.BufferSlice, v any) error {
	out, ok := v.(*[]byte)
	if !ok {
		return errors.New("rawBytesCodec: want *[]byte")
	}
	*out = data.Materialize()
	return nil
}

var _ encoding.CodecV2 = rawBytesCodec{}

// wrapEnvelope mimics an enclosing response message that carries the envelope in field 1.
func wrapEnvelope(envelope []byte) []byte {
	out := protowire.AppendTag(nil, 1, protowire.BytesType)
	return protowire.AppendBytes(out, envelope)
}

type fragmentTestService struct {
	release    chan struct{}
	sentBefore atomic.Int64
	released   atomic.Bool
}

func (s *fragmentTestService) scan(_ any, stream grpc.ServerStream) error {
	ctx := stream.Context()
	writer, err := NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: grpcCeilingBytes, Sizer: EmbeddedMessageSizer(1, 0)})
	if err != nil {
		return err
	}
	src := &patternSource{seed: byte(RecordKindStreamElement), size: grpcRecordBytes, release: s.release, blockAt: grpcBarrierOffset, ctx: ctx}
	return writer.WriteRecord(ctx, RecordKindStreamElement, src, func(_ context.Context, f RecordFragment) error {
		envelope, encErr := f.AppendEncoded(nil)
		if encErr != nil {
			return encErr
		}
		msg := wrapEnvelope(envelope)
		if len(msg) > grpcCeilingBytes {
			return errors.New("framed message exceeds the ceiling")
		}
		if !s.released.Load() {
			s.sentBefore.Add(1)
		}
		return stream.SendMsg(msg)
	})
}

// unsplit sends the equivalent whole record as one message, as the control experiment.
func (s *fragmentTestService) unsplit(_ any, stream grpc.ServerStream) error {
	data := make([]byte, grpcRecordBytes)
	for i := range data {
		data[i] = expectedByte(byte(RecordKindStreamElement), uint64(i))
	}
	envelope, err := RecordFragment{RecordID: 1, Kind: RecordKindStreamElement, Data: data, IsLast: true, TotalBytes: grpcRecordBytes}.AppendEncoded(nil)
	if err != nil {
		return err
	}
	return stream.SendMsg(wrapEnvelope(envelope))
}

func startFragmentServer(t *testing.T, svc *fragmentTestService) string {
	t.Helper()
	srv := grpc.NewServer(grpc.ForceServerCodecV2(rawBytesCodec{}))
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.Fragment",
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{
			{StreamName: "Scan", Handler: svc.scan, ServerStreams: true},
			{StreamName: "Unsplit", Handler: svc.unsplit, ServerStreams: true},
		},
	}, struct{}{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	task := run.Go(t.Context(), "fragment-grpc-server", logger.GetLogger("fragment-test"), func(context.Context) {
		_ = srv.Serve(lis)
	})
	t.Cleanup(func() {
		srv.Stop()
		task.Wait()
	})
	return lis.Addr().String()
}

func TestRecordFragmentGRPCStreaming(t *testing.T) {
	svc := &fragmentTestService{release: make(chan struct{})}
	addr := startFragmentServer(t, svc)
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(grpcReceiveLimit), grpc.ForceCodecV2(rawBytesCodec{})))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	desc := &grpc.StreamDesc{ServerStreams: true}

	// Independent expectation: checksum and count of the deterministic sequence, computed without the framer.
	var wantCRC uint32
	chunk := make([]byte, 4096)
	for pos := uint64(0); pos < grpcRecordBytes; pos += uint64(len(chunk)) {
		for i := range chunk {
			chunk[i] = byte((pos+uint64(i))*31+7) + byte(RecordKindStreamElement)*13
		}
		wantCRC = crc32.Update(wantCRC, crc32.IEEETable, chunk)
	}

	t.Run("fragments arrive before the suffix exists", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), grpcWaitTimeout)
		defer cancel()
		stream, streamErr := conn.NewStream(ctx, desc, "/test.Fragment/Scan")
		require.NoError(t, streamErr)
		require.NoError(t, stream.SendMsg([]byte{}))
		require.NoError(t, stream.CloseSend())

		sink := &crcSink{}
		recv, recvErr := NewFragmentReceiver(ctx, FragmentValidatorConfig{MaxActiveRecords: 1, MaxDataBytes: grpcCeilingBytes}, sink)
		require.NoError(t, recvErr)
		defer recv.Close()

		var messages int
		for {
			var msg []byte
			recvErr = stream.RecvMsg(&msg)
			if errors.Is(recvErr, io.EOF) {
				break
			}
			require.NoError(t, recvErr)
			messages++
			require.LessOrEqual(t, len(msg), grpcCeilingBytes)
			if messages == 1 {
				// The suffix is still held behind the barrier: only now is it released.
				require.False(t, svc.released.Load())
				require.Zero(t, sink.count)
				svc.released.Store(true)
				close(svc.release)
			}
			_, _, n := protowire.ConsumeTag(msg)
			require.Positive(t, n)
			envelope, m := protowire.ConsumeBytes(msg[n:])
			require.Positive(t, m)
			require.NoError(t, recv.Receive(ctx, envelope))
		}
		require.NoError(t, recv.Finish())
		require.Greater(t, svc.sentBefore.Load(), int64(0))
		require.Greater(t, messages, grpcRecordBytes/grpcCeilingBytes)
		require.Equal(t, uint64(grpcRecordBytes), sink.count)
		require.Equal(t, wantCRC, sink.crc)
		require.Equal(t, uint64(grpcRecordBytes), sink.total)
	})

	t.Run("the unsplit message exceeds the receive limit", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), grpcWaitTimeout)
		defer cancel()
		stream, streamErr := conn.NewStream(ctx, desc, "/test.Fragment/Unsplit")
		require.NoError(t, streamErr)
		require.NoError(t, stream.SendMsg([]byte{}))
		require.NoError(t, stream.CloseSend())
		var msg []byte
		recvErr := stream.RecvMsg(&msg)
		require.Equal(t, codes.ResourceExhausted, status.Code(recvErr), "%v", recvErr)
	})
}

// crcSink keeps only a checksum and counters, never the record bytes.
type crcSink struct {
	count uint64
	total uint64
	crc   uint32
}

func (s *crcSink) WriteSegment(_ context.Context, _ uint64, _ RecordKind, offset uint64, p []byte) error {
	if offset != s.count {
		return errors.New("non-contiguous segment")
	}
	s.crc = crc32.Update(s.crc, crc32.IEEETable, p)
	s.count += uint64(len(p))
	return nil
}

func (s *crcSink) EndRecord(_ context.Context, _ uint64, _ RecordKind, total uint64) error {
	s.total = total
	return nil
}
