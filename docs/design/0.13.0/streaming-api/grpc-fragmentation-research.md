# gRPC transport fragmentation and BanyanDB streaming

Research date: 2026-12-25. This note explains the transport facts behind the
[proposed shared fragmentation contract](shared-fragmentation.md). It does not
change the protocol or claim implementation/benchmark results. The repository
currently pins grpc-go v1.86.0 in `go.mod`; implementation references below use
that version.

## Finding

gRPC over HTTP/2 automatically divides network traffic into HTTP/2 frames,
including for bidirectional RPCs. This does **not** divide one application
message into independently deliverable gRPC messages. BanyanDB still needs
application-level fragments to bound each message, deliver part of a large
record early, and schedule another record between those parts. This conclusion
follows from the distinct protocol layers below.

| Layer | Unit | Meaning for this design |
| --- | --- | --- |
| BanyanDB | Span, Element, DataPoint, schema/control record | Can be larger than a safe message. |
| gRPC | Length-prefixed message | A fragment envelope must itself be one bounded message. |
| HTTP/2 | DATA frame | Transport implementation splits/reassembles bytes; this is not a record boundary. |
| TCP | Ordered byte stream | Packet boundaries are not application fragment boundaries. |

The gRPC protocol puts a one-byte compression flag and a four-byte length before
each message. HTTP/2 DATA frame boundaries need not align with these messages.
One gRPC message can span many DATA frames, and a DATA frame can contain bytes
from more than one gRPC message. [gRPC wire protocol](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md#requests),
[DATA frame mapping](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md#data-frames).

HTTP/2's initial maximum frame payload is 16,384 bytes; peers can advertise a
larger limit. This setting governs individual HTTP/2 frames, not the aggregate
gRPC message. Reducing it does not make an oversized gRPC message acceptable.
[RFC 9113, sections 4.2 and 6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-4.2).

## Bidirectional streaming does not change message granularity

A bidirectional RPC has independently progressing client-to-server and
server-to-client message sequences. Each direction preserves message order.
It does not create a separate transport stream per trace or span.
[gRPC core concepts](https://grpc.io/docs/what-is-grpc/core-concepts/#bidirectional-streaming-rpc).

For example, a 16 MiB span A sent as one gRPC message remains one 16 MiB message,
even though HTTP/2 sends many small frames. Span B in the next message cannot
overtake A within that direction. With application fragments, the sender can
choose `A-part-1, B-part-1, A-part-2` as separate messages, subject to the model's
ordering rules. This is an inference from the ordered message sequence and wire
framing, not an additional gRPC feature. Server streaming already supports these
response sequences; bidirectional streaming is only necessary if the application
also needs a sequence of client requests or control messages.
[gRPC RPC types](https://grpc.io/docs/what-is-grpc/core-concepts/#service-definition).

HTTP/2 can interleave frames belonging to different RPC streams on a connection.
That multiplexing cannot interleave messages inside one RPC's direction. Streams
also share connection resources and TCP, so separate RPCs are not a guarantee
against every form of head-of-line blocking.
[RFC 9113, sections 5 and 5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-5).

## What grpc-go delivers and allocates

In the pinned version, the receive parser reads the declared message length,
checks the receive limit, then reads that message body. Only after reception and
decompression does it call the codec. A standard `Recv` therefore does not
expose the first DATA frame as a partial application message.
[grpc-go v1.86.0 receive parser](https://github.com/grpc/grpc-go/blob/v1.86.0/rpc_util.go#L783),
[receive/decode path](https://github.com/grpc/grpc-go/blob/v1.86.0/rpc_util.go#L1051).

The default protobuf codec sizes and marshals a complete message. On receive it
materializes the input buffers and unmarshals the message. Server `SendMsg`
prepares the encoded/compressed message before checking its configured send
limit. Therefore, a gRPC limit is a rejection guard; it is not a substitute for
BanyanDB checking and reserving memory before encoding.
[protobuf codec](https://github.com/grpc/grpc-go/blob/v1.86.0/encoding/proto/proto.go#L44),
[server SendMsg](https://github.com/grpc/grpc-go/blob/v1.86.0/stream.go#L1889),
[prepareMsg](https://github.com/grpc/grpc-go/blob/v1.86.0/stream.go#L2039).

`CodecV2` accepts/returns a `mem.BufferSlice`, which can avoid some contiguous
copies. It is still the representation of **one complete gRPC message**, not an
iterator yielding application fragments as bytes arrive. A custom codec alone
does not bypass message limits or make standard `Recv` incremental within that
message. [CodecV2 contract](https://pkg.go.dev/google.golang.org/grpc/encoding#CodecV2).

grpc-go's documented default client receive limit is 4 MiB; applications can
configure another value. The relevant limits are local endpoint message limits,
separate from HTTP/2 frame negotiation. Configuration must cover both ends of
each hop. [MaxCallRecvMsgSize](https://pkg.go.dev/google.golang.org/grpc#MaxCallRecvMsgSize),
[MaxRecvMsgSize](https://pkg.go.dev/google.golang.org/grpc#MaxRecvMsgSize).

## Flow control and gateways

gRPC flow control can delay writes when the receiver cannot accept more data.
A successful write does not mean the remote application has consumed it. This
backpressure helps bound traffic in flight, but does not replace application
limits on encoded messages, queued results, decoded values or deduplication
state. Both sides of a bidirectional RPC must continue reading as needed to
avoid mutual blocking. [gRPC flow-control guide](https://grpc.io/docs/guides/flow-control/).

The standard grpc-gateway streaming forwarder receives a message, marshals a
response chunk, writes its delimiter and flushes it. It does not expose gRPC's
HTTP/2 DATA frames to the HTTP client. [Gateway stream forwarder](https://github.com/grpc-ecosystem/grpc-gateway/blob/main/runtime/handler.go).
ProtoJSON encodes `bytes` as base64, so an application fragment's HTTP encoding
can exceed its protobuf size. [ProtoJSON mapping](https://protobuf.dev/programming-guides/json/#representation-of-each-type).
Consequently, the gateway path needs an independently measured encoded-event
ceiling. A deployment proxy that caps the entire response must separately allow
streaming responses; smaller application fragments do not reduce total bytes.
The exact proxy limits remain deployment-specific and were not audited here.

## Consequences for the proposal

Keep one shared application fragmentation mechanism for trace, stream and
measure. It carries bounded messages through existing gRPC streaming; no change
to HTTP/2 is necessary. Do not switch a public server-streaming RPC to
bidirectional solely to obtain fragmentation.

The proposed `--streaming-max-frame-bytes` must explicitly mean a BanyanDB
application frame / encoded gRPC message ceiling, **not** HTTP/2
`SETTINGS_MAX_FRAME_SIZE`. The revised shared design counts the encoded message
body including application wrappers, before compression, excluding the five-byte
gRPC prefix and lower transport framing. Reserve envelope overhead and compare
the corresponding message body against endpoint gRPC limits. The HTTP event flag must cover its own
envelope and JSON/base64 expansion. Memory pressure may lower the effective
fragment size below these hard transport ceilings.

For a 16 MiB span and a 256 KiB application ceiling, send multiple gRPC messages,
each containing slightly less than 256 KiB of record data after envelope
overhead. Each of those messages is independently split into HTTP/2 frames by
gRPC. Receivers can process one application fragment at a time; they must not
reassemble the entire span merely to forward it.

Verify this boundary with an oversized-record test under a smaller gRPC receive
limit, an early-fragment barrier test, A/B fragment interleaving, slow-reader
backpressure/cancellation, and independently sized HTTP events. These are
recommended implementation tests, not results of this research.
