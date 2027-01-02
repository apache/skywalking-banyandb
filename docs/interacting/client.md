## Client APIs

Clients can connect to the BanyanDB server — or to a **liaison** node in a cluster deployment — via **gRPC** or **HTTP**.  
The **liaison** acts as a gateway node that routes client requests and coordinates interactions within the cluster.  
Through this connection, clients can **query** existing data or **perform bulk data writes**.

All Protocol Buffer (`.proto`) definitions used by the client are maintained in the  
[BanyanDB Client Proto Definitions Repository](https://github.com/apache/skywalking-banyandb-client-proto).

Since version **0.10.0**, BanyanDB introduces **schema-based validation** for all write operations.  
Each write request must strictly follow the schema definitions defined in the database to ensure data consistency and integrity.

## Stream element identity

For stream writes, `element_id` is optional.

- If the client sets `element_id`, BanyanDB derives the internal element identity from the group, stream name, and `element_id` value. Use a stable `element_id` when retries or re-sends should refer to the same logical element.
- If the client omits `element_id`, BanyanDB generates a server-side element ID for that write. This is convenient for append-only ingestion, but repeated writes without a stable `element_id` are treated as different elements.

See [Query Streams](./bydbctl/query/stream.md#element-identity-and-deduplication) for how element identity affects query results.
See [Server-Generated Element ID](./bydbctl/schema/stream.md#server-generated-element-id) for writing stream data without an explicit element ID.

## Write Specifications

As of 0.10.0, BanyanDB supports write specifications for [Stream](../concept/data-model.md#streams), [Measure](../concept/data-model.md#measures), and [Trace](../concept/data-model.md#traces) models. These specifications describe how the write payload maps to the schema, such as tag and field ordering, enabling the server to correctly interpret and validate the write operation.

## Streamed trace queries

`TraceService.Query` returns the whole result in one message. `TraceService.StreamQuery` runs the same `QueryRequest` and returns the traces as they are merged, so a large result needs little memory on the server and the first traces arrive before the scan ends.

```text
rpc StreamQuery(StreamQueryRequest) returns (stream StreamQueryResponse)
```

A successful stream is a fixed sequence of events:

1. One `header` with the status of each group, the effective chunk options and limit, and `result_semantics`.
2. Any number of `chunk` events. A trace is never split over two chunks. `progress` events may come between them when `progress_interval_ms` is set.
3. One `trailer` with the counters and the reason the stream completed. It also holds the execution trace if the query asked for one.

Read until the trailer. A stream that ends without one has failed: the gRPC status tells why, and the traces received so far are only a part of the result.

`StreamOptions` has no effect on the result, only on its delivery: `max_chunk_rows` and `max_chunk_bytes` (2 MiB by default) bound a chunk. A single trace larger than the byte target is sent in a chunk of its own, so allow for it in the maximum receive size of the client.

In a group with lifecycle stages, the pieces of one trace may be on data nodes of different stages with different sort keys. The header then announces `STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS`: a trace ID can come again later in the stream, and a client that needs whole traces joins the entries by trace ID. Each entry counts toward the limit.

A client that reads slowly holds the scans back and no data is dropped. Cancel the call to stop the scans early.

A stream has no time limit of its own, so set a deadline on the call if you need one. A data node ends a scan that has read nothing for 20 seconds, not counting the time it waits for the client. The scans of `Query` end after 20 seconds in total.

Over HTTP, `POST /api/v1/trace/data/stream` takes the same request as JSON and answers with one JSON object per line. Each line has the event under `result`; a failure after the first line is a last line with `error` instead.

A server older than 0.13.0 answers `UNIMPLEMENTED`. Fall back to `Query` in that case.

### Streamed measure queries

`MeasureService.StreamQuery` does the same for a measure `QueryRequest`: it returns the data points as the query produces them instead of one `QueryResponse`.

The events are those of `TraceService.StreamQuery`, with the data points in `chunk` events. The differences:

- The limit of a request that sets none is 100, as in `Query`, and a chunk holds up to 1024 data points by default.
- The header always announces `STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT`: the stream holds exactly the rows of `Query`, and a data point never comes twice.
- With `trace` set, the trailer holds the execution trace that `Query` would return.
- With a time bucket in the group-by, the rows arrive bucket by bucket. Index-mode measures, an aggregation without a bucket and a `top` may send theirs only once everything is read.

Over HTTP the route is `POST /api/v1/measure/data/stream`.

### Streamed stream queries

`StreamService.StreamQuery` does the same for a stream `QueryRequest`: it returns the elements as the merge produces them instead of one `QueryResponse`.

The events are those of `TraceService.StreamQuery`, with the elements in `chunk` (`ElementChunk`) events. The differences:

- The limit of a request that sets none is 20, as in `Query`, and a chunk holds up to 4096 elements by default.
- By default (`stream_deduplication_window` absent), the header announces `STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT` with exact query-wide `element_id` deduplication.
- Setting `options.stream_deduplication_window` opts into bounded timestamp-distance deduplication for timestamp-ordered queries (`order_by.index_rule_name` is rejected with `INVALID_ARGUMENT` before any `header`). The header announces `STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW` and echoes the exact window in nanoseconds. Duplicates within `max_timestamp_distance_ns` (inclusive) of a retained occurrence's timestamp are dropped without refreshing the anchor (`0` drops only same-timestamp duplicates).
- With `trace` set, the trailer holds the execution trace that `Query` would return.

Over HTTP the route is `POST /api/v1/stream/data/stream`.

### Streamed BydbQL

`BydbQLService.StreamQuery` does the same for a [BydbQL](./bydbql.md) trace, measure, or stream statement: `query` holds the statement and its parameters, as in `BydbQLService.Query`, and `options` are the options above. `BydbQLService.Query` is unchanged and still answers every statement type with one response. A client chooses by the RPC it calls; [`bydbctl query --stream`](./bydbctl/query/bydbql.md#stream-the-result) calls this one, for trace, measure and stream statements.

The events are those of `TraceService.StreamQuery` with two differences. The header is a `StreamQueryHeader`, which holds the header above and `result_type`, the type of the rows even if there are none. The rows come in `trace_chunk` events for trace statements, `measure_chunk` events for measure statements, and `stream_chunk` (`ElementChunk`) events for stream statements. A measure statement runs with the operators of `BydbQLService.Query`, and one without `LIMIT` that `BydbQLService.Query` answers in full has the effective limit 4294967295.

- Stream statements accept `options.stream_deduplication_window` for timestamp-ordered queries (`ORDER BY` without an index rule), matching `StreamService.StreamQuery`.
- Top-N and property statements answer `UNIMPLEMENTED` before any event. Use `BydbQLService.Query` for them.
- `LIMIT 0` asks for no row: the stream is a header with `short_circuit` set and a trailer with `STREAM_COMPLETION_SHORT_CIRCUITED`, and nothing is scanned. A measure statement that is just a native request, such as `SELECT svc FROM MEASURE m IN g`, reads it as the default limit of 100 instead, as in `BydbQLService.Query`. Trace and stream statements without `LIMIT` have the limit 20, as in `BydbQLService.Query`.

Over HTTP the route is `POST /api/v1/bydbql/query/stream`:

```json
{
  "query": {
    "query": "SELECT () FROM TRACE sw IN sw_trace TIME > ? ORDER BY timestamp DESC LIMIT 100",
    "params": [{"str": {"value": "-30m"}}]
  },
  "options": {"maxChunkRows": 10}
}
```
