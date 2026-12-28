# Large streamed stream scan

go1.27.5, revision d6bfa81dc67cddeb200cb70956a0859222df04a9, 4 CPUs and 6g memory for all processes, 10000000 elements.

Timestamp-ordered elements use a fixed 20 ms deduplication window and unique IDs spaced 1 ms apart. Query-wide exact deduplication and index-key ordering are outside this memory gate. Native service only; no BydbQL claim. Each repetition starts fresh servers; the first data query is streaming, followed by unary on the same fixture. Only a clean resource refusal establishes the unary capacity limit; timeouts, crashes and OOM kills fail that gate.

| Gate | Result |
| --- | --- |
| native: the unary full scan does not succeed | inconclusive: 1 of at least 3 repetitions |
| native: the streamed full scan is complete and correct | FAIL: repetition 1 rpc error: code = ResourceExhausted desc = execute the query plan for stream sw: stream query on node 127.0.0.1:33441: scan on node 127.0.0.1:33441 failed: code: STATUS_RESOURCE_EXHAUSTED, msg: query memory pool exhausted: per_query_limit (limit 50331648 bytes, used 48344873, requested 2716597) |
| native: the streamed scan holds at most 64 MiB on every server | FAIL: repetition 1 data-0 145.6 MiB, data-1 116.7 MiB |
| native: no server grows by more than 384 MiB, 25% of its memory limit, during the first streamed scan | inconclusive: 1 of at least 3 repetitions |

Memory that the streamed scan holds, in MiB: the larger of the live heap that its goroutines allocated and the growth of the whole live heap over the idle one, at the peak of heap profiles taken every half second and once after the scan. It may be 64 MiB.

| API | Repetition | data-0 | data-1 | liaison | Profiles during the scan | Failed reads |
| --- | ---: | --- | --- | --- | --- | --- |
| native | 1 | 145.6 (allocated 145.6, live 387 to 387) | 116.7 (allocated 116.7, live 253 to 253) | 18.0 (allocated 18.0, live 15 to 26) | 9, 10, 27 | 0, 0, 0 |

Peak RSS of the first streamed scan over the RSS before it, in MiB, with the baseline in brackets. The servers may grow by 384 MiB.

| API | Repetition | data-0 | data-1 | liaison | client | Rows | Correct | First s | Scan s | Rows/s | Data node CPU s | Unary |
| --- | ---: | --- | --- | --- | --- | ---: | --- | ---: | ---: | ---: | --- | --- |
| native | 1 | +275.4 (445) | +155.3 (277) | +37.2 (48) | +96.4 (26) | 0 | false | 0.30 | 15.2 | 0 | 5.3, 5.5 | refused: per-query memory limit |

## Unary errors

- native, repetition 1, liaison peak RSS 480 MiB, 0 OOM kills: `rpc error: code = ResourceExhausted desc = query memory pool exhausted: code: STATUS_RESOURCE_EXHAUSTED, msg: execute the query plan for stream sw: stream query on node 127.0.0.1:33441: scan on node 127.0.0.1:33441 failed: code: STATUS_RESOURCE_EXHAUSTED, msg: query memory pool exhausted: per_query_limit (limit 50331648 bytes, used 49466955, requested 3311947)`
