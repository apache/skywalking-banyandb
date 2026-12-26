# Large streamed stream scan

go1.27.5, revision c309059c556ce0a469c32f08fa3f8f118c2166d8, 4 CPUs and 6g memory for all processes, 10000000 elements.

Timestamp-ordered elements use a fixed 20 ms deduplication window and unique IDs spaced 1 ms apart. Query-wide exact deduplication and index-key ordering are outside this memory gate. Native service only; no BydbQL claim. Each repetition starts fresh servers; the first data query is streaming, followed by unary on the same fixture. Only a clean resource refusal establishes the unary capacity limit; timeouts, crashes and OOM kills fail that gate.

| Gate | Result |
| --- | --- |
| native: the unary full scan does not succeed | pass |
| native: the streamed full scan is complete and correct | pass |
| native: the streamed scan holds at most 64 MiB on every server | pass |
| native: no server grows by more than 384 MiB, 25% of its memory limit, during the first streamed scan | pass |

Memory that the streamed scan holds, in MiB: the larger of the live heap that its goroutines allocated and the growth of the whole live heap over the idle one, at the peak of heap profiles taken every half second and once after the scan. It may be 64 MiB.

| API | Repetition | data-0 | data-1 | liaison | Profiles during the scan | Failed reads |
| --- | ---: | --- | --- | --- | --- | --- |
| native | 1 | 59.4 (allocated 59.4, live 93 to 110) | 53.9 (allocated 53.9, live 59 to 98) | 17.6 (allocated 17.6, live 11 to 23) | 574, 584, 1340 | 0, 0, 0 |
| native | 2 | 59.3 (allocated 59.3, live 75 to 107) | 55.0 (allocated 55.0, live 52 to 93) | 18.7 (allocated 18.7, live 22 to 28) | 545, 544, 1293 | 0, 0, 0 |
| native | 3 | 55.5 (allocated 55.5, live 92 to 107) | 52.2 (allocated 52.2, live 53 to 88) | 17.6 (allocated 17.6, live 21 to 24) | 560, 555, 1334 | 0, 0, 0 |

Peak RSS of the first streamed scan over the RSS before it, in MiB, with the baseline in brackets. The servers may grow by 384 MiB.

| API | Repetition | data-0 | data-1 | liaison | client | Rows | Correct | First s | Scan s | Rows/s | Data node CPU s | Unary |
| --- | ---: | --- | --- | --- | --- | ---: | --- | ---: | ---: | ---: | --- | --- |
| native | 1 | +146.0 (165) | +143.3 (139) | +6.1 (79) | +87.0 (41) | 10000000 | true | 0.37 | 667.7 | 14976 | 608.6, 609.4 | refused: per-query memory limit |
| native | 2 | +160.7 (162) | +162.4 (132) | +11.5 (95) | +121.7 (46) | 10000000 | true | 0.34 | 644.5 | 15515 | 585.0, 582.0 | refused: per-query memory limit |
| native | 3 | +129.8 (186) | +131.9 (150) | +10.5 (95) | +90.4 (48) | 10000000 | true | 0.51 | 665.0 | 15037 | 596.8, 616.5 | refused: per-query memory limit |

## Unary errors

- native, repetition 1, liaison peak RSS 851 MiB, 0 OOM kills: `rpc error: code = ResourceExhausted desc = query memory pool exhausted: code: STATUS_RESOURCE_EXHAUSTED, msg: execute the query plan for stream sw: stream query on node 127.0.0.1:36263: scan on node 127.0.0.1:36263 failed: code: STATUS_RESOURCE_EXHAUSTED, msg: query memory pool exhausted: per_query_limit (limit 50331648 bytes, used 35337435, requested 15021304)`
- native, repetition 2, liaison peak RSS 904 MiB, 0 OOM kills: `rpc error: code = ResourceExhausted desc = query memory pool exhausted: code: STATUS_RESOURCE_EXHAUSTED, msg: execute the query plan for stream sw: stream query on node 127.0.0.1:44823: scan on node 127.0.0.1:44823 failed: code: STATUS_RESOURCE_EXHAUSTED, msg: query memory pool exhausted: per_query_limit (limit 50331648 bytes, used 35248208, requested 15118228)`
- native, repetition 3, liaison peak RSS 812 MiB, 0 OOM kills: `rpc error: code = ResourceExhausted desc = query memory pool exhausted: code: STATUS_RESOURCE_EXHAUSTED, msg: execute the query plan for stream sw: stream query on node 127.0.0.1:43849: scan on node 127.0.0.1:43849 failed: code: STATUS_RESOURCE_EXHAUSTED, msg: query memory pool exhausted: per_query_limit (limit 50331648 bytes, used 36075904, requested 14258696)`
