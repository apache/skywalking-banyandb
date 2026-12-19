# Fixtures for `bydbctl rca collect`

Hand-written, not captured from a real cluster. They follow the shape of the
`_monitoring_log/log` stream created by `banyand/observability/logging/schema.go`
and the JSON the liaison's REST gateway returns for:

- `group.json`: `GET /api/v1/group/schema/_monitoring_log`
- `stream.json`: `GET /api/v1/stream/schema/_monitoring_log/log`
- `query-l1-l3.json`, `query-l1-l4.json`: `POST /api/v1/stream/data`

Records (window used by the tests: `[2026-11-18T10:00:00Z, 2026-11-18T10:05:00Z)`):

| Record | Time | Why it is there |
|---|---|---|
| L1 | 10:01:00 | message with a comma and quotes; `data.fields` is plain JSON |
| L2 | 10:02:30 | message with `\n` and `\r\n`; `data.fields` is not JSON (base64 path) |
| L3 | 10:02:30 | same millisecond as L2 (tie); message is literally `\N`; `data.fields` is JSON with CRLF whitespace and a nested secret |
| L4 | 10:06:00 | outside the window, so a server returning it is a bad response |

The secret in L3 (`FAKE-SECRET-not-real`) is fake. It is there to show that the
collector keeps `data.fields` exactly: the output is private, unsanitized evidence.

`query-wide.json` has five rows (`data-0-wide-1` to `-5`, at 10:00:10, :20, :30, :40 and
:50) whose messages are about 310 bytes each. With `--max-bytes 1KiB` the header and two
rows fit and the third does not, so the byte-cap tests expect two records and a
`covered_until` of 10:00:30.
