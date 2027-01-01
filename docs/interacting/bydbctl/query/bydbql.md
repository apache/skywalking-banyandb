# Query with BydbQL

`bydbctl query` runs a [BydbQL](../../bydbql.md) statement on any data model.

[bydbctl](../bydbctl.md) is the command line tool in examples.

The input is a YAML request with the statement in `query` and, for a statement with `?` placeholders, the values in `params`. The time range is in the `TIME` clause of the statement.

```shell
bydbctl query -f - <<EOF
query: |
  SELECT trace_id, duration FROM TRACE sw IN sw_trace
  TIME > ? ORDER BY timestamp DESC LIMIT 100
params:
  - str: {value: "-30m"}
EOF
```

The result is printed as YAML when the query has finished.

## Stream the result

With `--stream`, the server sends the result while the query runs, and `bydbctl` prints each part as it arrives. Use it for a large result, or to see the first rows early.

```shell
bydbctl query --stream -f query.yaml
bydbctl query --stream --output ndjson -f query.yaml | jq -r .traceId
```

- `--output yaml` is the default. The output is the document that `bydbctl query` prints, except for the order of its keys.
- `--output ndjson` prints one row, such as a trace, a data point of a measure or a stream element, as JSON on each line. It leaves out the execution trace of `WITH QUERY_TRACE`.

A summary such as `stream complete: 100 rows, limit_reached` goes to the standard error. Only a command that exits with `0` printed the whole result. If the query fails, the connection breaks or you press Ctrl-C after some rows were printed, the command exits with `1` and says that these rows are an incomplete result. Ctrl-C also stops the query on the server.

`bydbctl` streams trace, measure and stream queries at present. For other statements, and with a server older than 0.13.0, the command fails and asks you to run it without `--stream`. It never does that by itself.

### One trace in several rows

In a group with lifecycle stages, the spans of one trace may be in more than one stage. A query over several stages that is ordered by an index, not by trace ID, then can return this trace in several rows, each with the spans of one stage. The query without `--stream` joins them. `bydbctl` prints the rows as they come and writes a note to the standard error when this is possible. Each row counts toward `LIMIT`. To get the whole trace, join the rows by trace ID, or query the trace by its ID.
