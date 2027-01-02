# BydbQL Syntax Reference

Use this reference to generate one read-only BanyanDB Query Language statement from natural language. Keep dynamic names such as groups, resource names, tags, fields, and sortable fields aligned with live BanyanDB schema discovered through MCP.

## Core Rules

- Statement forms: `SELECT ... FROM ...` or `SHOW TOP ... FROM MEASURE ...`.
- Resource types: `STREAM`, `MEASURE`, `TRACE`, `PROPERTY`.
- Use `FROM <RESOURCE_TYPE> <resource_name> IN <group>[, <group>...]`. Measure SELECT also accepts `FROM <group>.<measure_name>`.
- Parentheses around group lists are optional: `IN default, staging` and `IN (default, staging)` are both valid.
- Supply `TIME` for `STREAM`, `MEASURE`, `TRACE`, and `SHOW TOP`. Measure SELECT also accepts direct `WHERE time` bounds. `PROPERTY` queries do not use `TIME`.
- Keywords are case-insensitive. Identifiers are case-sensitive and should match schema names exactly.
- Identifiers may be simple (`service_id`), dotted (`http.method`), or quoted when needed (`"count"`). String filter values should use single quotes.
- Clause order for `SELECT`: `SELECT` -> `FROM` -> `TIME` -> `WHERE` -> `GROUP BY` -> `HAVING` -> `ORDER BY` -> `WITH QUERY_TRACE` -> `LIMIT` -> `OFFSET`. See the resource-specific forms below.
- Clause order for `SHOW TOP`: `SHOW TOP` -> `FROM` -> `TIME` -> `WHERE` -> `AGGREGATE BY` -> `ORDER BY` -> `WITH QUERY_TRACE`.

## SELECT Form

```sql
SELECT <projection>
FROM STREAM|MEASURE|TRACE|PROPERTY <name>
IN <group>[, <group>...]
[ON <stage>[, <stage>...] STAGES]
[TIME <time_condition>]
[WHERE <criteria>]
[GROUP BY <tag>[, <tag>...]]
[ORDER BY <field_or_TIME> [ASC|DESC] | ORDER BY ASC|DESC]
[WITH QUERY_TRACE]
[LIMIT <n>]
[OFFSET <n>]
```

Projection forms:

- `*`: all projected columns supported by the resource.
- `()`: empty projection, useful for trace queries when only matching traces are needed.
- `tag_or_field`: schema-inferred tag or field.
- `identifier::TAG` or `identifier::FIELD`: disambiguate a measure key that can be both a tag and a field.
- `SUM(field)`, `MEAN(field)`, `AVG(field)`, `COUNT(field)`, `MAX(field)`, `MIN(field)`: measure aggregations.
- `TOP <n> <order_field> [ASC|DESC], <other_columns...>`: SELECT-form top query for measures/streams when supported by the transformer.

## SHOW TOP Form

```sql
SHOW TOP <n>
FROM MEASURE <name>
IN <group>[, <group>...]
[ON <stage>[, <stage>...] STAGES]
TIME <time_condition>
[WHERE <topn_criteria>]
[AGGREGATE BY SUM|MEAN|AVG|COUNT|MAX|MIN]
[ORDER BY ASC|DESC]
[WITH QUERY_TRACE]
```

Use `SHOW TOP` for measure ranking requests such as "top 10", "highest", "lowest", "best", or "worst" over a measure. `SHOW TOP` order direction has no field name; use `ORDER BY DESC` for highest/top and `ORDER BY ASC` for lowest/bottom.

## TIME Clause

Supported forms:

```sql
TIME = '<timestamp>'
TIME > '<timestamp>'
TIME < '<timestamp>'
TIME >= '<timestamp>'
TIME <= '<timestamp>'
TIME BETWEEN '<begin>' AND '<end>'
```

Timestamp values:

- Absolute RFC3339: `'2023-01-01T00:00:00Z'`, `'2023-01-01T15:30:45+08:00'`.
- Relative: `'-30m'`, `'-2h'`, `'-1d'`, `'-1w'`, `'now'`.
- Units: `m` minutes, `h` hours, `d` days, `w` weeks.

Natural-language mapping:

- "last 30 minutes", "past hour", "recent 1 day" -> `TIME > '-30m'`, `TIME > '-1h'`, `TIME > '-1d'`.
- "between X and Y" -> `TIME BETWEEN 'X' AND 'Y'`.
- Time windows are not limits. Do not turn "last 3 days" into `LIMIT 3`.

## WHERE Criteria

General `WHERE` supports:

```sql
<identifier> = <value>
<identifier> != <value>
<identifier> > <value>
<identifier> < <value>
<identifier> >= <value>
<identifier> <= <value>
<identifier> IN (<value>[, <value>...])
<identifier> NOT IN (<value>[, <value>...])
<identifier> HAVING <value_or_list>
<identifier> NOT HAVING <value_or_list>
<identifier> MATCH(...)
```

Values:

- String: `'frontend'`, `'/api/users'`.
- Integer: `200`, `500`.
- Null: `NULL`.
- Lists: `('frontend', 'backend')`, `(200, 500)`.

Logical composition:

- Parentheses have highest precedence.
- `AND` binds tighter than `OR`.
- Use parentheses for mixed `AND`/`OR` whenever natural language is ambiguous.

Examples:

```sql
WHERE service_id = 'webapp' AND status_code >= 500
WHERE service_id IN ('frontend', 'backend')
WHERE (status = 'error' OR status = 'warn') AND service = 'checkout'
WHERE tags HAVING ('region', 'prod')
```

## MATCH Full-Text Search

Use `MATCH` for text search in stream, measure, and trace tags/fields when indexed for text analysis. Do not use `MATCH` for `SHOW TOP` or `PROPERTY`.

Forms:

```sql
WHERE message MATCH('error')
WHERE http_url MATCH('/api/users', 'url')
WHERE message MATCH(('error', 'warning'), 'standard', 'OR')
WHERE operation_name MATCH(('GET', 'POST'), 'keyword')
```

Parameters:

- First parameter is one value or a parenthesized list.
- Optional analyzer: `'standard'`, `'simple'`, `'keyword'`, `'url'`.
- Optional operator for multiple values: `'AND'` or `'OR'`.

Use `"keyword"` style matching for exact terms, `"standard"` for free text, and `"url"` for URL/path fields.

## Streams

Streams query raw time-series elements such as logs and events.

```sql
SELECT <projection>
FROM STREAM <stream_name> IN <group>[, <group>...]
[ON <stage>[, <stage>...] STAGES]
TIME <time_condition>
[WHERE <criteria>]
[ORDER BY <field_or_TIME> [ASC|DESC] | ORDER BY ASC|DESC]
[WITH QUERY_TRACE]
[LIMIT <n>]
[OFFSET <n>]
```

Examples:

```sql
SELECT *
FROM STREAM logs IN default
TIME > '-30m'
WHERE message MATCH('error')
LIMIT 100
```

```sql
SELECT trace_id, service_id
FROM STREAM sw IN group1, group2
TIME BETWEEN '-2h' AND 'now'
WHERE service_id = 'webapp'
ORDER BY start_time DESC
LIMIT 100
```

## Measures

Measures query numerical time-series metrics. They support tag/field projection, aggregation, and grouping.

```sql
SELECT <expression> [AS <alias>][, ...]
FROM MEASURE <measure_name> IN <group>[, <group>...]
[ON <stage>[, <stage>...] STAGES]
[TIME <time_condition>]
[WHERE <criteria>]
[GROUP BY <expression_or_ordinal>[, ...]]
[HAVING <predicate>]
[ORDER BY <expression_or_alias> [ASC|DESC][, ...]]
[WITH QUERY_TRACE]
[LIMIT <n>]
[OFFSET <n>]
```

Aggregation functions:

- `SUM(field)`
- `MEAN(field)` or `AVG(field)`
- `COUNT(field)`
- `MAX(field)`
- `MIN(field)`

Measure-specific guidance:

- Use `GROUP BY` when the user asks for "by service", "per instance", "grouped by region", etc.
- Use `identifier::TAG` or `identifier::FIELD` when a key name is ambiguous.
- If the user asks for a raw metric value and does not ask for aggregation, use `SELECT *` or specific fields.
- If the user asks for average, sum, max, min, or count, use an aggregation projection and add `GROUP BY` only when a grouping dimension is requested.
- Use scalar functions only in measure SELECT queries. Math functions include `ABS`, `CEIL` (`CEILING`), `FLOOR`, `ROUND`, `POWER` (`POW`) and `SQRT`. String functions include `LOWER`, `UPPER`, `LENGTH`, `TRIM`, `SUBSTR` and `CONCAT`.
- Use `DATE_TRUNC(unit, time [, zone])` for calendar grouping, `DATE_PART(field, time [, zone])` for integer components and `TZ(time, zone)` for display. Supply unit, field and zone as string literals, bound string parameters or NULL. Omitted zones default to UTC. A filter such as `DATE_PART('hour', time) >= 9` still needs an independent time bound.
- Group by the expression or its SELECT ordinal. Use output aliases in `ORDER BY` only. To rank computed values, use `ORDER BY` and `LIMIT` in the measure SELECT. Reserve `AGGREGATE BY` for `SHOW TOP`.

Examples:

```sql
SELECT service, MEAN(response_time)
FROM MEASURE http_metrics IN metricsMinute
TIME > '-30m'
WHERE region = 'us-west'
GROUP BY service
```

```sql
SELECT status::TAG, status::FIELD
FROM MEASURE http_requests IN default
TIME > '-30m'
WHERE path = '/api/v1/users'
```

## Top-N

Use `SHOW TOP` for optimized measure ranking.

```sql
SHOW TOP <n>
FROM MEASURE <measure_name> IN <group>[, <group>...]
[ON <stage>[, <stage>...] STAGES]
TIME <time_condition>
[WHERE <simple_conditions>]
[AGGREGATE BY SUM|MEAN|AVG|COUNT|MAX|MIN]
[ORDER BY ASC|DESC]
[WITH QUERY_TRACE]
```

Examples:

```sql
SHOW TOP 10
FROM MEASURE service_latency IN production
TIME > '-30m'
WHERE http_method = 'GET'
AGGREGATE BY MEAN
ORDER BY DESC
```

```sql
SHOW TOP 5
FROM MEASURE endpoint_errors IN production
TIME BETWEEN '-24h' AND 'now'
WHERE status_code = '500'
AGGREGATE BY SUM
ORDER BY DESC
```

Top-N generation rules:

- "top N", "highest N", "largest N" -> `SHOW TOP N ... ORDER BY DESC`.
- "bottom N", "lowest N", "smallest N" -> `SHOW TOP N ... ORDER BY ASC`.
- Do not add `LIMIT` to `SHOW TOP`; the `TOP <n>` value is the result count.

## Properties

Properties query metadata/key-value records. They require group/resource names but do not require `TIME`.

```sql
SELECT <projection>
FROM PROPERTY <property_name> IN <group>[, <group>...]
[WHERE <criteria>]
[ORDER BY <field> [ASC|DESC] | ORDER BY ASC|DESC]
[WITH QUERY_TRACE]
[LIMIT <n>]
[OFFSET <n>]
```

Property criteria commonly use `ID`:

```sql
SELECT *
FROM PROPERTY server_metadata IN datacenter-1
WHERE ID = 'server-1a2b3c'
```

```sql
SELECT ip, region
FROM PROPERTY server_metadata IN datacenter-1
WHERE ID IN ('server-1', 'server-2')
LIMIT 10
```

## Traces

Traces query trace/span data. Use `SELECT ()` when the user wants trace records without projecting tags.

```sql
SELECT <projection>|()
FROM TRACE <trace_name> IN <group>[, <group>...]
[ON <stage>[, <stage>...] STAGES]
TIME <time_condition>
[WHERE <criteria>]
[ORDER BY <field_or_TIME> [ASC|DESC] | ORDER BY ASC|DESC]
[WITH <option>[, <option>]]  -- <option>: QUERY_TRACE or EXCLUDE_SPAN, each at most once
[LIMIT <n>]
[OFFSET <n>]
```

A TRACE query needs a scan entry point, and unlike the other resource types this is not optional. Supply either an `ORDER BY` on a sortable index rule (or `TIME`), or an `=`/`IN` filter on the trace ID tag. BanyanDB cannot plan a TRACE scan with neither and rejects the query at execution as an internal error, which surfaces as an opaque HTTP 500 rather than a message naming the missing clause. `WHERE status = 'error'` alone is not an entry point: only the trace ID tag counts.

The trace ID tag is named per schema by `trace_id_tag_name` (`trace_id` in the trace schemas BanyanDB ships), so read it from the schema rather than assuming it. Discover it through MCP before writing the query.

`WITH EXCLUDE_SPAN` (traces only) maps to `exclude_span`: the response keeps span IDs and projected tags but returns empty span bytes. It combines with `QUERY_TRACE` (`WITH QUERY_TRACE, EXCLUDE_SPAN`); repeating an option is a syntax error.

Examples:

```sql
SELECT ()
FROM TRACE sw_trace IN default
TIME > '-30m'
WHERE status = 'error'
ORDER BY start_time DESC
LIMIT 50
```

```sql
SELECT *
FROM TRACE sw_trace IN default
TIME > '-30m'
WHERE trace_id = 'abc123'
LIMIT 50
```

```sql
SELECT trace_id, operation_name
FROM TRACE zipkin_span IN default
TIME > '-30m'
WHERE operation_name MATCH(('GET', 'POST'), 'keyword')
ORDER BY timestamp_millis DESC
LIMIT 30
```

## Lifecycle Stages

Use lifecycle stage filtering when the user asks to query warm/cold/warn stages or explicitly names stages.

```sql
FROM STREAM sw IN default ON warn, cold STAGES
FROM MEASURE service_cpm IN metricsMinute ON (warn, cold) STAGES
FROM TRACE sw_trace IN default ON warn STAGES
SHOW TOP 10 FROM MEASURE service_latency IN production ON warn, cold STAGES TIME > '-30m'
```

## Query Trace

Append `WITH QUERY_TRACE` when the user asks for query execution debug/tracing details.

```sql
SELECT *
FROM STREAM logs IN default
TIME > '-30m'
WITH QUERY_TRACE
```

## ORDER BY and LIMIT

- Use `ORDER BY` only when the user asks for sorted, latest, earliest, highest, lowest, top, bottom, first, or last results.
- For "latest N" raw measure rows, use `ORDER BY time DESC LIMIT N`. For resources requiring an indexed sort key, use a known timestamp-like indexed field, for example `ORDER BY timestamp_millis DESC LIMIT N`.
- If no sortable field is known, prefer discovering schema/index information or omit `ORDER BY` rather than inventing a field.
- `TRACE` is the exception: omitting `ORDER BY` is only safe when the query filters the trace ID tag with `=` or `IN`. See [Traces](#traces).
- `LIMIT` is for result count, not time range.
- `OFFSET` is for pagination.
- For `SHOW TOP`, do not use `LIMIT`.

## Natural-Language Mapping Checklist

Before finalizing a query:

1. Choose the resource form. Use `STREAM` for logs, `TRACE` for spans, `PROPERTY` for metadata and `MEASURE` for metrics. Use `SHOW TOP` for native metric rankings and measure SELECT for computed rankings.
2. Determine group and resource name. If missing or ambiguous, call `list_groups_schemas`.
3. Add `TIME` for stream/measure/trace/topn queries unless a measure SELECT already supplies direct `WHERE time` bounds.
4. Add filters from user constraints as `WHERE`.
5. Add aggregation/grouping only when requested by words like average, sum, count, max, min, per, by, grouped by.
6. Add ordering and limit only when result count or sort direction is requested.
7. For `TRACE`, confirm the query has a scan entry point even if the user asked for no ordering: an `ORDER BY`, or a trace ID equality filter. Add `ORDER BY <sortable_rule> DESC` when neither is present.
8. Validate with `validate_bydbql` before execution.
