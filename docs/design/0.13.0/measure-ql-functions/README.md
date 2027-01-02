# Measure QL scalar functions

**Implemented.** Measure SELECT supports 15 scalar functions and two aliases through a
shared registry, typed vector kernels and execution-specific binding. See the
[BydbQL guide](../../../interacting/bydbql.md#516-scalar-functions) for examples.

## 1. Motivation

Grouping endpoints by a normalized name, rounding an average and counting samples by calendar
month all need scalar expressions. The typed measure expression engine resolves calls
through a function registry. The liaison evaluates a call
on eligible rows. Each operator evaluates a constant subtree at most once.

```sql
SELECT LOWER(TRIM(endpoint)) AS route, ROUND(AVG(latency), 2) AS mean_latency
FROM metrics.service
WHERE time >= ? AND time < ?
GROUP BY 1
HAVING AVG(latency) > 10
ORDER BY mean_latency DESC
LIMIT 20
```

Here `LOWER` and `TRIM` run before grouping. The projection rounds the completed average, while
`HAVING` tests the unrounded value. Ordering uses the projected value. Because `LOWER(TRIM(endpoint))`
is a computed group key, the liaison must read complete raw input and hold the resulting groups
within the query's shared memory budget.

## 2. Goals and non-goals

- Add one call syntax, one signature resolver and typed vector kernels for 15 functions and two
  aliases. Each call produces one scalar value per input row and preserves row selection.
- Reuse [measure execution order](../../0.12.0/measure-ql-core-sql/README.md#4-planning-and-execution-order),
  parameter binding, constant evaluation, query memory accounting and result encoding.
- Keep calls local to measure SELECT. Existing stream, trace, property and TopN syntax stays intact.

Regex functions remain unsupported. Pattern compilation,
capture limits and replacement growth need a separate resource contract. Indexed `LIKE` and `ILIKE`
keep their current source-tag restrictions.

Other exclusions are runtime registration, user-defined functions, statistical aggregates,
selectors, relational operators, new decimal or time types, standard `EXTRACT(field FROM ts)`
syntax (reserved), calendar rollups and new data-node pushdown rules.

## 3. Language contract

### 3.1 Calls and names

```text
scalar_call ::= identifier "(" [expression ("," expression)*] ")"
```

Keep the Participle grammar for ordinary columns and aggregate calls. In the typed parser
(`pkg/bydbql/grammar_expression.go`), recognize an unquoted identifier followed by `(` after
handling special forms. Reuse `expressionParser.list` for arguments and the existing limits of
64 levels of nesting and 4,096 nodes per expression tree.

Function names are ASCII case-insensitive and contextual. `lower` can still name a column.
`LOWER(lower)` calls a function on that column. Keep quoted identifiers, dotted paths, `::TAG`,
`::FIELD` and the existing tokenization of `-` and `*` in identifiers.

| Existing construct | Contract preserved |
| --- | --- |
| `CASE`, `COALESCE` | Evaluate each arm only for rows that need it. |
| `CAST(x AS type)`, `x::type` | Keep explicit conversions and column qualifiers distinct. |
| `SUM`, `AVG`, `MEAN`, `COUNT`, `MIN`, `MAX` | Keep aggregate scope, nesting and `DISTINCT` checks, including where aggregates are forbidden. |
| `DECIMAL_FROM_SCALED` | Keep the dedicated `SUM` input with literal scale 0 through 18. |
| `TIME_BUCKET` | Keep the grouped time expression and optional fixed width. |
| `now()`, `INTERVAL` | Keep the time-comparison grammar and one captured clock per execution. |

### 3.2 Scope and planning

| Position | Evaluation and visibility |
| --- | --- |
| `WHERE` | Evaluate on raw rows. Only TRUE survives. SELECT aliases and aggregates are unavailable. |
| `GROUP BY` | Compute keys after filtering. Match the resolved grouping expression or use a positive SELECT ordinal. |
| Aggregate argument | `SUM(ABS(v))` computes an input column before local aggregation. |
| `HAVING` | Evaluate on completed groups and aggregates. SELECT aliases are unavailable. |
| `SELECT` | `ABS(SUM(v))` applies to the completed sum. Preserve the existing grouping checks. |
| `DISTINCT` | Deduplicate the visible projected tuple. |
| `ORDER BY` | Resolve output aliases first. With `DISTINCT`, keys must be derivable from visible output. |

A function over a source column does not establish an equivalent native predicate. Keep the full
residual filter and extract only independently necessary tag and time constraints. A residual
filter, a computed aggregate input or a computed group key requires complete raw input and counts
against the query memory budget. Apply final pagination after the local operators. A scalar call
on an aggregate result can retain an eligible native reduction and run after the merge.

In `GROUP BY`, `DATE_TRUNC` lowers to `TIME_BUCKET` when the two agree (see §5.3), preserving
native aggregation pushdown. All other `DATE_TRUNC` groupings stay computed keys on the liaison.

Keep `filterCannotFail` and `seriesScanExpressionSafe` conservative for calls. Deterministic
functions can fail, so skipping or reordering evaluation requires a separate proof.

### 3.3 Types, NULL, argument variability and errors

`INT` is signed int64 and `DOUBLE` is float64. `numeric` accepts either. Only signatures that
require DOUBLE promote INT. Strings, booleans, arrays, bytes, timestamps and decimals receive no
implicit numeric conversion. Use `CAST(? AS DOUBLE)` with a string parameter on the existing wire.

All initial functions except `CONCAT` are strict: a NULL argument produces a typed NULL for that
row. `CONCAT` skips NULL arguments (see §5.2). An omitted optional argument selects its default; an
explicit NULL never selects a default. Infer untyped NULL from the signature, using INT for an
unconstrained numeric input such as `ABS(NULL)`. Validate all argument types even when another
argument is NULL.

Argument variability is fixed per parameter:

| Parameter class | Allowed expressions | Validation stage |
| --- | --- | --- |
| Primary value inputs (`x`, `y`, `s`, `s1..sn`, `ts`) | Any matching-type expression (per-row) | Type at bind; value errors on reached rows. |
| Dynamic option inputs (`ROUND` `digits`, `TRIM` `chars`, `SUBSTR` `start` and `len`) | Any matching-type expression (per-row) | Check types at bind. Check bounds as described below. |
| Static date/time options (`DATE_TRUNC` `unit` and `zone`, `DATE_PART` `field` and `zone`, `TZ` `zone`) | STRING literal, bound scalar STRING parameter, or NULL only | Shape, type, option name and IANA zone validated at bind time before scanning. |

For ROUND digits and SUBSTR length, check integer literals and bound parameters at bind
time, including unary signs. Check other expressions only on rows that reach the call.
This includes constant expressions such as `8 + 8` or `CAST('-1' AS INT)`. An unchosen
CASE branch skips their evaluation but cannot hide an invalid literal or static option.

Reject unknown names, wrong arity, illegal argument shapes, incompatible types and invalid static
options before scanning, so queries over empty time ranges still fail immediately. Evaluate
row-dependent value errors only on rows that reach the call. Strict NULL propagation makes no
promise of argument short-circuiting. Use `CASE` or `COALESCE` to guard a failing expression.

Invalid calls and value errors fail the query with `InvalidArgument`. Preserve `ErrInvalidExpression`
for expression failures and `ErrMemoryBudgetExceeded` for tracker exhaustion (`ResourceExhausted`).
Propagate cancellation and deadline errors unchanged.

### 3.4 Dialect baseline

Measure QL uses **PostgreSQL** as the dialect baseline for scalar functions. Deliberate deviations from PostgreSQL are limited to the following:

| Area | PostgreSQL behavior | Measure QL contract and reason |
| --- | --- | --- |
| `ABS`, `CEIL`, `FLOOR`, `ROUND` return type | `CEIL`/`FLOOR`/`ROUND` often return `numeric` or `double precision`; `ROUND(x, digits)` requires `numeric`. | Preserve `INT` for `INT` inputs and allow `ROUND(DOUBLE, digits)` directly. Measure QL has no general `NUMERIC` type and preserves 64-bit integer precision. |
| `ROUND(DOUBLE)` tie-breaking | `round(float8)` rounds ties to even (`round(2.5::float8) = 2`). | Rounds ties away from zero (`ROUND(2.5) = 3.0`), matching `ROUND(INT, digits)` and Go `math.Round`. |
| `TRIM(s [, chars])` | Uses `btrim(s, chars)` or `TRIM(BOTH chars FROM s)`. | Uses the two-argument comma form `TRIM(s, chars)` through the shared call parser instead of adding `BOTH ... FROM` syntax. |
| `DATE_PART` return type | Returns `double precision` (fractional `second`, `millisecond`, `epoch`). | Returns `INT` (whole units) so integer comparisons and grouping avoid floating-point noise. |
| `CONCAT` argument types | Accepts `any` via implicit text conversion. | Requires explicit `STRING` arguments (use `CAST`), keeping Measure QL's no-implicit-coercion rule. |
| `TZ(ts, zone)` | Uses `AT TIME ZONE` and `timestamptz`. | Display-only helper returning an RFC3339Nano `STRING`, avoiding a new `TIMESTAMPTZ` logical type while `DATE_TRUNC`/`DATE_PART` accept an optional `zone`. |

`EXTRACT` is intentionally reserved for the standard `EXTRACT(field FROM ts)` grammar rather than
shipping a non-standard comma form.

## 4. Registry and execution

### 4.1 Function identity

Define a read-only `FunctionRegistry` in `pkg/query/ql`. Build it once and reject duplicate names,
alias collisions and conflicts with existing special forms or aggregates. Each entry supplies a
canonical identity, aliases, arity bounds, argument constraints, a type resolver and a kernel
constructor. All initial entries are deterministic.

Represent a call in `GrammarExpression` and `ql.Expression` with `Op = "call"`, a function identity
and the existing ordered `Args`. Normalize case and aliases before building `measureExpression`
recipes. `CEILING(v)` and `CEIL(v)` must match the same group key. The planner compares recipes
structurally when matching groups, sharing aggregate inputs and reusing visible sort expressions.
Keep closures and mutable objects out of those recipes.

### 4.2 Binding and plan reuse

Follow the existing [template and execution lifetimes](../../0.12.0/measure-ql-core-sql/plan-reuse.md#2-reusable-template-versus-execution-instance).

| Owner | State |
| --- | --- |
| `PreparedStatement` | Syntax tree and positional placeholder specifications in textual order. |
| `MeasureTemplate` | Immutable call identities, child recipes, parameter indexes and schema dependencies. |
| Bound plan | Fresh typed arguments, return types, validated static options, lowered `time_bucket` group keys, output slots and execution clock. |
| Operator | Compiled kernels, masks, buffers, constant results and loaded `*time.Location` instances. |

Both `Prepare` and the in-place `BindParams` walk `Args` from left to right. A variadic call does
not expand array parameters. Two occurrences of `?` have distinct identities even when their
values agree. Use `GROUP BY 1` to reuse a parameterized first SELECT expression.

`compileMeasureExpressionRecipe` resolves leaves in the current scope. At binding,
`ResolveExpression` resolves children first and dispatches calls through the registry, validating
argument types, literal and bound parameter limits for ROUND and SUBSTR (§3.3),
static date/time option names (`unit`, `field`) and IANA zone names before any scan starts.
`ResolvePredicate` accepts BOOLEAN and coerces untyped NULL to BOOLEAN NULL. Resolution is
idempotent because operators validate their inputs again; it never evaluates row-dependent
expressions. Load `*time.Location` once per bound call (never into `MeasureTemplate` or a global
cache) and attach it to the execution node.

Keep the exact query text as the cache key and retain schema validation on hits. Rebind each
parameter before choosing its overload or lowering `DATE_TRUNC` to `TIME_BUCKET`. The existing
`EstimatedSize` walk must cover both syntax and compiled recipes. Binding must leave both estimates
unchanged. A literal-only query keeps the existing cache bypass.

### 4.3 Vector kernels and constants

`expressionOperator.compile` selects a typed kernel once per node. Reuse `expressionVector`,
`expressionNode.buffer`, `expressionRows` and `expressionRow`. Pass the incoming selection mask
to children and write results at physical row indexes. Check cancellation periodically during
batch processing and long string scans. Avoid per-row registry lookups and argument boxing.

Reuse `expressionConstant` for deterministic subtrees without columns. On first use, evaluate a
single row and retain the scalar until the operator closes. A skipped branch performs no value
evaluation (static option errors are still rejected at bind time). A source `ConstColumn` can
change between batches and cannot establish a query constant.

`ScalarEvaluations` counts non-leaf constant nodes. `ABS(?)` bound to -5 counts once across batches.
`ABS(-5)` also has a separate unary minus node and counts twice.

## 5. Initial function catalog

### 5.1 Math

| Call | Result | Semantics |
| --- | --- | --- |
| `ABS(x)` | Same numeric type as `x` | Absolute value. `ABS(MinInt64)` raises integer overflow. |
| `CEIL(x)`, `CEILING(x)` | Same numeric type as `x` | Round toward positive infinity. INT is unchanged. |
| `FLOOR(x)` | Same numeric type as `x` | Round toward negative infinity. INT is unchanged. |
| `ROUND(x [, digits])` | Same numeric type as `x` | Round to the nearest decimal position, with ties away from zero. |
| `POWER(x, y)`, `POW(x, y)` | DOUBLE | Promote both numeric inputs to DOUBLE and apply Go `math.Pow`. |
| `SQRT(x)` | DOUBLE | Promote the numeric input to DOUBLE and apply Go `math.Sqrt`. |

`digits` is an INT in `[-15, 15]`, defaulting to zero, and may vary per row. Reject out-of-range
values at bind time for literal or bound `digits` with optional unary signs, and on reached rows otherwise.
Negative positions round to the left of the decimal point: `ROUND(-125, -1)` returns -130 and
`ROUND(2.5)` returns 3.0. For INT, nonnegative positions preserve the input; use checked integer
operations for negative positions, including `MinInt64`, and reject overflow of the rounded result.

For DOUBLE, use `math.Round` when `digits == 0`. For nonzero `digits` on finite values, do **not**
compute `math.Round(x*10^d)/10^d`: binary scaling can overflow or push a value across the `.5`
boundary. Instead, format the shortest decimal representation with
`strconv.AppendFloat(buf[:0], x, 'e', -1, 64)` into a stack buffer, apply ties-away-from-zero
rounding directly on the decimal digits, convert the slice without allocation (for example via
`unsafe.String`) and parse back with `strconv.ParseFloat` (preserving the sign of zero). This keeps
zero per-row heap allocations and avoids scaling drift, while results remain IEEE-754 binary64
without exact decimal arithmetic guarantees.

Follow Go's IEEE-754 behavior for DOUBLE. `ABS(-0.0)` gives positive zero, `SQRT(-0.0)` preserves
negative zero, and `CEIL`, `FLOOR` and `ROUND` preserve NaN and both infinities. `ABS(-Inf)` gives
`+Inf`. `SQRT(-Inf)`, `SQRT(-1)` and `POWER(-2, 0.5)` give NaN. `POWER(0, 0)` gives 1.0.
`POWER(0, -1)` and `POWER(2, 1024)` give `+Inf`. Keep existing comparison, ordering, grouping
and DISTINCT rules for NaN and signed zero.

### 5.2 Strings

| Call | Result | Semantics |
| --- | --- | --- |
| `LOWER(s)`, `UPPER(s)` | STRING | Apply Go Unicode case mappings without locale-specific rules. |
| `LENGTH(s)` | INT | Count Unicode code points. `LENGTH('Aé😀')` returns 3. |
| `TRIM(s [, chars])` | STRING | Strip Unicode whitespace at both ends by default. Explicit `chars` (may vary per row) is a set of code points; an empty set leaves `s` unchanged. |
| `SUBSTR(s, start [, len])` | STRING | PostgreSQL 1-based code-point substring; `start` and `len` are INT and may vary per row. Omitted `len` takes the suffix from `max(start, 1)`. |
| `CONCAT(s1, s2, ...)` | STRING | Join at least two STRING arguments in order, skipping NULL arguments. All-NULL inputs yield `''`. |

All text arguments require valid UTF-8 STRING values. Protobuf string fields already enforce valid
UTF-8 on write, so rejecting malformed UTF-8 in string kernels is a defensive check against corrupt
inputs or non-Protobuf fixtures. Count Go runes, including each combining mark, without
normalization or grapheme segmentation. Use explicit `CAST` for non-STRING types.

`SUBSTR` follows PostgreSQL `substr(text, int [, int])`. Positions are 1-based in code points.
Reject a negative `len` (at bind time for literals and bound parameters with optional unary signs, and on reached rows
otherwise) and return `''` for `len == 0`. When `start < 1`, the requested half-open window
`[start, start + len)` starts before position 1 and returns only its overlap with `[1, runeLen]`;
when `len` is omitted, extraction begins at `max(start, 1)` through the end of `s`. Compute
`start + len` with checked/clamped bounds so signed integer extremes never overflow.

| Expression | Result |
| --- | --- |
| `SUBSTR('abcdef', 2, 3)` | `'bcd'` |
| `SUBSTR('abcdef', 0, 3)`, `SUBSTR('abcdef', -1, 4)` | `'ab'` |
| `SUBSTR('abcdef', 0)`, `SUBSTR('abcdef', -5)` | `'abcdef'` |
| `SUBSTR('abcdef', -1, 2)`, `SUBSTR('abcdef', 10)` | `''` |
| `SUBSTR('abc', 1, -1)` | `InvalidArgument` |
| `CONCAT('api', NULL, '/v1')` | `'api/v1'` |
| `CONCAT(NULL, NULL)` | `''` |

### 5.3 Date and time

| Call | Result | Semantics |
| --- | --- | --- |
| `DATE_TRUNC(unit, ts [, zone])` | TIMESTAMP | Start of the containing calendar period in `zone` (default `'UTC'`). |
| `DATE_PART(field, ts [, zone])` | INT | Calendar component in `zone` (default `'UTC'`) or whole Unix seconds. |
| `TZ(ts, zone)` | STRING | Format the same instant in `zone` using RFC3339Nano with its UTC offset. |

`ts` requires TIMESTAMP. `unit`, `field` and `zone` accept only a STRING literal, a bound scalar
STRING parameter or NULL; reject per-row expressions at bind time. Validate non-NULL `unit`,
`field` and `zone` at bind time before scanning so an invalid option fails even over an empty time
range. Explicit NULL options follow strict NULL propagation and yield typed NULL on evaluated rows.

- `DATE_TRUNC` accepts `second`, `minute`, `hour`, `day`, `week`, `month` and `year`. Weeks begin
  Monday at 00:00 in `zone`; months and years begin on their first day at 00:00 in `zone`. For
  `second`, `minute` and `hour` in a non-UTC zone, subtract the sub-unit remainder in the instant's
  offset so fall-back repeated hours stay in the same offset; for `day`, `week`, `month` and `year`,
  normalize local midnight to the first instant of that calendar period in `zone` (at the transition
  instant when midnight is skipped, and the earlier occurrence when midnight is repeated).
- `DATE_PART` accepts `year`, `quarter` (1–4), `month` (1–12), `week` (ISO-8601 week 1–53),
  `day` (1–31), `doy` (1–366), `dow` (Sunday 0 through Saturday 6), `hour` (0–23), `minute` (0–59),
  `second` (0–59), `millisecond` (0–59999: `second * 1000 + ts.Nanosecond()/1e6`, matching
  PostgreSQL) and `epoch` (`Time.Unix()`, so one nanosecond before the Unix epoch returns -1).
  Calendar fields are evaluated in `zone` (default `'UTC'`); `epoch` is zone-independent, while a
  supplied `zone` is still validated at bind time and an explicit NULL `zone` yields INT NULL.
- Units and fields are case-insensitive. Zone names are case-sensitive. Accept `UTC` and IANA
  locations. Reject the empty string, `Local` and unknown names. Load `time.LoadLocation` once at
  bind time and cache it in the execution node. Never fall back to the host zone or keep an
  unbounded global cache of user input. Reject historical offsets with seconds that RFC3339 cannot
  represent in `TZ`.

```sql
-- Calendar month grouping (liaison computed key; reads complete raw input within query budget):
SELECT DATE_TRUNC('month', time, 'Asia/Shanghai') AS month_start, COUNT(v) AS samples
FROM metrics.service
WHERE time >= ? AND time < ? AND DATE_PART('hour', time, 'Asia/Shanghai') >= 9
GROUP BY 1
ORDER BY month_start
LIMIT 12

-- UTC day grouping can use TIME_BUCKET('1d') when the aggregate is eligible for pushdown.
SELECT DATE_TRUNC('day', time) AS day_start, COUNT(v) AS samples
FROM metrics.service
WHERE time >= ? AND time < ?
GROUP BY 1
ORDER BY day_start
LIMIT 31
```

`ExpressionTimestamp` stores signed int64 Unix nanoseconds. Check constructed calendar boundaries
with `expressionTimestampNanos` before conversion. Truncation can cross the lower bound even for
a valid input. Keep native time pruning on the existing millisecond lattice. Validate logical
types before lowering to int64 so `SUM(DATE_TRUNC('day', time))` requires an explicit numeric cast.

**Lowering UTC `DATE_TRUNC` to `TIME_BUCKET`.** `TIME_BUCKET` groups the built-in `time` column
by fixed widths aligned to the Unix epoch using Euclidean floor, which matches UTC `DATE_TRUNC`
for `second` (`1s`), `minute` (`1m`), `hour` (`1h`) and `day` (`1d`), including pre-epoch values.
Keep `DATE_TRUNC` in `MeasureTemplate` so structural group matching (`SELECT` vs `GROUP BY`) and
parameterized units (`DATE_TRUNC(?, time)`) work uniformly. During `bindAggregate`, when a group
key is `DATE_TRUNC(unit, time)` or `DATE_TRUNC(unit, time, 'UTC')` with `unit` in
`{second, minute, hour, day}`, its timestamp input is the built-in `time` column, and no
`TIME_BUCKET` is already present in `GROUP BY`, lower only the **first** eligible `DATE_TRUNC`
group key to `Op = "time_bucket"` and set `TimeBucketWidth` and `TimeBucketIndex` so
`bindNativeAggregate` retains native pushdown; any additional lowerable `DATE_TRUNC` keys in the
same `GROUP BY` stay ordinary liaison computed keys (which also keeps the query on the local
aggregation path). Lowering is purely an execution optimization and must preserve the same response
shape as non-lowered `DATE_TRUNC`: mark the lowered `AggregatePlan` so `aggregateOperator`,
`nativeAggregateOperator` and `distinctBucketOutput` do not emit the synthetic `RoleTimestamp`
`time` column (`DataPoint.timestamp`), returning projected bucket values in `__ql` timestamp tags
just like `DATE_TRUNC('week', time)` or zoned `DATE_TRUNC`. `week` (Monday-anchored rather than
Unix-epoch Thursday-anchored), `month`, `year`, any non-UTC `zone`, non-`time` timestamp
expressions, raw projections, filters and queries that already specify `TIME_BUCKET` remain
ordinary liaison evaluations without native bucket pushdown.

`TZ` is for display. At `2026-01-01T00:00:00Z`, `TZ(time, 'Asia/Shanghai')` returns
`2026-01-01T08:00:00+08:00`. Its STRING result cannot serve as a TIMESTAMP argument to
`DATE_TRUNC` or `DATE_PART`; use `DATE_TRUNC(unit, time, zone)` and `DATE_PART(field, time, zone)`
directly for local-time grouping and extraction.

## 6. Memory ownership and concurrency

Use the query's shared `vectorized.MemoryTracker`. Check size arithmetic and call `op.reserve`
before allocation. A failure aborts the query. Never allocate the result first to discover its cost.

| Allocation | Owner and release point |
| --- | --- |
| Nodes, masks, argument scratch and vector capacity | Operator. Charge replacement capacity before releasing the old buffer. Release remaining capacity on close. |
| Batch string payloads | Add reserved bytes to `payloadBytes`. Clear borrowed references and release the charge in `clearBatch` before the next pull. |
| Memoized string results | Keep the reservation outside the batch payload total until operator close. |
| Group keys, DISTINCT tuples and sort candidates | Downstream operators own and charge any data retained beyond the input batch. |
| Response encoding | Preserve final serialization checks, including repeated constant payloads for every active row. |

Compute CONCAT length with checked addition. For case conversion, allow for UTF-8 byte growth.
Reserve a checked upper bound for output capacity and temporary storage. Bound each value by the
remaining query budget and the representable allocation size. Scan rune boundaries directly.
Avoid full rune copies and prevent small substrings from retaining large input buffers across pulls.

Only the registry and immutable templates are shared across executions. Never mutate a borrowed
input. Release all owned reservations and close the source exactly once on success, failure or
cancellation. Tracker release follows the existing admission lease policy.

## 7. Compatibility and clients

Keep the [wire contract](../../0.12.0/bydbql-plan-cache/README.md#8-compatibility), native requests,
authorization checks, frame versions and persisted formats unchanged. Computed numbers and strings
use named fields. Computed timestamps use timestamp tags in `__ql`. Preserve duplicate-name checks,
hidden slot removal and raw-row metadata. Clients must target a liaison that supports the new syntax.

The bydbctl measure name checker walks `Args`. Only column references participate in
name resolution. `DATE_PART('hour', time) >= 9` alone does not satisfy the client's time
bound check. The MCP validator uses the shared Go parser and checks syntax only. The liaison
resolves function signatures and validates bound values.

## 8. Verification and benchmarks

| Layer | Required evidence |
| --- | --- |
| Parser and binder | Same-name columns, aliases, nesting limits, wrong arity, unknown calls, parameter order in both binders, unchanged special forms, bind-time rejection of invalid `unit`/`field`/`zone` and invalid literal or bound `digits` or `len` even on empty ranges. Check compound expressions only on reached rows. |
| Kernels | Exact types, values and NULLs on dense and selected rows. Cover numeric extremes, `ROUND` tie and near-tie oracles (`ROUND(2.5)=3.0`, `ROUND(-2.5)=-3.0`, `ROUND(0.125, 2)=0.13`, `ROUND(-0.125, 2)=-0.13`, `ROUND(1.005, 2)=1.01`, `ROUND(0.145, 2)=0.15`, `ROUND(math.Nextafter(1.005, 0), 2)=1.00`, `ROUND(-0.1, 0)=-0.0`, `ROUND(1e308, 2)=1e308`), per-row `digits`/`chars`/`start`/`len`, PostgreSQL `SUBSTR` `start <= 0` overlap, `CONCAT` NULL skipping and all-NULL `''`, Unicode, leap days, pre-epoch values, `DATE_PART` (`doy`/`quarter`/`week`/`millisecond`, UTC and zoned, plus bind-time zone validation on `epoch`), `DATE_TRUNC(..., zone)` across DST gaps/overlaps and non-hour offsets, and invalid zones. |
| Planner | Assert scan projections, residual filters, group slots, UTC `DATE_TRUNC` lowering to `TIME_BUCKET` for `second`/`minute`/`hour`/`day` (including parameterized units and first-only lowering when multiple lowerable keys appear in `GROUP BY`), identical `__ql` timestamp-tag response shape without `DataPoint.timestamp` between lowered and non-lowered `DATE_TRUNC`, non-lowering for `week`/`month`/`year`/non-UTC `zone`, aggregate input reuse, eligible native leaves and DISTINCT ordering restrictions. |
| Cache | Compare cold, warm and bypassed plans. Run concurrent bindings with different types, units and zones under the race detector. Check schema invalidation and stable template sizes. |
| Resources | Exercise skipped arms, changing constant columns, large strings, tiny budgets, cancellation and repeated close. Check tracker usage returns to baseline and a subsequent query succeeds. |
| End to end | Assert standalone and distributed Query RPC results, output containers and error codes. Check CLI unknown columns, MCP validation and parsed user-guide examples. |

Extend `BenchmarkExpressions` with an independent scalar reference for each result type. Validate
values before timing. Keep the existing 1, 1,024 and 65,536 row cases as regression controls.
Cover constant and selected calls, nested math, `ROUND` with nonzero `digits`, ASCII and multibyte
text, growing concatenations, UTC and zoned calendar truncation, and repeated time-zone formatting.
Measure bind-time zone loading separately from per-batch execution.

Report ns/active-row, B/op, allocs/op, tracker peak and scalar evaluation counts. Require no full
vector for a scalar constant, no per-row heap allocation in numeric kernels (including `ROUND` with
nonzero `digits`) and no per-row zone loads. Compare `BenchmarkQLBPlanReuse` with scalar-function
workloads and report local grouping cost (`BenchmarkGroupExpressions`) separately from kernel
throughput; end-to-end standalone and distributed execution paths are verified by the shared RPC
integration suite, while full multi-node `querybench` runs remain in the dedicated distributed
benchmark harness rather than being duplicated here.

## 9. Client compatibility

Rebuild the MCP validator with the same BydbQL grammar used by the target liaison.
The [MCP tools](../../../operation/mcp/inspector.md) describe validation and execution
separately. A successful syntax check does not guarantee that a call will bind against
the selected measure. Clients should read computed timestamp tags even when the grouped
result has no data-point timestamp.
