# Measure QL Catalog C1: Scalar Functions

Status: **design** — not implemented. Targets 0.13.0.

## 1. Motivation

Grouping endpoints by a normalized name, rounding an average and counting samples by calendar
month all need scalar expressions. [Catalog C1](../../0.12.0/measure-ql-gaps/README.md#remaining-gaps)
adds a function registry to the typed measure expression engine. The liaison evaluates a call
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
`HAVING` tests the unrounded value. Ordering uses the projected value.

## 2. Goals and non-goals

- Add one call syntax, one signature resolver and typed vector kernels for 15 functions and two
  aliases. Each call produces one scalar value per input row and preserves row selection.
- Reuse [Catalog B execution order](../../0.12.0/measure-ql-core-sql/README.md#4-planning-and-execution-order),
  parameter binding, constant evaluation, query memory accounting and result encoding.
- Keep calls local to measure SELECT. Existing stream, trace, property and TopN syntax stays intact.

Regex functions remain part of C1 and are **out of scope for the initial PRs**. Pattern compilation,
capture limits and replacement growth need a separate resource contract. Indexed `LIKE` and `ILIKE`
keep their current source-tag restrictions.

Other exclusions are runtime registration, user-defined functions, statistical aggregates (C2),
selectors (C3), relational operators, new decimal or time types, calendar rollups and new data-node
pushdown rules.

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
filter, a computed aggregate input or a new computed group key requires complete raw input.
Apply final pagination after the local operators. A scalar call on an aggregate result can retain
an eligible native reduction and run after the merge.

Keep `filterCannotFail` and `seriesScanExpressionSafe` conservative for calls. Deterministic
functions can fail, so skipping or reordering evaluation requires a separate proof.

### 3.3 Types, NULL and errors

`INT` is signed int64 and `DOUBLE` is float64. `numeric` accepts either. Only signatures that
require DOUBLE promote INT. Strings, booleans, arrays, bytes, timestamps and decimals receive no
implicit numeric conversion. Use `CAST(? AS DOUBLE)` with a string parameter on the existing wire.

All initial functions are strict. A NULL argument produces a typed NULL for that row. An omitted
optional argument selects its default. An explicit NULL never selects a default. Infer untyped
NULL from the signature, using INT for an unconstrained numeric input such as `ABS(NULL)`.
Validate all argument types even when another argument is NULL.

Reject unknown names, wrong arity, illegal argument shapes and incompatible types before scanning.
Evaluate value-dependent errors only on rows that reach the call. Strict NULL propagation makes
no promise of argument short-circuiting. Use `CASE` or `COALESCE` to guard a failing expression.

Invalid calls and value errors fail the query with `InvalidArgument`. Preserve `ErrInvalidExpression`
for expression failures and `ErrMemoryBudgetExceeded` for tracker exhaustion (`ResourceExhausted`).
Propagate cancellation and deadline errors unchanged.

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
| Bound plan | Fresh typed arguments, return types, output slots and execution clock. |
| Operator | Compiled kernels, masks, buffers, constant results and resolved time options. |

Both `Prepare` and the in-place `BindParams` walk `Args` from left to right. A variadic call does
not expand array parameters. Two occurrences of `?` have distinct identities even when their
values agree. Use `GROUP BY 1` to reuse a parameterized first SELECT expression.

`compileMeasureExpressionRecipe` resolves leaves in the current scope. At binding,
`ResolveExpression` resolves children first and dispatches calls through the registry.
`ResolvePredicate` accepts BOOLEAN and coerces untyped NULL to BOOLEAN NULL. Resolution is
idempotent because operators validate their inputs again. It never evaluates a function or
loads a time zone.

Keep the exact query text as the cache key and retain schema validation on hits. Rebind each
parameter before choosing its overload. The existing `EstimatedSize` walk must cover both syntax
and compiled recipes. Binding must leave both estimates unchanged. A literal-only query keeps
the existing cache bypass.

### 4.3 Vector kernels and constants

`expressionOperator.compile` selects a typed kernel once per node. Reuse `expressionVector`,
`expressionNode.buffer`, `expressionRows` and `expressionRow`. Pass the incoming selection mask
to children and write results at physical row indexes. Check cancellation periodically during
batch processing and long string scans. Avoid per-row registry lookups and argument boxing.

Reuse `expressionConstant` for deterministic subtrees without columns. On first use, evaluate a
single row and retain the scalar until the operator closes. A skipped branch performs no value
evaluation. A source `ConstColumn` can change between batches and cannot establish a query constant.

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

`digits` is an INT in `[-15, 15]`, defaulting to zero. Reject values outside that range. Negative
positions round to the left of the decimal point. `ROUND(-125, -1)` returns -130 and `ROUND(2.5)`
returns 3.0. For INT, nonnegative positions preserve the input. Use checked integer operations
for negative positions, including `MinInt64`, and reject overflow of the rounded result.
For DOUBLE, avoid overflow from intermediate scaling of a finite value. Rounding uses the stored
binary value and provides no exact decimal arithmetic guarantee.

Follow Go's IEEE-754 behavior for DOUBLE. `ABS(-0.0)` gives positive zero, `SQRT(-0.0)` preserves
negative zero, and `CEIL`, `FLOOR` and `ROUND` preserve NaN and both infinities. `ABS(-Inf)` gives
`+Inf`. `SQRT(-Inf)`, `SQRT(-1)` and `POWER(-2, 0.5)` give NaN. `POWER(0, 0)` gives 1.0.
`POWER(0, -1)` and `POWER(2, 1024)` give `+Inf`. Keep Catalog B comparison, ordering, grouping
and DISTINCT rules for NaN and signed zero.

### 5.2 Strings

| Call | Result | Semantics |
| --- | --- | --- |
| `LOWER(s)`, `UPPER(s)` | STRING | Apply Go Unicode case mappings without locale-specific rules. |
| `LENGTH(s)` | INT | Count Unicode code points. `LENGTH('Aé😀')` returns 3. |
| `TRIM(s [, chars])` | STRING | Strip Unicode whitespace at both ends by default. Explicit `chars` is a set of code points. An empty set leaves `s` unchanged. |
| `SUBSTR(s, start [, len])` | STRING | Use INT positions and lengths in code points. Omitted length takes the remaining suffix. |
| `CONCAT(s1, s2, ...)` | STRING | Join at least two STRING arguments in order. Any NULL yields NULL. |

All text arguments require valid UTF-8 STRING values. Reject malformed UTF-8. Count Go runes,
including each combining mark, without normalization or grapheme segmentation. Use explicit
`CAST` for other types and `COALESCE(s, '')` when a missing component should contribute no text.

`SUBSTR` starts at 1. Negative positions count from the end, with -1 selecting the last rune.
A zero or out-of-range start yields the empty string. Reject a negative length, return the empty
string for zero length and clamp a positive length to the available suffix. Check bounds before
negating a position or adding a length, including at the signed integer extremes.

| Expression | Result |
| --- | --- |
| `SUBSTR('abcdef', -2, 10)` | `'ef'` |
| `SUBSTR('abc', 0)`, `SUBSTR('abc', -4)` | `''` |
| `SUBSTR('abc', 1, -1)` | `InvalidArgument` |
| `CONCAT('api', NULL, '/v1')` | STRING NULL |

### 5.3 Date and time

| Call | Result | Semantics |
| --- | --- | --- |
| `DATE_TRUNC(unit, ts)` | TIMESTAMP | Start of the containing UTC calendar period. |
| `EXTRACT(field, ts)` | INT | UTC calendar component or whole Unix seconds. |
| `TZ(ts, zone)` | STRING | Format the same instant in the requested zone using RFC3339Nano with its UTC offset. |

`ts` requires TIMESTAMP. The other arguments accept a STRING literal, a bound scalar STRING
parameter or NULL. Reject per-row options. Each operator node resolves its option once, on the
first eligible row with non-NULL arguments. Unknown units, fields and zones are value errors.

- `DATE_TRUNC` accepts `second`, `minute`, `hour`, `day`, `week`, `month` and `year`. Weeks begin
  Monday at 00:00 UTC. Months and years begin on their first day at 00:00 UTC.
- `EXTRACT` accepts `year`, `month` (1–12), `day` (1–31), `hour` (0–23), `minute` (0–59),
  `second` (0–59), `dow` (Sunday 0 through Saturday 6) and `epoch`. Use `Time.Unix()` for
  `epoch` so the instant one nanosecond before the Unix epoch returns -1.
- Units and fields are case-insensitive. Zone names are case-sensitive. Accept `UTC` and IANA
  locations. Reject the empty string, `Local` and unknown names. Cache the `time.LoadLocation`
  result in the execution node. Never fall back to the host zone or keep an unbounded global
  cache of user input. Reject historical offsets with seconds that RFC3339 cannot represent.

```sql
SELECT DATE_TRUNC('month', time) AS month_start, COUNT(v) AS samples
FROM metrics.service
WHERE time >= ? AND time < ? AND EXTRACT('hour', time) >= 9
GROUP BY 1
ORDER BY month_start
LIMIT 12
```

`ExpressionTimestamp` stores signed int64 Unix nanoseconds. Check constructed calendar boundaries
with `expressionTimestampNanos` before conversion. Truncation can cross the lower bound even for
a valid input. Keep native time pruning on the existing millisecond lattice. Validate logical
types before lowering to int64 so `SUM(DATE_TRUNC('day', time))` requires an explicit numeric cast.

`TIME_BUCKET` groups the built-in time by fixed widths aligned to the Unix epoch. Its direct group
key can supply `DataPoint.timestamp` and qualify for native aggregation. `DATE_TRUNC` takes any
TIMESTAMP expression, works in raw projections and filters, and creates an ordinary computed key
when grouped. It never sets `TimeBucketWidth` or replaces the data point timestamp.

`TZ` is for display. At `2026-01-01T00:00:00Z`, `TZ(time, 'Asia/Shanghai')` returns
`2026-01-01T08:00:00+08:00`. Its STRING result cannot serve as a TIMESTAMP argument to
`DATE_TRUNC` or `EXTRACT`. Local calendar grouping is deferred.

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

The bydbctl measure name checker already walks `Args`. Keep function names and literal options
out of column resolution. `EXTRACT('hour', time) >= 9` alone does not satisfy the client's time
bound check. Update the MCP parser binary and query prompt together with the BydbQL user guide.

## 8. Verification and benchmarks

| Layer | Required evidence |
| --- | --- |
| Parser and binder | Same-name columns, aliases, nesting limits, wrong arity, unknown calls, parameter order in both binders and unchanged special forms. |
| Kernels | Exact types, values and NULLs on dense and selected rows. Cover numeric extremes, Unicode, leap days, pre-epoch values, DST transitions and invalid zones. |
| Planner | Assert scan projections, residual filters, group slots, aggregate input reuse, eligible native leaves and DISTINCT ordering restrictions. |
| Cache | Compare cold, warm and bypassed plans. Run concurrent bindings with different types and zones under the race detector. Check schema invalidation and stable template sizes. |
| Resources | Exercise skipped arms, changing constant columns, large strings, tiny budgets, cancellation and repeated close. Check tracker usage returns to baseline and a subsequent query succeeds. |
| End to end | Assert standalone and distributed Query RPC results, output containers and error codes. Check CLI unknown columns, MCP validation and parsed user-guide examples. |

Extend `BenchmarkExpressions` with an independent scalar reference for each result type. Validate
values before timing. Keep the existing 1, 1,024 and 65,536 row cases as regression controls.
Cover constant and selected calls, nested math, ASCII and multibyte text, growing concatenations,
calendar truncation and repeated time-zone formatting. Measure first-use zone loading separately.

Report ns/active-row, B/op, allocs/op, tracker peak and scalar evaluation counts. Require no full
vector for a scalar constant, no per-row heap allocation in numeric kernels and no per-row zone
loads. Compare `BenchmarkQLBPlanReuse` and representative distributed queries against the same
fixtures on the base revision. Report the cost of local grouping separately from kernel throughput.

## 9. Rollout phases

Submit each phase as a separate PR. Phases 2 through 4 can proceed independently.

| Phase | Deliverable | Depends on |
| --- | --- | --- |
| 0 | Design, function contracts and indexes | — |
| 1 | Registry, call syntax, binding, vector execution, ownership tests and baseline benchmarks | 0 |
| 2 | Math kernels, aliases and numeric boundary tests | 1 |
| 3 | String kernels, payload accounting and budget tests | 1 |
| 4 | Date and time kernels, zone reuse and calendar boundary tests | 1 |
| 5 | User guide, bydbctl and MCP coverage, integration results and benchmark comparison | 2, 3, 4 |

## 10. Open questions

1. **EXTRACT syntax.** Should the first release accept `EXTRACT('hour', ts)` or
   `EXTRACT(hour FROM ts)`? We recommend the comma form. It uses the shared argument parser
   and accepts a bound field name. The SQL form can later lower to the same call.
2. **CONCAT and NULL.** Should CONCAT propagate NULL or skip NULL arguments? We recommend
   strict propagation to preserve missing values. Callers can opt into skipping with `COALESCE`.
3. **TZ result.** Should TZ return an RFC3339Nano STRING or introduce a time-zone-aware type?
   We recommend STRING. It preserves the visible offset without changing comparison, grouping
   or response encoding for TIMESTAMP.
