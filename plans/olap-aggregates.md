# OLAP aggregates

Status: design approved by the release lead on 2026-11-30 for `0.3.0`. Server: Sol agent `rel-agg-server`.
Python and TypeScript clients: Opus agent `rel-agg-orm`. Both build against the wire contract below.

Dashboards need "revenue by country", "orders per day" or "average latency" without pulling up to 10,000 rows into
the client. This adds grouping and five aggregate functions to the existing OLAP query path. It is the smallest
useful surface. Joins, HAVING, expressions inside aggregates, distinct counts and time bucketing are out of scope.

## Client surface

Python:

```python
from nabedra import agg, col

rows = (
    orders.where(col("amount") > 0.0)
    .group_by("country", "status")
    .aggregate(
        revenue=agg.sum("amount"),
        orders=agg.count(),
        avg_amount=agg.avg("amount"),
        first_id=agg.min("id"),
        last_id=agg.max("id"),
    )
    .order_by("revenue", desc=True)
    .limit(20)
    .collect()
)
# [{"country": "ES", "status": "paid", "revenue": 1234.5, "orders": 10, "avg_amount": 123.45,
#   "first_id": "o-001", "last_id": "o-917"}, ...]
```

TypeScript:

```ts
import { agg, col } from "nabedra";

const rows = await orders
  .where(col("amount").gt(0))
  .groupBy("country", "status")
  .aggregate({ revenue: agg.sum("amount"), orders: agg.count(), avgAmount: agg.avg("amount") })
  .orderBy("revenue", true)
  .limit(20)
  .collect();
```

- `agg.count()`, `agg.sum(column)`, `agg.avg(column)`, `agg.min(column)`, `agg.max(column)` build immutable
  aggregate specs. They make no requests.
- `group_by(*columns)` and `aggregate(**named)` return new queries. Like `select`, `order_by` and `limit`, a
  repeated call replaces the previous setting. `Table` gets both as shortcuts, like its other builders.
- The client validates what it can before sending: known columns, function and column types, unique output names,
  `order_by` naming an output column, at least one aggregate when `group_by` is set, no `select` together with
  `aggregate`. Order-dependent checks (for example `group_by` without `aggregate`) run at the terminal call,
  because builders can be called in any order. Errors are the ORM's existing `ValidationError`.
- `collect()` returns the aggregated rows. `count()` returns the number of groups after `limit`. `explain()` shows
  the aggregate step.

## Wire contract

`Query` (in `server/protocol/src/protocol.rs`, used by `query.collect`, `query.count` and `query.explain`) gains
two required, nullable fields, next to `select`, `filter`, `order_by` and `limit`:

```json
{
  "select": null,
  "filter": {"op": "gt", "column": "amount", "value": 0.0},
  "group_by": ["country", "status"],
  "aggregates": [
    {"name": "revenue", "fn": "sum", "column": "amount"},
    {"name": "orders", "fn": "count", "column": null},
    {"name": "avg_amount", "fn": "avg", "column": "amount"}
  ],
  "order_by": {"column": "revenue", "desc": true},
  "limit": 20
}
```

This is a breaking wire change (allowed: no users yet). Clients always send both fields; `null` means absent.

Validation (server, `Query::validate_structure` and `Query::validate`, error code `validation_error`, HTTP 400, unless stated):

| Rule | |
| --- | --- |
| `aggregates` | `null` or 1 to 64 entries. `name` is a valid identifier, unique among aggregates and group keys. `fn` is one of `count`, `sum`, `avg`, `min`, `max`. `column` is `null` for `count` and a schema column for the others. |
| `group_by` | `null` or 1 to 16 unique schema columns of any type. Not empty. Requires `aggregates`. |
| `select` | Must be `null` when `aggregates` is set. |
| types | `sum` and `avg` take `int64` or `float64`. `min` and `max` take `int64`, `float64` or `utf8`. `bool` columns can only be group keys. |
| `order_by` | With `aggregates`, it names a group key or an aggregate name. Without, unchanged. |

## Semantics

- Row filtering (`filter`) happens before grouping. `limit` and `order_by` apply to groups.
- Result row: the group keys, then the aggregates, in request order, as a JSON object.
- Result types: `count` is int64. `sum` keeps the column type: int64 accumulates in i128 and fails with
  `limit_exceeded` ("sum exceeds int64") when the final value leaves i64; float64 sums are f64. `avg` is float64
  (computed as the exact i128 sum divided by the count for int64). `min` and `max` keep the column type. Strings
  compare by Unicode code point (byte order of UTF-8), like the existing `order_by`.
- Groups: rows with equal key values form one group. Float keys use the existing comparison, so `-0.0` and `0.0`
  are one group, returned as `0.0`.
- Without `group_by`, the result is exactly one row, also for empty input: `count` 0, `sum` 0 (or 0.0), and
  `avg`, `min`, `max` are JSON `null`. This is the only place a result value can be `null`. Clients type aggregate
  rows as `Scalar | None` values.
- Order: without `order_by`, groups come in ascending group-key order (lexicographic over the key columns in
  `group_by` order). With `order_by`, ties break by that same group-key order. `null` sorts first (it can only
  occur in the single-row global case).
- Determinism: a float sum or avg is reproducible for the same data and partition layout. Each partition
  accumulates in its scan order, and partials merge in ascending partition order.
- Limits: the existing collect limits apply to the aggregated result (10,000 rows, 8 MiB); more groups without a
  smaller `limit` fail with `limit_exceeded`, as an oversized plain collect does. The group table is charged to
  the existing per-request memory accounting.

## Execution

Each partition scan applies the filter and folds its rows into a partial group table
(`BTreeMap<GroupKey, Vec<Partial>>`, where `Partial` holds the count, the sum (i128 or f64), the min and the max).
Partials, not rows, travel to where results are combined today (the coordinator for distributed queries). The
combiner merges partials in partition order, finalizes the values, sorts, applies `limit`, and returns rows.
`count()` returns the number of finalized groups after `limit`.

OLTP shares the protocol type. It rejects any query with `aggregates` or `group_by` set with `validation_error`
("aggregates are only supported by the OLAP engine"), and its ORM docs say so.

## Tests

- Server: partial fold and merge (empty input, one and many partitions, ties, i64 overflow, floats, `-0.0`,
  strings), validation errors, an engine test across several partitions against a naive reference, and the OLTP
  rejection.
- Clients: builder validation and wire encoding against the contract above, in both ORMs. An end-to-end test
  through the Python ORM against a real OLAP server, and a seeded differential test (a few hundred random
  aggregate queries over random data, compared with a plain Python computation).
