/**
 * Aggregate functions for OLAP queries. Building an aggregate makes no request.
 *
 *     orders.groupBy("country").aggregate({ revenue: agg.sum("amount"), orders: agg.count() })
 *
 * The query checks the column's existence and type when the aggregate is attached. Aggregates are supported
 * by the OLAP engine only.
 * @module
 */
export { Aggregate, avg, count, max, min, sum, type AggregateFunction } from "../agg.js"
