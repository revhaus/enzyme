# Observability

Nothing here runs on the query path: the explain report is computed only when a plan is explained or
rendered, and the SQL metrics are set once per build on the driver.

## EXPLAIN (Spark 4)

Register the explain provider (it is a Spark SQL conf, so it can also be set per session):

```
spark.sql.extendedExplainProviders=io.github.revhaus.enzyme.EnzymeExplainGenerator
```

`EXPLAIN`, `Dataset.explain()` and the plan description in the SQL tab of the UI then end with a block
`== Extended Information (Enzyme) ==`. For every broadcast hash join it says:

- after the broadcast has run: whether the compact relation was built (class, index kind: `perfect hash`,
  `dense`, `dense (stride N)`, `dense direct` or `dense direct + presence bitmap` (no dense table, see
  `dense.direct.enabled`; a dense build that could have had direct records says why it kept the table, e.g.
  `dense (direct records not used: 1.12x the dense table's size at density 0.48)`), how the key is indexed,
  how the values are kept, keys, rows, size, the estimated size of Spark's built-in relation for the same
  rows, build time), or Spark's built-in relation with the fallback reason (`minRows`, `perfectHash`,
  `arenaTooLarge`, `unitTooLarge`, `groupTooLarge`, ...);
- before it has run: `compact mode; not built yet` (without AQE) or `pending` (with AQE the mode is swapped
  when the broadcast stage is created), with how the key will be indexed;
- when the exchange was not swapped: why (`spark.enzyme.broadcast.enabled=false`, the extension not
  installed, or a missed exchange, which is also counted and logged, see below).

Example (a 100-row build side, after execution; the built-in estimate is dominated by its first 1 MiB data
page):

```
== Extended Information (Enzyme) ==
broadcast:
broadcast hash join 1: build keys [k]
  compact relation: CompactLongHashedRelation, dense direct index, key long, values v2 records, 100 keys, 100 rows
  size 1192.0 B, built-in relation (estimate) 1024.8 KiB (compact = 0.1%), built in 3 ms
```

## The same report on Spark 3.5

Spark 3.5 has no explain provider hook. The report is the same shared code and is reachable two ways on every
version:

- the driver logs one INFO line per build, `enzyme broadcast: build of a broadcast hash join (key types ...):
  compact relation: ...` (logger `org.apache.spark.sql.execution.joins.CompactExplain`);
- `io.github.revhaus.enzyme.EnzymeExplain.explain(df.queryExecution.executedPlan)` returns the text of the
  block above for one query (after `collect()` for the built details).

The SQL metrics and the metrics source below work on every version.

## SQL metrics in the UI

A swapped exchange is a subclass of `BroadcastExchangeExec` (still shown as `BroadcastExchange`) with four
metrics next to Spark's own (`data size`, `time to build`, ...):

| Metric | Meaning |
|---|---|
| `compact relation size` | real size of the compact relation (not set after a fallback) |
| `built-in relation size (estimate if compact)` | for a compact relation, the size Spark's built-in relation of the same rows would have (computed from the row sizes during the build); after a fallback, the built-in relation's own size; not set after a compact build with `spark.enzyme.broadcast.observability.builtinSize=false` |
| `compact relations built` | 1 when the compact relation was built |
| `fallbacks to the built-in relation` | 1 when Spark's built-in relation was built instead (the reason is in EXPLAIN and in the counters) |

Build time is Spark's own `time to build` of the exchange, which times exactly the build of the relation.
`data size` is what planning sees: the compact size, or the built-in estimate with
`spark.enzyme.broadcast.planning.builtinSize=true`.

## Metrics source

The driver registers a metrics source named `enzyme`. The `broadcast` feature reports gauges
`broadcast.build.<outcome>` (how each build ended: `compact`, `empty`, `allNullKeys`, `v2`, or a fallback
reason such as `minRows`, `perfectHash`, `arenaTooLarge`, `unitTooLarge`, `groupTooLarge`) and `broadcast.rule.<swapped|missed|error>`.
`missed` counts broadcast exchanges the rule could not reach; each of the first 20 also logs a warning with
the plan.

## Startup check

`spark.enzyme.broadcast.startupCheck=plan` (the default) plans a trivial broadcast hash join once per
application, on a background thread, without and with AQE's stage rule, and logs a warning if the compact
mode is not applied (for example when another plugin replaces the exchange). It runs no Spark job. `off`
disables it.

## Memory errors

If the heap runs out while a compact relation is built or deserialized, the error is Spark's
`SparkOutOfMemoryError`, as for Spark's built-in relations that allocate through the memory manager: the task fails and
is retried, and an executor does not exit.
