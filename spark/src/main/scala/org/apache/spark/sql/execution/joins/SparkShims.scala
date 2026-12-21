/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.AsOfJoin
import org.apache.spark.sql.enzyme.EnzymeShims
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.DataType

/**
 * Everything the shared sources need from Spark that is not source-compatible across Spark versions. One
 * implementation per Spark minor version, `org.apache.spark.sql.execution.joins.shims.Spark<major><minor>Shims`
 * in `spark/v<major.minor>`, picked by the running Spark version (`EnzymeShims`).
 *
 * The trait lives in this package (not in the public package `io.github.revhaus.enzyme`) because
 * `HashedRelation` is `private[execution]` and cannot appear in a signature outside it.
 */
private[joins] trait SparkShims {
  /** The stock relation, exactly what `HashedRelationBroadcastMode.transform` builds. */
  def stockRelation(
      input: Iterator[InternalRow],
      key: Seq[Expression],
      sizeHint: Option[Long],
      isNullAware: Boolean): HashedRelation

  /**
   * `UnsafeRowUtils.isBinaryStable` (Spark 4: false for a type holding a non-binary collated string, whose
   * equal values can differ in bytes); Spark 3.5 has no collations, so every type is.
   */
  def isBinaryStable(dt: DataType): Boolean

  /**
   * The page size the built-in `LongToUnsafeRowMap` rounds each page request up to when it is built without a
   * task (`HashedRelation.apply` on the driver), for the built-in size estimate ([[StockSizeEstimate]]). 0: no
   * rounding, the page is a `long[]` of the requested size (Spark 3.5 to 4.1); Spark 4.2 and later allocate it
   * through `MemoryConsumer.allocatePage`, `max(pageSize, requested)`.
   */
  def stockLongMapPageBytes: Long

  /** The singleton the joins and AQE compare with to detect an empty build side. */
  def emptyRelation: HashedRelation

  /** The singleton the null-aware anti join compares with. */
  def allNullKeysRelation: HashedRelation

  /**
   * What stock throws when a relation cannot get memory: a `SparkOutOfMemoryError`, which fails the task and
   * keeps the executor (`Executor.isFatalError`). `requestedBytes` <= 0: the size is not known. `cause` (the
   * heap error, with what the array was for) is attached as the cause.
   */
  def outOfMemoryError(requestedBytes: Long, cause: Throwable): OutOfMemoryError

  // ---- plan level ----

  /** AQE nodes (`AdaptiveSparkPlanExec`, query stages): mutable execution state, never copied or entered. */
  def isAdaptiveNode(plan: SparkPlan): Boolean

  /**
   * The exchange after the swap: a [[CompactBroadcastExchangeExec]] with the compact mode and the child of
   * `exchange`, tags kept.
   */
  def withCompactMode(exchange: BroadcastExchangeExec, mode: CompactBroadcastMode): BroadcastExchangeExec

  /**
   * New instances of the SQL metrics `BroadcastExchangeExec` declares in this Spark version (same keys, names
   * and kinds), for the subclass that adds its own ([[CompactBroadcastExchangeExec]]): a subclass cannot call
   * `super` on the `lazy val metrics` it overrides.
   */
  def broadcastExchangeMetrics(sc: SparkContext): Map[String, SQLMetric]

  /**
   * Applies `swap` to every `BroadcastExchangeExec` of the plan (the root included) and of the subquery plans
   * inside its expressions, and rebuilds the ancestors of each replaced exchange with `makeCopy`. Tree
   * transforms cannot be used: they drop a new node that is equal to the old one, and a swapped exchange is
   * equal to the original by design. Returns `plan` itself when
   * nothing was replaced. AQE nodes are returned as they are.
   */
  def rebuildWithSwappedExchanges(
      plan: SparkPlan,
      swap: BroadcastExchangeExec => Option[BroadcastExchangeExec]): SparkPlan

  /**
   * Every `BroadcastExchangeExec` of a plan, for inspection (self-check, explain, tests): enters AQE plans,
   * query stages, reused exchanges and subquery plans; each instance once, in plan order. `pending`: inside an
   * adaptive plan but not inside a query stage (AQE has not created the stage yet).
   */
  def broadcastSites(plan: SparkPlan): Seq[BroadcastSite]

  /** The exchanges of [[broadcastSites]]. */
  final def broadcastExchanges(plan: SparkPlan): Seq[BroadcastExchangeExec] = broadcastSites(plan).map(_.exchange)

  /** `EnsureRequirements` + the session's columnar rules on a planned tree, as the non-AQE preparation does. */
  def ensureRequirements(plan: SparkPlan): SparkPlan

  /** The session's columnar rules applied to `plan` as a root, as AQE does for a new stage. */
  def applyColumnarRules(session: SparkSession, plan: SparkPlan): SparkPlan

  // ---- as-of joins (feature `asof`) ----

  /**
   * Whether a resolved `AsOfJoin` is the node `Dataset.joinAsOf` builds, the only one the `asof` feature
   * captures. Up to Spark 4.2 every `AsOfJoin` is (7 fields). Spark 4.3 added SQL `ASOF JOIN` with its own
   * operator: its nodes carry a match condition, `USING` columns or the flag that asks for that operator,
   * and stay with Spark.
   */
  def isDataFrameAsOfJoin(join: AsOfJoin): Boolean
}

/**
 * A broadcast exchange of a plan as inspection sees it ([[SparkShims.broadcastSites]]).
 *
 * @param pending inside an adaptive plan but not inside a query stage yet: adaptive execution has not created
 *                the stage, and the rule swaps the mode only when it does
 */
private[joins] final case class BroadcastSite(exchange: BroadcastExchangeExec, pending: Boolean)

private[joins] object SparkShims {
  lazy val instance: SparkShims =
    EnzymeShims.load[SparkShims](CompactConf.Feature, "org.apache.spark.sql.execution.joins.shims")
}
