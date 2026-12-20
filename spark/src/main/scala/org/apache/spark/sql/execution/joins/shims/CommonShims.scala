/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.shims

import java.util.IdentityHashMap

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.SparkContext
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, PlanExpression}
import org.apache.spark.sql.catalyst.plans.logical.AsOfJoin
import org.apache.spark.sql.catalyst.trees.TreePattern.PLAN_EXPRESSION
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.{ApplyColumnarRulesAndInsertTransitions, ReusedSubqueryExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, EnsureRequirements, ReusedExchangeExec}
import org.apache.spark.sql.execution.joins.{BroadcastSite, CompactBroadcastExchangeExec, CompactBroadcastMode, EmptyHashedRelation, HashedRelation, HashedRelationWithAllNullKeys, SparkShims}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.DataType

/**
 * The shim members whose source is the same for every supported Spark version (all of them
 * compile and behave the same against 3.5.10, 4.0.5 and 4.1.4). Compiled per row against that row's
 * Spark; the per-version classes `Spark<major><minor>Shims` (spark/v<minor>) extend it and override what
 * differs. Line numbers in the comments are of 4.1.4.
 */
private[joins] abstract class CommonShims extends SparkShims {

  // Same calls as HashedRelationBroadcastMode.transform (4.1.4 HashedRelation.scala:1157-1165).
  override def stockRelation(
      input: Iterator[InternalRow],
      key: Seq[Expression],
      sizeHint: Option[Long],
      isNullAware: Boolean): HashedRelation = sizeHint match {
    case Some(numRows) => HashedRelation(input, key, numRows.toInt, isNullAware = isNullAware)
    case None => HashedRelation(input, key, isNullAware = isNullAware)
  }

  // 3.5.10 to 4.1.4: the pages of LongToUnsafeRowMap are `new Array[Long](n)` of the requested size
  // (4.1.4 HashedRelation.scala:603, :833); 4.2+ overrides this (spark/v4.2+)
  override def stockLongMapPageBytes: Long = 0L

  override def emptyRelation: HashedRelation = EmptyHashedRelation

  override def allNullKeysRelation: HashedRelation = HashedRelationWithAllNullKeys

  // The errors of 4.1.4: `MemoryConsumer.throwOom` (SparkCoreErrors.scala:451, UNABLE_TO_ACQUIRE_MEMORY) when
  // the size is known; the error of the stock bytes build (QueryExecutionErrors.scala:1191,
  // _LEGACY_ERROR_TEMP_2107) when it is not.
  override def outOfMemoryError(requestedBytes: Long, cause: Throwable): OutOfMemoryError = {
    val error =
      if (requestedBytes > 0) SparkCoreErrors.outOfMemoryError(requestedBytes, 0L)
      else QueryExecutionErrors.cannotAcquireMemoryToBuildUnsafeHashedRelationError().asInstanceOf[OutOfMemoryError]
    if (cause != null) error.initCause(cause)
    error
  }

  override def isAdaptiveNode(plan: SparkPlan): Boolean = plan match {
    case _: AdaptiveSparkPlanExec | _: QueryStageExec => true
    case _ => false
  }

  override def withCompactMode(
      exchange: BroadcastExchangeExec,
      mode: CompactBroadcastMode): BroadcastExchangeExec = {
    val swapped = new CompactBroadcastExchangeExec(mode, exchange.child)
    swapped.copyTagsFrom(exchange)
    swapped
  }

  // BroadcastExchangeExec.metrics, 4.1.4 BroadcastExchangeExec.scala:128-133
  override def broadcastExchangeMetrics(sc: SparkContext): Map[String, SQLMetric] = Map(
    "dataSize" -> SQLMetrics.createSizeMetric(sc, "data size"),
    "numOutputRows" -> SQLMetrics.createMetric(sc, "number of output rows"),
    "collectTime" -> SQLMetrics.createTimingMetric(sc, "time to collect"),
    "buildTime" -> SQLMetrics.createTimingMetric(sc, "time to build"),
    "broadcastTime" -> SQLMetrics.createTimingMetric(sc, "time to broadcast"))

  override def rebuildWithSwappedExchanges(
      plan: SparkPlan,
      swap: BroadcastExchangeExec => Option[BroadcastExchangeExec]): SparkPlan = new Rebuild(swap).plan(plan)

  /**
   * One pass over the constructor arguments (`productIterator`) of every node. Entered: the children of a
   * plan node, expressions that contain a subquery (`PLAN_EXPRESSION`), and the plan of a subquery expression
   * (dynamic partition pruning without AQE keeps its own `BroadcastExchangeExec` there, 4.1.4
   * `PlanDynamicPruningFilters.scala:59-65`), also inside the containers Spark's own traversal enters
   * (`Args`: `Option`, collections, map values, pairs). Not entered: plan
   * arguments that are not children (`CommandResultExec.commandPhysicalPlan`, `ReusedExchangeExec.child`),
   * logical plans, AQE nodes. A node is copied only when one of its arguments changed, with
   * `TreeNode.makeCopy` (4.1.4 `TreeNode.scala:748-800`: reflective constructor call + `copyTagsFrom`).
   */
  private final class Rebuild(swap: BroadcastExchangeExec => Option[BroadcastExchangeExec]) {

    def plan(node: SparkPlan): SparkPlan = {
      if (isAdaptiveNode(node)) {
        return node
      }
      val children = node.children
      val args = new Args {
        override def enterPlan(p: SparkPlan): Boolean = children.exists(_ eq p)
      }
      val newArgs = args.mapAll(node.productIterator)
      val rebuilt = if (args.changed) node.makeCopy(newArgs) else node
      rebuilt match {
        case b: BroadcastExchangeExec => swap(b).getOrElse(b)
        case other => other
      }
    }

    private def expression(node: Expression): Expression = {
      val subqueryPlan: AnyRef = node match {
        case p: PlanExpression[_] => p.plan.asInstanceOf[AnyRef]
        case _ => null
      }
      val args = new Args {
        override def enterPlan(p: SparkPlan): Boolean = p eq subqueryPlan
      }
      val newArgs = args.mapAll(node.productIterator)
      if (args.changed) node.makeCopy(newArgs) else node
    }

    /**
     * The arguments of one node. The containers entered are the ones `TreeNode.mapChildren` enters (4.1.4
     * `TreeNode.scala`, `mapProductIterator` and its `mapChild`): `Option`, the values of a `Map`, any
     * `Iterable` (`Seq`, `Set`, lazy lists forced) and pairs, which is how `CaseWhen.branches` holds its
     * expressions; here at any depth. A container is replaced only when something inside it changed, by
     * one of the same kind (`map` of the collection, as Spark does). Data types are skipped: a `StructType`
     * is a `Seq` of its fields.
     */
    private abstract class Args {
      var changed = false

      def enterPlan(p: SparkPlan): Boolean

      def mapAll(args: Iterator[Any]): Array[AnyRef] = args.map { arg =>
        val n = mapArg(arg)
        if (n ne arg.asInstanceOf[AnyRef]) changed = true
        n
      }.toArray

      /** Returns `arg` itself when nothing inside it changed. */
      private def mapArg(arg: Any): AnyRef = arg match {
        case p: SparkPlan => if (enterPlan(p)) plan(p) else p
        case e: Expression => if (e.containsPattern(PLAN_EXPRESSION)) expression(e) else e
        case d: DataType => d
        case Some(x) =>
          val n = mapArg(x)
          if (n ne x.asInstanceOf[AnyRef]) Some(n) else arg.asInstanceOf[AnyRef]
        case (a, b) =>
          val na = mapArg(a)
          val nb = mapArg(b)
          if ((na ne a.asInstanceOf[AnyRef]) || (nb ne b.asInstanceOf[AnyRef])) (na, nb) else arg.asInstanceOf[AnyRef]
        case m: Map[_, _] =>
          var differs = false
          val mapped = m.asInstanceOf[Map[Any, Any]].map { case (k, v) =>
            val n = mapArg(v)
            if (n ne v.asInstanceOf[AnyRef]) differs = true
            (k, n)
          }
          if (differs) mapped else m
        case v if CollectionsCompat.isView(v) => v.asInstanceOf[AnyRef]
        case s: Iterable[_] =>
          var differs = false
          val f = (x: Any) => {
            val n = mapArg(x)
            if (n ne x.asInstanceOf[AnyRef]) differs = true
            n
          }
          // strict, so that `differs` is known here
          val mapped = CollectionsCompat.strictMap(s, f)
          if (differs) mapped else s
        case other => other.asInstanceOf[AnyRef]
      }
    }
  }

  /**
   * Enters, besides children and subquery plans, the plans Spark keeps outside `children`: the exchange of a
   * `ReusedExchangeExec`, the subquery of a `ReusedSubqueryExec` and the cached plan of an
   * `InMemoryTableScanExec` (the build of a cached broadcast join runs there on first use).
   * Each plan node is visited once (by identity), so a plan reached twice is reported once.
   */
  override def broadcastSites(plan: SparkPlan): Seq[BroadcastSite] = {
    val visited = new IdentityHashMap[SparkPlan, AnyRef]()
    val out = new ArrayBuffer[BroadcastSite]()
    // adaptive: inside an AdaptiveSparkPlanExec; inStage: inside one of its query stages
    def walk(p: SparkPlan, adaptive: Boolean, inStage: Boolean): Unit = if (visited.put(p, p) == null) p match {
      case a: AdaptiveSparkPlanExec => walk(a.executedPlan, adaptive = true, inStage = false)
      case s: QueryStageExec => walk(s.plan, adaptive, inStage = true)
      case r: ReusedExchangeExec => walk(r.child, adaptive, inStage)
      case r: ReusedSubqueryExec => walk(r.child, adaptive, inStage)
      // a plan of its own (adaptive or not, as it was planned when cached)
      case m: InMemoryTableScanExec => walk(m.relation.cachedPlan, adaptive = false, inStage = false)
      case _ =>
        p match {
          case b: BroadcastExchangeExec => out += BroadcastSite(b, pending = adaptive && !inStage)
          case _ =>
        }
        p.children.foreach(walk(_, adaptive, inStage))
        p.subqueries.foreach(walk(_, adaptive, inStage))
    }
    walk(plan, adaptive = false, inStage = false)
    out.toSeq
  }

  override def ensureRequirements(plan: SparkPlan): SparkPlan = EnsureRequirements()(plan)

  override def isDataFrameAsOfJoin(join: AsOfJoin): Boolean = join.productArity == 7

  override def applyColumnarRules(session: SparkSession, plan: SparkPlan): SparkPlan =
    ApplyColumnarRulesAndInsertTransitions(session.sessionState.columnarRules, outputsColumnar = false)(plan)
}
