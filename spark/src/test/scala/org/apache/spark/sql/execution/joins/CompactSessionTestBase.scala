/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.util.IdentityHashMap

import scala.collection.mutable.ArrayBuffer

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ReusedExchangeExec}

/**
 * A SparkSession with the extension installed. Every session runs with
 * `spark.sql.codegen.fallback=false` (a relation class the generated code cannot use is an error),
 * `spark.enzyme.broadcast.verify=true` (every compact build is compared with the stock one) and
 * `spark.enzyme.broadcast.minRows.long=0` (small test tables still get a compact relation).
 */
trait CompactSessionTestBase extends AnyFunSuite with BeforeAndAfterAll {
  protected def master: String = "local[2]"
  protected def withExtension: Boolean = true
  protected def sessionConf: Map[String, String] = Map.empty
  /** `spark.enzyme.broadcast.startupCheck` of the session; None leaves the default. */
  protected def startupCheck: Option[String] = Some("off")

  protected var spark: SparkSession = _

  protected val ExtensionClass = "io.github.revhaus.enzyme.EnzymeExtensions"

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    val warehouse = org.apache.spark.util.Utils.createTempDir(namePrefix = "enzyme-warehouse")
    var builder = SparkSession.builder().master(master).appName(getClass.getSimpleName)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.sql.codegen.fallback", "false")
      .config("spark.enzyme.broadcast.verify", "true")
      .config("spark.enzyme.broadcast.minRows.long", "0")
    if (withExtension) {
      builder = builder.config("spark.sql.extensions", ExtensionClass)
    }
    startupCheck.foreach(v => builder = builder.config("spark.enzyme.broadcast.startupCheck", v))
    sessionConf.foreach { case (k, v) => builder = builder.config(k, v) }
    spark = builder.getOrCreate()
  }

  override protected def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    } finally {
      super.afterAll()
    }
  }

  protected def withSQLConf[T](pairs: (String, String)*)(body: => T): T = {
    val before = pairs.map { case (k, _) => k -> spark.conf.getOption(k) }
    pairs.foreach { case (k, v) => spark.conf.set(k, v) }
    try body finally {
      before.foreach {
        case (k, Some(v)) => spark.conf.set(k, v)
        case (k, None) => spark.conf.unset(k)
      }
    }
  }

  protected val AQE = "spark.sql.adaptive.enabled"
  protected val ENABLED = "spark.enzyme.broadcast.enabled"
  protected val WSCG = "spark.sql.codegen.wholeStage"

  /** Every node of an executed plan: through AQE plans, stages, reused exchanges and subqueries. */
  protected def allNodes(plan: SparkPlan): Seq[SparkPlan] = {
    val seen = new IdentityHashMap[SparkPlan, AnyRef]()
    val out = new ArrayBuffer[SparkPlan]()
    def walk(p: SparkPlan): Unit = if (seen.put(p, p) == null) {
      out += p
      p match {
        case a: AdaptiveSparkPlanExec => walk(a.executedPlan)
        case s: QueryStageExec => walk(s.plan)
        case r: ReusedExchangeExec => walk(r.child)
        case _ =>
          p.children.foreach(walk)
          p.subqueries.foreach(walk)
      }
    }
    walk(plan)
    out.toSeq
  }

  protected def nodes(df: DataFrame): Seq[SparkPlan] = allNodes(df.queryExecution.executedPlan)

  protected def exchanges(df: DataFrame): Seq[BroadcastExchangeExec] =
    SparkShims.instance.broadcastExchanges(df.queryExecution.executedPlan)

  /** Mode class names of the hash-join broadcast exchanges of the executed plan. */
  protected def hashModes(df: DataFrame): Seq[String] =
    exchanges(df).map(_.mode).collect { case m: HashedRelationBroadcastMode => m.getClass.getSimpleName }

  /** The broadcast values of the executed plan, read on the driver. */
  protected def relations(df: DataFrame): Seq[AnyRef] =
    exchanges(df).filter(_.mode.isInstanceOf[HashedRelationBroadcastMode])
      .map(_.executeBroadcast[AnyRef]().value)

  protected def isCompact(relation: AnyRef): Boolean =
    relation.isInstanceOf[CompactLongHashedRelation] || relation.isInstanceOf[CompactBytesHashedRelation]

  protected def sortedRows(df: DataFrame): Seq[String] = df.collect().map(_.toString).sorted.toSeq

  /** Counter deltas over `body`: (builds by outcome, without the `verified` count; rule counters). */
  protected def counting[T](body: => T): (T, Map[String, Long], Map[String, Long]) = {
    val b0 = CompactBuildStats.snapshot()
    val r0 = CompactRuleStats.snapshot()
    val result = body
    def delta(after: Map[String, Long], before: Map[String, Long]): Map[String, Long] =
      after.map { case (k, v) => k -> (v - before.getOrElse(k, 0L)) }.filter(_._2 != 0) - "verified"
    (result, delta(CompactBuildStats.snapshot(), b0), delta(CompactRuleStats.snapshot(), r0))
  }

  protected val FallbackOutcomes: Set[String] = Set("disabled", "nullAwareDisabled", "keyNotBinaryStable",
    "minRows", "perfectHash", "arenaTooLarge", "unitTooLarge", "groupTooLarge", "rowKeyMismatch", "bigEndian")

  /**
   * Runs the query with the extension enabled and disabled and checks: equal rows; enabled: every hash-join
   * broadcast exchange of the final plan has the compact mode, at least one swap, no fallback build;
   * disabled: no compact mode, no swap. Returns the enabled DataFrame (executed) and its rows.
   */
  protected def checkOnOff(query: => DataFrame, expectSwap: Boolean = true): (DataFrame, Seq[String]) = {
    val ((on, onRows), builds, rule) = counting {
      withSQLConf(ENABLED -> "true") {
        val df = query
        (df, sortedRows(df))
      }
    }
    val onModes = hashModes(on)
    assert(onModes.forall(_ == "CompactBroadcastMode"), s"modes with the extension on: $onModes")
    if (expectSwap) {
      assert(rule.getOrElse("swapped", 0L) >= 1, s"no swap happened; rule counters $rule")
    }
    assert(rule.getOrElse("missed", 0L) == 0 && rule.getOrElse("error", 0L) == 0, s"rule counters $rule")
    assert(builds.keySet.intersect(FallbackOutcomes).isEmpty, s"fallback builds: $builds")

    val ((off, offRows), offBuilds, offRule) = counting {
      withSQLConf(ENABLED -> "false") {
        val df = query
        (df, sortedRows(df))
      }
    }
    assert(!hashModes(off).contains("CompactBroadcastMode"), s"modes with the extension off: ${hashModes(off)}")
    assert(offRule.isEmpty && offBuilds.isEmpty, s"extension off but counters moved: $offRule $offBuilds")
    assert(onRows == offRows, s"results differ: ${onRows.size} rows on, ${offRows.size} rows off")
    (on, onRows)
  }
}
