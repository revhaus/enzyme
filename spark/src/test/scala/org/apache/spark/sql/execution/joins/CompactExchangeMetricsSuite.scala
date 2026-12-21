/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, UnsafeProjection}
import org.apache.spark.sql.execution.{ProjectExec, SparkPlanInfo}
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.functions.broadcast
import org.apache.spark.sql.types.{DataType, LongType}
import org.apache.spark.util.AccumulatorV2

/**
 * The swapped exchange is a `CompactBroadcastExchangeExec` whose SQL metrics
 * (shown in the Spark UI) say what was built, with AQE on and off.
 */
class CompactExchangeMetricsSuite extends CompactSessionTestBase {
  override protected def sessionConf: Map[String, String] = Map(
    "spark.sql.autoBroadcastJoinThreshold" -> "-1",
    // the sizes are compared with the data size, which the verified build reports the same way; plain builds
    "spark.enzyme.broadcast.verify" -> "false")

  /** Keys 7 apart: the density 1/7 is below dense.minDensity, so a perfect hash. */
  private def longJoin(): DataFrame = {
    val probe = spark.range(0, 40000).selectExpr("id AS k", "id % 7 AS p")
    val build = spark.range(0, 5000).selectExpr("id * 7 AS k", "id AS v")
    probe.join(broadcast(build), "k")
  }

  private def stringJoin(): DataFrame = {
    val probe = spark.range(0, 2000).selectExpr("cast(id AS string) AS s")
    val build = spark.range(0, 500).selectExpr("cast(id * 2 AS string) AS s", "id AS v")
    probe.join(broadcast(build), "s")
  }

  private def metricsOf(e: BroadcastExchangeExec): Map[String, Long] = e.metrics.map { case (k, m) => k -> m.value }

  import CompactExchangeMetrics._

  /** Still at its initial value (`isZero` through the accumulator API: SQLMetric declares it differently in 3.5). */
  private def unset(m: SQLMetric): Boolean = (m: AccumulatorV2[Long, Long]).isZero

  for (aqe <- Seq(true, false)) {
    test(s"AQE $aqe: the swapped exchange carries the compact metrics, set after the build") {
      withSQLConf(AQE -> aqe.toString) {
        val df = longJoin()
        assert(df.collect().length == 5000)
        val exs = exchanges(df)
        assert(exs.nonEmpty && exs.forall(_.isInstanceOf[CompactBroadcastExchangeExec]), exs.map(_.getClass))
        val e = exs.head
        val m = metricsOf(e)
        // the exchange's own metrics are all there and set as before
        assert(Set("dataSize", "numOutputRows", "collectTime", "buildTime", "broadcastTime").subsetOf(m.keySet))
        assert(m("numOutputRows") == 5000 && m("buildTime") >= 0)
        assert(m(CompactBuilds) == 1 && m(Fallbacks) == 0, m)
        assert(m(CompactSize) > 0 && m(CompactSize) == m("dataSize"), m)
        assert(m(BuiltinSize) > m(CompactSize), m)
        assert(e.nodeName == "BroadcastExchange")
        // what the UI gets: the metric names of the plan info
        val names = SparkPlanInfo.fromSparkPlan(e).metrics.map(_.name).toSet
        assert(Set("compact relation size", "built-in relation size (estimate if compact)",
          "compact relations built", "fallbacks to the built-in relation", "data size").subsetOf(names), names)
      }
    }

    test(s"AQE $aqe: a fallback is counted, with the built-in relation's size") {
      withSQLConf(AQE -> aqe.toString, "spark.enzyme.broadcast.minRows.bytes" -> "1000000") {
        val df = stringJoin()
        assert(df.collect().length == 500)
        val e = exchanges(df).head
        assert(e.isInstanceOf[CompactBroadcastExchangeExec])
        val m = metricsOf(e)
        assert(m(Fallbacks) == 1 && m(CompactBuilds) == 0, m)
        assert(m(BuiltinSize) == m("dataSize") && m(BuiltinSize) > 0, m)
        assert(unset(e.metrics(CompactSize)), m) // never set: still its initial value
        assert(e.asInstanceOf[CompactBroadcastExchangeExec].compactMode.lastReport
          .exists(r => r.isFallback && r.reason == "minRows" && r.relation == "UnsafeHashedRelation"))
      }
    }

    test(s"AQE $aqe: planning.builtinSize reports the estimate to planning; the compact size stays visible") {
      withSQLConf(AQE -> aqe.toString, "spark.enzyme.broadcast.planning.builtinSize" -> "true") {
        val df = longJoin()
        df.collect()
        val m = metricsOf(exchanges(df).head)
        assert(m("dataSize") == m(BuiltinSize) && m(CompactSize) < m(BuiltinSize), m)
      }
    }
  }

  test("a second action on the same plan keeps the metrics (AQE off)") {
    withSQLConf(AQE -> "false") {
      val df = longJoin()
      assert(df.collect().length == 5000)
      val e = exchanges(df).head.asInstanceOf[CompactBroadcastExchangeExec]
      val before = metricsOf(e)
      assert(before(CompactBuilds) == 1 && before(CompactSize) > 0, before)
      e.resetMetrics()
      assert(metricsOf(e) == before)
      // Dataset.withAction resets the metrics of the existing plan before the second action
      assert(df.collect().length == 5000)
      val after = metricsOf(exchanges(df).head)
      assert(after(CompactBuilds) == 1 && after(CompactSize) == before(CompactSize), after)
      assert(after("dataSize") == before("dataSize"), after)
    }
  }

  test("observability.builtinSize=false skips the estimate; planning.builtinSize still gets it") {
    withSQLConf(AQE -> "false", "spark.enzyme.broadcast.observability.builtinSize" -> "false") {
      val df = longJoin()
      assert(df.collect().length == 5000)
      val e = exchanges(df).head.asInstanceOf[CompactBroadcastExchangeExec]
      val r = e.compactMode.lastReport.get
      assert(r.isCompact && r.builtinSizeEstimate < 0, r)
      assert(unset(e.metrics(BuiltinSize)) && metricsOf(e)(CompactSize) > 0, metricsOf(e))
      assert(!CompactExplain.describe(e, spark.sessionState.conf).contains("built-in relation (estimate)"))
      withSQLConf("spark.enzyme.broadcast.planning.builtinSize" -> "true") {
        val df2 = longJoin()
        df2.collect()
        val m = metricsOf(exchanges(df2).head)
        assert(m(BuiltinSize) > m(CompactSize) && m("dataSize") == m(BuiltinSize), m)
      }
    }
  }

  test("the report of a compact build: index, key, values, keys, rows, sizes, time") {
    withSQLConf(AQE -> "false") {
      val dense = spark.range(0, 10000).toDF("k").join(broadcast(spark.range(0, 3000).toDF("k")), "k")
      dense.collect()
      val r = exchanges(dense).head.asInstanceOf[CompactBroadcastExchangeExec].compactMode.lastReport.get
      assert(r.isCompact && r.index == "dense direct" && r.key == "long" && r.values == "rebuilt from the key", r)
      assert(r.keys == 3000 && r.rows == 3000 && r.sizeBytes > 0 && r.builtinSizeEstimate > r.sizeBytes, r)
      assert(r.reportedSize == r.sizeBytes && r.buildNanos > 0, r)

      val s = stringJoin()
      s.collect()
      val rs = exchanges(s).head.asInstanceOf[CompactBroadcastExchangeExec].compactMode.lastReport.get
      assert(rs.isCompact && rs.index == "perfect hash" && rs.key == "key bytes" && rs.values == "v2 records", rs)
      assert(rs.relation == "CompactBytesHashedRelation" && rs.keys == 500, rs)
    }
  }

  test("copies keep the class and have their own metrics and report; the canonical form is the built-in exchange") {
    withSQLConf(AQE -> "false") {
      val df = longJoin()
      df.collect()
      val e = exchanges(df).head.asInstanceOf[CompactBroadcastExchangeExec]
      val other = e.withNewChildren(Seq(ProjectExec(e.child.output, e.child)))
      assert(other.isInstanceOf[CompactBroadcastExchangeExec] && (other ne e))
      // a copy is another materialization; it has not built, so nothing to show
      val o = other.asInstanceOf[CompactBroadcastExchangeExec]
      assert(o.compactMode ne e.compactMode)
      assert(o.compactMode.lastReport.isEmpty && e.compactMode.lastReport.exists(_.isCompact))
      assert(other.metrics(CompactBuilds) ne e.metrics(CompactBuilds))
      assert(metricsOf(o)(CompactBuilds) == 0 && metricsOf(e)(CompactBuilds) == 1)
      assert(CompactExplain.describe(other, spark.sessionState.conf).contains("not built yet"))
      val copy = e.makeCopy(Array(e.mode, e.child))
      assert(copy.isInstanceOf[CompactBroadcastExchangeExec] && (copy ne e))
      assert(copy == e && copy.canonicalized == e.canonicalized)
      assert(copy.canonicalized.getClass == classOf[BroadcastExchangeExec])
      assert(BroadcastExchangeExec(e.mode, e.child) == e)
    }
  }

  test("an explicit copy keeps the class when the mode stays compact") {
    withSQLConf(AQE -> "false") {
      val df = longJoin()
      df.collect()
      val e = exchanges(df).head.asInstanceOf[CompactBroadcastExchangeExec]
      val withChild = e.copy(child = ProjectExec(e.child.output, e.child))
      assert(withChild.isInstanceOf[CompactBroadcastExchangeExec], withChild.getClass)
      assert(withChild.metrics.keySet.contains(CompactBuilds) && withChild == e.withNewChildren(Seq(withChild.child)))
      assert(e.copy().isInstanceOf[CompactBroadcastExchangeExec] && e.copy() == e)
      val builtin = HashedRelationBroadcastMode(e.mode.asInstanceOf[HashedRelationBroadcastMode].key)
      val plain = e.copy(mode = builtin)
      assert(plain.getClass == classOf[BroadcastExchangeExec] && plain.mode.getClass == builtin.getClass)
    }
  }

  /** (k bigint, v bigint) build rows, keys 7 apart. */
  private def buildRows(n: Int): Array[InternalRow] = {
    val proj = UnsafeProjection.create(Array[DataType](LongType, LongType))
    Array.tabulate[InternalRow](n)(i => proj(InternalRow(i * 7L, i.toLong)).copy())
  }

  private def newMode(conf: CompactBuildConf): CompactBroadcastMode =
    new CompactBroadcastMode(Seq(BoundReference(0, LongType, nullable = false)), false, conf, verify = false,
      Some(Seq(LongType, LongType)))

  test("concurrent builds of one mode: every build counted, report and metrics agree") {
    val mode = newMode(CompactBuildConf(minRowsLong = 0))
    val metrics = mode.sqlMetrics(spark.sparkContext)
    val rows = buildRows(50)
    val threads = 4
    val perThread = 500
    val pool = java.util.concurrent.Executors.newFixedThreadPool(threads)
    try {
      val futures = (0 until threads).map { _ =>
        pool.submit(new Runnable {
          override def run(): Unit = (0 until perThread).foreach(_ => mode.transform(rows))
        })
      }
      futures.foreach(_.get())
    } finally {
      pool.shutdown()
    }
    assert(metrics(CompactBuilds).value == threads * perThread)
    val r = mode.lastReport.get
    assert(metrics(CompactSize).value == r.sizeBytes && metrics(BuiltinSize).value == r.builtinSizeEstimate)
  }

  test("size metrics show the last build only (compact, fallback, empty)") {
    // minRows.long = 10: 5 rows fall back, 100 rows are compact
    val mode = newMode(CompactBuildConf(minRowsLong = 10))
    val m = mode.sqlMetrics(spark.sparkContext)
    mode.transform(buildRows(100))
    assert(mode.lastReport.exists(_.isCompact) && m(CompactSize).value > 0 && m(BuiltinSize).value > 0)
    mode.transform(buildRows(5))
    assert(mode.lastReport.exists(r => r.isFallback && r.reason == "minRows"))
    assert(unset(m(CompactSize)) && m(BuiltinSize).value == mode.lastReport.get.sizeBytes, m)
    mode.transform(Array.empty[InternalRow])
    assert(mode.lastReport.exists(_.outcome == CompactBuildReport.Empty))
    assert(unset(m(CompactSize)) && unset(m(BuiltinSize)), m)
    assert(m(CompactBuilds).value == 1 && m(Fallbacks).value == 1)
  }

  test("the extension off: the built-in exchange class and metrics, nothing else") {
    withSQLConf(ENABLED -> "false") {
      val df = longJoin()
      df.collect()
      val e = exchanges(df).head
      assert(e.getClass == classOf[BroadcastExchangeExec])
      assert(e.metrics.keySet == Set("dataSize", "numOutputRows", "collectTime", "buildTime", "broadcastTime"))
    }
  }
}
