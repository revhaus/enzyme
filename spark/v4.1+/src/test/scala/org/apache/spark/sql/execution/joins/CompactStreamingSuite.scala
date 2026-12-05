/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.{DataFrame, SQLContext}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreSaveExec
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamingQueryWrapper}
import org.apache.spark.sql.functions.broadcast

/**
 * Streaming queries with a static broadcast join, Spark 4.1 and later (the 3.5 / 4.0 variant is in
 * spark/v3.5-4.0; 4.2.1 and 4.3.0 keep the 4.1 packages and AQE policy). A stateful
 * query is never planned with AQE in 4.1.4, so it takes the no-AQE path of the rule
 * (`IncrementalExecution.preparations` = the batch preparations + the state rule): the makeCopy rebuild must work
 * inside a micro-batch plan.
 */
class CompactStreamingSuite extends CompactSessionTestBase {

  private def run(stateful: Boolean, enabled: Boolean): (Seq[String], Seq[org.apache.spark.sql.execution.SparkPlan]) = {
    val s = spark
    import s.implicits._
    implicit val sqlContext: SQLContext = spark.sqlContext
    implicit val session: org.apache.spark.sql.SparkSession = spark
    withSQLConf(ENABLED -> enabled.toString) {
      val dim = spark.range(0, 100).selectExpr("id AS k", "concat('n', id % 7) AS name")
      val stream = MemoryStream[Long]
      val joined: DataFrame = stream.toDF().toDF("k").join(broadcast(dim), "k")
      val name = s"out_${stateful}_$enabled"
      val writer =
        if (stateful) joined.groupBy("name").count().writeStream.outputMode("complete")
        else joined.writeStream.outputMode("append")
      val query = writer.format("memory").queryName(name).start()
      try {
        val plans = Seq(0L until 150L, 50L until 400L).map { batch =>
          stream.addData(batch)
          query.processAllAvailable()
          query.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution.executedPlan
        }
        (sortedRows(spark.table(name)), plans)
      } finally {
        query.stop()
      }
    }
  }

  test("stateful streaming query with a static broadcast join: swapped by the no-AQE rebuild, in every batch") {
    val ((rows, plans), builds, rule) = counting(run(stateful = true, enabled = true))
    plans.foreach { plan =>
      assert(!plan.isInstanceOf[AdaptiveSparkPlanExec] && !plan.exists(_.isInstanceOf[AdaptiveSparkPlanExec]),
        "a stateful query was planned with AQE")
      assert(plan.exists(_.isInstanceOf[StateStoreSaveExec]))
      val modes = plan.collect { case b: BroadcastExchangeExec => b.mode.getClass.getSimpleName }
      assert(modes == Seq("CompactBroadcastMode"), plan.toString)
    }
    assert(builds.getOrElse("compact", 0L) == 2 && rule.getOrElse("swapped", 0L) >= 2, s"$builds $rule")
    assert(!rule.contains("missed") && !rule.contains("error"))
    val (stockRows, stockPlans) = run(stateful = true, enabled = false)
    assert(stockPlans.forall(_.collect { case b: BroadcastExchangeExec => b.mode.getClass.getSimpleName } ==
      Seq("HashedRelationBroadcastMode")))
    assert(rows == stockRows && rows.size == 7)
  }

  test("stateless streaming query with a static broadcast join: swapped whichever way it is planned") {
    val ((rows, plans), builds, rule) = counting(run(stateful = false, enabled = true))
    plans.foreach { plan =>
      val modes = SparkShims.instance.broadcastExchanges(plan).map(_.mode.getClass.getSimpleName)
      assert(modes == Seq("CompactBroadcastMode"), plan.toString)
    }
    // 4.1.4 keeps AQE for a stateless micro-batch (it is switched off for stateful, continuous and real-time
    // queries only, MicroBatchExecution.scala:439-446): this is the AQE path, under the streaming write node
    val adaptive = plans.map(_.exists(_.isInstanceOf[AdaptiveSparkPlanExec]))
    info(s"stateless micro-batches planned with AQE: $adaptive")
    assert(adaptive.forall(_ == true))
    assert(builds.getOrElse("compact", 0L) == 2 && !rule.contains("missed"), s"$builds $rule")
    val (stockRows, _) = run(stateful = false, enabled = false)
    assert(rows == stockRows && rows.size == 150)
  }
}
