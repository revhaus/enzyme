/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.SparkEnv
import org.apache.spark.serializer.KryoSerializer
import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, UnsafeProjection}
import org.apache.spark.sql.types.{DataType, LongType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/** The startup self-check as a user gets it, triggered by the first query (`plan`, the only mode). */
class CompactSelfCheckSuite extends CompactSessionTestBase {
  override protected def sessionConf: Map[String, String] = Map(
    "spark.enzyme.broadcast.startupCheck" -> "plan",
    // the check must not depend on the user's settings
    "spark.enzyme.broadcast.minRows.long" -> "1000000",
    "spark.sql.autoBroadcastJoinThreshold" -> "-1")

  test("the first query starts the self-check on a background thread; it passes on every path") {
    CompactRuntime.lastSelfCheck = None
    assert(spark.range(0, 10).join(spark.range(0, 10), "id").count() == 10)
    val deadline = System.currentTimeMillis() + 60000
    while (CompactRuntime.lastSelfCheck.isEmpty && System.currentTimeMillis() < deadline) {
      Thread.sleep(50)
    }
    val results = CompactRuntime.lastSelfCheck.getOrElse(fail("the self-check did not finish in 60 s"))
    assert(results.map(_.path) == Seq("noAqe", "aqeStageRule"))
    assert(results.forall(_.ok), results.toString)
    info(results.map(r => s"${r.path}: ${r.detail}").mkString("; "))
    // the caller's session keeps its settings
    assert(spark.conf.get("spark.enzyme.broadcast.minRows.long") == "1000000")
  }

  test("the background self-check runs no job, also when started inside the caller's job group") {
    val jobs = new java.util.concurrent.atomic.AtomicInteger()
    val listener = new org.apache.spark.scheduler.SparkListener {
      override def onJobStart(e: org.apache.spark.scheduler.SparkListenerJobStart): Unit = jobs.incrementAndGet()
    }
    val sc = spark.sparkContext
    sc.listenerBus.waitUntilEmpty()
    sc.addSparkListener(listener)
    try {
      sc.setJobGroup("user-group", "user query")
      CompactRuntime.lastSelfCheck = None
      val thread = CompactRuntime.startSelfCheck(spark)
      thread.join(60000)
      assert(!thread.isAlive, "the self-check did not finish in 60 s")
      assert(CompactRuntime.lastSelfCheck.exists(_.forall(_.ok)), CompactRuntime.lastSelfCheck.toString)
      sc.listenerBus.waitUntilEmpty()
      assert(jobs.get() == 0)
    } finally {
      sc.clearJobGroup()
      sc.removeSparkListener(listener)
    }
  }

  test("the self-check can be run on demand") {
    assert(CompactRelations.selfCheck(spark))
    assert(CompactSelfCheck.run(spark).map(_.path) == Seq("noAqe", "aqeStageRule"))
  }

  test("the metrics source is registered on the driver and reports the counters") {
    val sources = SparkEnv.get.metricsSystem.getSourcesByName("enzyme")
    assert(sources.size == 1)
    val gauges = sources.head.metricRegistry.getGauges
    assert(gauges.containsKey("broadcast.build.compact") && gauges.containsKey("broadcast.build.minRows") &&
      gauges.containsKey("broadcast.rule.swapped") && gauges.containsKey("broadcast.rule.missed"))
    assert(gauges.get("broadcast.rule.swapped").getValue.asInstanceOf[Long] == CompactRuleStats.value("swapped"))
    spark.range(0, 10).join(spark.range(0, 10).hint("broadcast"), "id").count()
    assert(gauges.get("broadcast.build.compact").getValue.asInstanceOf[Long] +
      gauges.get("broadcast.build.minRows").getValue.asInstanceOf[Long] >= 1)
    val stats = CompactRelations.stats()
    assert(stats.get("rule.swapped") >= 1, stats.toString)
  }
}

/** The default: `plan`, no job; the first query starts it. */
class CompactSelfCheckDefaultSuite extends CompactSessionTestBase {
  override protected def startupCheck: Option[String] = None

  test("default startupCheck = plan: the planner paths are checked, nothing is executed") {
    assert(CompactConf.STARTUP_CHECK.defaultValueString == "plan")
    assert(spark.conf.get("spark.enzyme.broadcast.startupCheck") == "plan")
    CompactRuntime.lastSelfCheck = None
    val jobs = new java.util.concurrent.atomic.AtomicInteger()
    val listener = new org.apache.spark.scheduler.SparkListener {
      override def onJobStart(jobStart: org.apache.spark.scheduler.SparkListenerJobStart): Unit =
        jobs.incrementAndGet()
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      // planning a broadcast hash join is the first use of the rule; the query itself is not run
      spark.range(0, 10).join(spark.range(0, 10), "id").queryExecution.executedPlan
      val deadline = System.currentTimeMillis() + 60000
      while (CompactRuntime.lastSelfCheck.isEmpty && System.currentTimeMillis() < deadline) {
        Thread.sleep(50)
      }
      val results = CompactRuntime.lastSelfCheck.getOrElse(fail("the self-check did not finish in 60 s"))
      assert(results.map(_.path) == Seq("noAqe", "aqeStageRule"))
      assert(results.forall(_.ok), results.toString)
      spark.sparkContext.listenerBus.waitUntilEmpty()
      assert(jobs.get() == 0, "the plan-mode self-check must not run a job")
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  test("the modes: plan and off are accepted; the removed 'run' and anything else are rejected") {
    for (mode <- Seq("plan", "PLAN", "off")) {
      withSQLConf("spark.enzyme.broadcast.startupCheck" -> mode) {
        assert(spark.sessionState.conf.getConf(CompactConf.STARTUP_CHECK) == mode.toLowerCase)
      }
    }
    for (removed <- Seq("run", "RUN")) {
      val e = intercept[IllegalArgumentException](spark.conf.set("spark.enzyme.broadcast.startupCheck", removed))
      assert(e.getMessage.contains("was removed"), e.getMessage)
    }
    intercept[IllegalArgumentException](spark.conf.set("spark.enzyme.broadcast.startupCheck", "always"))
  }
}

/** Without the extension the self-check reports every path as failed and the session keeps working. */
class CompactSelfCheckNegativeSuite extends CompactSessionTestBase {
  override protected def withExtension: Boolean = false

  test("no extension installed: the self-check fails on every path, logs warnings, throws nothing") {
    val results = CompactSelfCheck.run(spark)
    assert(results.map(_.path) == Seq("noAqe", "aqeStageRule"))
    assert(results.forall(!_.ok), results.toString)
    assert(results.forall(_.detail.contains("HashedRelationBroadcastMode")), results.toString)
    assert(!CompactRelations.selfCheck(spark))
    assert(spark.range(0, 10).join(spark.range(0, 10), "id").count() == 10)
  }
}

/** The Kryo registrator, and `transform(Array)` of the mode without a session. */
class CompactKryoRegistratorSuite extends org.scalatest.funsuite.AnyFunSuite {
  private def relation(keyType: DataType): HashedRelation = {
    val projection = UnsafeProjection.create(Array[DataType](keyType, LongType))
    val rows = (0 until 5000).map { i =>
      val key: Any = if (keyType == LongType) i.toLong * 31 else UTF8String.fromString(s"key$i")
      projection(InternalRow(key, i.toLong)).copy(): InternalRow
    }.toArray
    val key = Seq[Expression](BoundReference(0, keyType, nullable = false))
    new CompactBroadcastMode(key, false, CompactBuildConf(minRowsLong = 0), verify = true).transform(rows)
  }

  private def serializer(registrator: Boolean): KryoSerializer = {
    val conf = new SparkConf(false).set("spark.kryo.registrationRequired", "true")
    if (registrator) {
      conf.set("spark.kryo.registrator", "io.github.revhaus.enzyme.EnzymeKryoRegistrator")
    }
    new KryoSerializer(conf)
  }

  test("registrationRequired: every read-only copy class round-trips with the registrator") {
    import org.apache.spark.sql.types.IntegerType
    val shapes: Seq[(Seq[DataType], Seq[DataType], Long => Long)] = Seq(
      (Seq(LongType), Seq(LongType, LongType), i => i),
      (Seq(LongType), Seq(LongType, LongType), i => i * 7919),
      (Seq(LongType), Seq(LongType, StringType), i => i * 7919),
      (Seq(LongType), Seq(LongType), i => i * 7919))
    val seen = scala.collection.mutable.Set[Class[_]]()
    val instance = serializer(registrator = true).newInstance()
    for ((keys, cols, f) <- shapes) {
      val projection = UnsafeProjection.create(cols.toArray)
      val rows = (0 until 3000).map { i =>
        val values: Seq[Any] = cols.zipWithIndex.map {
          case (StringType, _) => UTF8String.fromString(s"v$i")
          case (_, 0) => f(i.toLong)
          case _ => i.toLong
        }
        projection(InternalRow.fromSeq(values)).copy(): InternalRow
      }.toArray
      val key = Seq[Expression](BoundReference(0, LongType, nullable = false))
      val built = new CompactBroadcastMode(key, false, CompactBuildConf(minRowsLong = 0), verify = false)
        .transform(rows)
      val copy = built.asReadOnlyCopy()
      seen += copy.getClass
      val back = instance.deserialize[HashedRelation](instance.serialize(copy))
      assert(back.getClass == copy.getClass)
      CompactRelationVerifier.compare(built, back, isNullAware = false)
    }
    assert(seen.forall(CompactRelations.kryoClasses.contains), seen.toString)
    assert(seen.size >= 2, seen.toString)
  }

  for ((name, keyType, cls) <- Seq(
      ("long", LongType, classOf[CompactLongHashedRelation]),
      ("bytes", StringType, classOf[CompactBytesHashedRelation]))) {
    test(s"registrationRequired: the $name relation round-trips with the registrator and fails without it") {
      val built = relation(keyType)
      assert(built.getClass == cls)
      val instance = serializer(registrator = true).newInstance()
      val copy = instance.deserialize[HashedRelation](instance.serialize(built))
      assert(copy.getClass == cls)
      CompactRelationVerifier.compare(built, copy, isNullAware = false)
      assert(copy.estimatedSize == built.estimatedSize && copy.keys().size == 5000)

      val bare = serializer(registrator = false).newInstance()
      val failure = intercept[Exception](bare.serialize(built))
      assert(Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
        .exists(_.getMessage.contains("Class is not registered")), failure.toString)
    }
  }
}
