/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.io.File

import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec

/**
 * Cluster-shaped runs on `local-cluster[2,1,1024]`: two executor JVMs (1 GB each), so the relation is cut into
 * TorrentBroadcast pieces on the driver (64 KiB pieces here), fetched and deserialized by the executors with
 * the configured serializer.
 *
 * The executors are launched by an in-process standalone worker, which needs a Spark home with a `jars`
 * directory; build.sbt points SPARK_HOME at an empty one under `target/` and the executors get the test
 * classpath through `spark.executor.extraClassPath`.
 */
abstract class CompactClusterSuiteBase(serializerConf: Map[String, String]) extends CompactSessionTestBase {
  override protected def master: String = "local-cluster[2,1,1024]"

  override protected def sessionConf: Map[String, String] = Map(
    "spark.executor.memory" -> "1g",
    "spark.executor.extraClassPath" -> System.getProperty("java.class.path"),
    "spark.broadcast.blockSize" -> "64k",
    "spark.sql.autoBroadcastJoinThreshold" -> "100m") ++ serializerConf

  override protected def beforeAll(): Unit = {
    val home = sys.env.getOrElse("SPARK_HOME", fail("SPARK_HOME is not set (build.sbt sets it for forked tests)"))
    new File(home, "jars").mkdirs()
    super.beforeAll()
    spark.range(0, 400000, 1, 4).selectExpr("id", "id % 150000 AS k", "concat('s', id % 120000) AS ks")
      .createOrReplaceTempView("fact")
    // keys about 3 apart but not multiples of 3 (a strided table would make the key-only relation too small
    // to need several broadcast pieces)
    spark.range(0, 120000).selectExpr("id * 3 + CAST(id % 7 = 0 AS INT) AS k", "concat('s', id) AS ks", "concat('name-', id) AS name",
      "id % 100 AS grp").createOrReplaceTempView("dim")
    // 90% of a range: dense direct records (v2) with a presence bitmap; key-only: the bitmap alone
    spark.range(0, 400000).where("id % 10 != 3").selectExpr("id AS k", "id % 100 AS grp", "id * 7 AS v")
      .createOrReplaceTempView("dim_direct")
    // keys exactly 3 apart: a strided dense table
    spark.range(0, 120000).selectExpr("id * 3 + 1 AS k", "concat('name-', id) AS name")
      .createOrReplaceTempView("dim_strided")
  }

  private val driverPid = ProcessHandle.current().pid()

  /** Reads the broadcast on the executors: class, size, a few lookups, and the process id. */
  private def onExecutors(exchange: BroadcastExchangeExec): Seq[(String, Long, Long, Long)] = {
    val broadcast = exchange.executeBroadcast[HashedRelation]()
    spark.sparkContext.parallelize(0 until 8, 8).map { _ =>
      // the class that was deserialized; tasks probe a read-only copy (on the long path a subclass of it)
      val relation = broadcast.value.asReadOnlyCopy()
      require(broadcast.value.getClass.isInstance(relation))
      val keys = relation.keys().size.toLong
      (broadcast.value.getClass.getSimpleName, relation.estimatedSize, keys, ProcessHandle.current().pid())
    }.collect().toSeq
  }

  for (aqe <- Seq(true, false)) {
    test(s"joins through TorrentBroadcast on two executors, AQE=$aqe") {
      withSQLConf(AQE -> aqe.toString) {
        val noDirect = Map("spark.enzyme.broadcast.dense.direct.enabled" -> "false")
        // (name, query, relation class, distinct keys, settings, at least 10 broadcast pieces)
        val cases = Seq(
          ("long key", "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k",
            classOf[CompactLongHashedRelation], 120000L, Map.empty[String, String], true),
          ("string key", "SELECT /*+ BROADCAST(d) */ f.id, d.name, d.grp FROM fact f JOIN dim d ON f.ks = d.ks",
            classOf[CompactBytesHashedRelation], 120000L, Map.empty[String, String], true),
          // the dense table (without it the key-only relation is a presence bitmap, a single piece)
          ("key-only semi", "SELECT /*+ BROADCAST(d) */ f.id FROM fact f LEFT SEMI JOIN dim d ON f.k = d.k",
            classOf[CompactLongHashedRelation], 120000L, noDirect, true),
          ("key-only semi, presence bitmap",
            "SELECT /*+ BROADCAST(d) */ f.id FROM fact f LEFT SEMI JOIN dim d ON f.k = d.k",
            classOf[CompactLongHashedRelation], 120000L, Map.empty[String, String], false),
          ("NOT IN", "SELECT f.id FROM fact f WHERE f.k NOT IN (SELECT k FROM dim WHERE grp < 50)",
            classOf[CompactLongHashedRelation], 60000L, noDirect, true),
          ("NOT IN, presence bitmap",
            "SELECT f.id FROM fact f WHERE f.k NOT IN (SELECT k FROM dim_direct WHERE grp < 95)",
            classOf[CompactLongHashedRelation], 340000L, Map.empty[String, String], false),
          // v2 values (fixed-width value columns): the executors decode the records with generated code
          ("v2 long key", "SELECT /*+ BROADCAST(d) */ f.id, d.grp FROM fact f JOIN dim d ON f.k = d.k",
            classOf[CompactLongHashedRelation], 120000L, Map.empty[String, String], true),
          ("v2 long key, dense direct",
            "SELECT /*+ BROADCAST(d) */ f.id, d.grp, d.v FROM fact f JOIN dim_direct d ON f.k = d.k",
            classOf[CompactLongHashedRelation], 360000L, Map.empty[String, String], true),
          ("v2 string key", "SELECT /*+ BROADCAST(d) */ f.id, d.grp FROM fact f JOIN dim d ON f.ks = d.ks",
            classOf[CompactBytesHashedRelation], 120000L, Map.empty[String, String], true))
        for ((name, sql, cls, keys, conf, pieces) <- cases) withSQLConf(conf.toSeq: _*) {
          val (df, rows) = checkOnOff(spark.sql(sql))
          assert(rows.nonEmpty, name)
          val exchange = exchanges(df).head
          assert(exchange.mode.isInstanceOf[CompactBroadcastMode], name)
          val encoded = exchange.executeBroadcast[HashedRelation]().value match {
            case l: CompactLongHashedRelation => l.relationState.layout.isInstanceOf[ValueLayout.EncodedRows]
            case b: CompactBytesHashedRelation => b.relationState.layout.isInstanceOf[ValueLayout.EncodedRows]
            case _ => false
          }
          assert(encoded == name.startsWith("v2"), name)
          val direct = exchange.executeBroadcast[HashedRelation]().value match {
            case l: CompactLongHashedRelation => l.relationState.index.longIndex().isDirect
            case _ => false
          }
          assert(direct == (name.contains("presence bitmap") || name.contains("dense direct")), name)
          val seen = onExecutors(exchange)
          assert(seen.forall(_._1 == cls.getSimpleName), s"$name: ${seen.map(_._1).distinct}")
          assert(seen.forall(_._3 == keys), s"$name: ${seen.map(_._3).distinct}")
          val pids = seen.map(_._4).distinct
          assert(pids.size == 2 && !pids.contains(driverPid), s"$name: executor pids $pids, driver $driverPid")
          // the same size on the driver and on every executor: nothing is rebuilt differently on read
          val driverSize = exchange.metrics("dataSize").value
          assert(seen.forall(_._2 == driverSize), s"$name: ${seen.map(_._2).distinct} vs $driverSize")
          // the relation really went through several broadcast pieces
          if (pieces) assert(driverSize > 10 * 64 * 1024, s"$name: only $driverSize bytes")
        }
      }
    }
  }

  for (aqe <- Seq(true, false)) {
    test(s"strided dense table through TorrentBroadcast on two executors, AQE=$aqe") {
      withSQLConf(AQE -> aqe.toString) {
        val sql = "SELECT /*+ BROADCAST(d) */ f.id, d.name FROM fact f JOIN dim_strided d ON f.k = d.k"
        val (df, rows) = checkOnOff(spark.sql(sql))
        assert(rows.nonEmpty)
        val exchange = exchanges(df).head
        assert(exchange.mode.isInstanceOf[CompactBroadcastMode])
        val index = exchange.executeBroadcast[HashedRelation]().value match {
          case l: CompactLongHashedRelation => l.relationState.index.longIndex()
          case other => fail(s"not a compact long relation: ${other.getClass}")
        }
        assert(index.isStrided && index.stride() == 3, s"stride ${index.stride()}")
        val seen = onExecutors(exchange)
        assert(seen.forall(_._1 == classOf[CompactLongHashedRelation].getSimpleName), s"${seen.map(_._1).distinct}")
        assert(seen.forall(_._3 == 120000L), s"${seen.map(_._3).distinct}")
        val pids = seen.map(_._4).distinct
        assert(pids.size == 2 && !pids.contains(driverPid), s"executor pids $pids, driver $driverPid")
        val driverSize = exchange.metrics("dataSize").value
        assert(seen.forall(_._2 == driverSize), s"${seen.map(_._2).distinct} vs $driverSize")
        assert(driverSize > 10 * 64 * 1024, s"only $driverSize bytes")
        // the kill switch: the same query without strided tables keeps the perfect hash and the same answer
        withSQLConf("spark.enzyme.broadcast.dense.strided.enabled" -> "false") {
          val (df2, rows2) = checkOnOff(spark.sql(sql))
          assert(rows2.sorted == rows.sorted)
          exchanges(df2).head.executeBroadcast[HashedRelation]().value match {
            case l: CompactLongHashedRelation => assert(!l.relationState.index.longIndex().isStrided)
            case other => fail(s"not a compact long relation: ${other.getClass}")
          }
        }
      }
    }
  }
}

class CompactClusterJavaSerializerSuite extends CompactClusterSuiteBase(
  Map("spark.serializer" -> "org.apache.spark.serializer.JavaSerializer"))

class CompactClusterKryoSerializerSuite extends CompactClusterSuiteBase(Map(
  "spark.serializer" -> "org.apache.spark.serializer.KryoSerializer",
  "spark.kryo.registrationRequired" -> "true",
  "spark.kryo.registrator" -> "io.github.revhaus.enzyme.EnzymeKryoRegistrator"))
