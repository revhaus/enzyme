/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.bench

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.SparkSession

/**
 * A broadcast hash join with long groups (many build rows per key), timed end to end in a local Spark session:
 * every probe row walks the whole group of its key and a join condition reads every build row. Run it in fresh
 * JVMs (`scripts/bench/long_groups.sh`): the time of a query depends on when the JIT compiles the group walk,
 * so one JVM shows one sample of that, not the distribution.
 *
 *   LongGroupsJoin [key=value ...]
 *     shape=grouped build=3000000 rowsPerKey=1000 probe=10000000 reps=2 threads=<cores> enzyme=true
 *     hot=1000000 hotEvery=1000000       (shape=skewed)
 *     master=local[<threads>]   e.g. local-cluster[2,4,2048]: executor JVMs of their own (needs SPARK_HOME
 *                                with a `jars` directory; executors get this JVM's classpath and flags)
 *
 * Shapes:
 *  - grouped: `rowsPerKey` rows per key, fixed-width values (v2 records), every probe row hits a group;
 *  - skewed: one key with `hot` rows, every other build row a key of its own, a variable-width string column
 *    (rows with a length word); one probe row in `hotEvery` hits the hot key, the others hit single rows.
 *    The hot group is larger than an arena chunk, and the first probe that walks it comes at a random
 *    moment of the query.
 *
 * Prints one line per query: `LONGGROUPS rep=<i> ms=<wall> start=<epoch ms> end=<epoch ms> count=<rows>`.
 */
object LongGroupsJoin {
  def main(argv: Array[String]): Unit = {
    val args = argv.map { a => val i = a.indexOf('='); a.substring(0, i) -> a.substring(i + 1) }.toMap
    val build = args.getOrElse("build", "3000000").toLong
    val rowsPerKey = args.getOrElse("rowsPerKey", "1000").toLong
    val probe = args.getOrElse("probe", "10000000").toLong
    val reps = args.getOrElse("reps", "2").toInt
    val threads = args.getOrElse("threads", Runtime.getRuntime.availableProcessors().toString).toInt
    val enzyme = args.getOrElse("enzyme", "true").toBoolean
    val master = args.getOrElse("master", s"local[$threads]")
    val keys = (build + rowsPerKey - 1) / rowsPerKey
    val shape = args.getOrElse("shape", "grouped")
    val hot = args.getOrElse("hot", "1000000").toLong
    val hotEvery = args.getOrElse("hotEvery", "1000000").toLong

    val jvmFlags = java.lang.management.ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(a => a.startsWith("--add-opens") || a.startsWith("-D") || a.startsWith("-XX:+IgnoreUnrecognized"))
    val spark = SparkSession.builder()
      .master(master)
      .config("spark.executor.extraClassPath", System.getProperty("java.class.path"))
      .config("spark.executor.extraJavaOptions",
        (jvmFlags ++ sys.env.get("EXECUTOR_JAVA_OPTS").toSeq).mkString(" "))
      .appName("LongGroupsJoin")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.extensions", "io.github.revhaus.enzyme.EnzymeExtensions")
      .config("spark.enzyme.broadcast.enabled", enzyme.toString)
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.shuffle.partitions", "16")
      // the checksum sum wraps around
      .config("spark.sql.ansi.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val buildParts = math.max(4L, math.min(64L, build / 250000))
      val probeParts = math.max(16L, math.min(600L, probe / 500000))
      val skewed =
        s"""WITH b AS (SELECT CASE WHEN id < ${hot}L THEN 0L ELSE id END AS k, id AS bid,
           |                  repeat('x', CAST(id % 20 AS INT)) AS s, id * 3L AS c1
           |           FROM range(0, $build, 1, $buildParts)),
           |     p AS (SELECT CASE WHEN pmod(xxhash64(id, 17), ${hotEvery}L) = 0 THEN 0L
           |                  ELSE ${hot}L + pmod(xxhash64(id, 11), ${build - hot}L) END AS k,
           |                  xxhash64(id, 13) AS x
           |           FROM range(0, $probe, 1, $probeParts))
           |SELECT /*+ BROADCAST(b) */ count(*), sum(b.bid + b.c1 + length(b.s) + p.x)
           |FROM p JOIN b ON p.k = b.k AND pmod(p.x + b.bid * 2654435761L, 1000000L) < 10000L""".stripMargin
      // build rows arrive grouped by key (key = id / rowsPerKey); every probe key has a group
      val grouped =
        s"""WITH b AS (SELECT id DIV ${rowsPerKey}L AS k, id AS bid, id * 3L AS c1, id * 5L AS c2
           |           FROM range(0, $build, 1, $buildParts)),
           |     p AS (SELECT pmod(xxhash64(id, 11), ${keys}L) AS k, xxhash64(id, 13) AS x
           |           FROM range(0, $probe, 1, $probeParts))
           |SELECT /*+ BROADCAST(b) */ count(*), sum(b.bid + b.c1 + b.c2 + p.x)
           |FROM p JOIN b ON p.k = b.k AND pmod(p.x + b.bid * 2654435761L, 1000000L) < 10000L""".stripMargin
      val sql = shape match {
        case "grouped" => grouped
        case "skewed" => skewed
        case other => throw new IllegalArgumentException(s"shape $other")
      }
      for (rep <- 1 to reps) {
        val start = System.currentTimeMillis()
        val row = spark.sql(sql).collect().head
        val end = System.currentTimeMillis()
        println(s"LONGGROUPS rep=$rep ms=${end - start} start=$start end=$end count=${row.getLong(0)} " +
          s"sum=${row.get(1)} shape=$shape enzyme=$enzyme master=$master")
      }
    } finally {
      spark.stop()
    }
  }
}
