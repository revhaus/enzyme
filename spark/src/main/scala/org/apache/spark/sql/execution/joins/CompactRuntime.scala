/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.enzyme.EnzymeRuntime

/**
 * The broadcast feature's part of the once-per-application work (`EnzymeRuntime` registers the metrics source
 * and starts the startup check of every feature): the self-check and its last result.
 */
private[joins] object CompactRuntime {
  @volatile private[joins] var lastSelfCheck: Option[Seq[CompactSelfCheck.Result]] = None

  private[joins] def runSelfCheck(session: SparkSession): Unit =
    lastSelfCheck = Some(CompactSelfCheck.run(session))

  /** The self-check on a background thread, as `EnzymeRuntime` starts it. */
  private[joins] def startSelfCheck(session: SparkSession): Thread =
    EnzymeRuntime.runInBackground(session, CompactConf.Feature, () => runSelfCheck(session))
}

/** Public entry points for users and tools. */
object CompactRelations {

  /**
   * The classes Kryo writes for compact relations: the two relations and the read-only copies of the long
   * relation (Kryo writes a copy's own class). Registered by `io.github.revhaus.enzyme.EnzymeKryoRegistrator`
   * for `spark.kryo.registrationRequired=true`.
   */
  def kryoClasses: Seq[Class[_]] =
    Seq(classOf[CompactLongHashedRelation], classOf[CompactBytesHashedRelation]) ++ CompactLongCopies.classes

  /**
   * Counters of this driver since it started: `build.compact`, `build.empty`, `build.allNullKeys`,
   * `build.<fallback reason>` (the stock relation was built), `rule.swapped`, `rule.missed`, `rule.error`.
   */
  def stats(): java.util.Map[String, java.lang.Long] = {
    val all = CompactBuildStats.snapshot().map { case (k, v) => s"build.$k" -> v } ++
      CompactRuleStats.snapshot().map { case (k, v) => s"rule.$k" -> v }
    val out = new java.util.TreeMap[String, java.lang.Long]()
    all.foreach { case (k, v) => out.put(k, java.lang.Long.valueOf(v)) }
    out
  }

  /**
   * Runs the startup self-check now (planning only, no job) and returns true when every path swapped the
   * mode; problems are logged as warnings.
   */
  def selfCheck(session: SparkSession): Boolean =
    CompactSelfCheck.run(session).forall(_.ok)
}
