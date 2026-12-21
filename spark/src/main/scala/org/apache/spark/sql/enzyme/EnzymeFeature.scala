/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme

import scala.util.control.NonFatal

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.enzyme.asof.AsOfFeature
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.joins.BroadcastFeature

/**
 * One feature of Enzyme: a set of rules with its own configuration namespace
 * `spark.enzyme.<name>.*` ([[EnzymeConf]]), its own metrics `<name>.*` in the `enzyme` source
 * ([[EnzymeSource]]) and an optional startup check run by [[EnzymeRuntime]].
 *
 * Internal API: the user-facing entry points are `io.github.revhaus.enzyme.EnzymeExtensions` and
 * `io.github.revhaus.enzyme.EnzymeKryoRegistrator`.
 */
trait EnzymeFeature {
  /** Lower-case name: the config namespace `spark.enzyme.<name>.` and the metric prefix `<name>.`. */
  def name: String

  /** Forces the registration of the feature's SQL confs, so that `SET -v` lists them before first use. */
  def registerConf(): Unit

  /** Injects the feature's rules. Called once per session builder by `EnzymeExtensions`. */
  def inject(extensions: SparkSessionExtensions): Unit

  /** Driver-side gauges of the `enzyme` metrics source, named relative to the feature (`build.compact`). */
  def gauges: Seq[(String, () => Long)] = Nil

  /**
   * The check to run once per application when the feature is first used (on a background thread, see
   * [[EnzymeRuntime.runInBackground]]), or None.
   */
  def startupCheck(session: SparkSession): Option[() => Unit] = None

  /** The classes of the feature that Kryo writes (for `spark.kryo.registrationRequired=true`). */
  def kryoClasses: Seq[Class[_]] = Nil

  /**
   * The feature's part of the extended explain information, or None when
   * it has nothing to say about plans. Must only read the plan: it runs when a plan is explained or rendered.
   */
  def explain(plan: SparkPlan): Option[String] = None
}

/** The features of this build, in registration order. */
object EnzymeFeatures {
  lazy val all: Seq[EnzymeFeature] = Seq(BroadcastFeature, AsOfFeature)

  /**
   * The extended explain information of every feature, one block `<feature>:` each. Shared by every Spark
   * version; Spark 4 shows it through `io.github.revhaus.enzyme.EnzymeExplainGenerator`. A feature
   * whose report fails is skipped with a note, never failing EXPLAIN.
   */
  def explain(plan: SparkPlan): String = all.flatMap { feature =>
    val text =
      try feature.explain(plan) catch {
        case NonFatal(e) => Some(s"(no report: $e)\n")
      }
    text.map(t => s"${feature.name}:\n$t")
  }.mkString
}
