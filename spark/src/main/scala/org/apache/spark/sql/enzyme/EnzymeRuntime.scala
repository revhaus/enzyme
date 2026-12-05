/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme

import java.util.concurrent.atomic.AtomicReference

import scala.util.control.NonFatal

import org.apache.spark.{SparkContext, SparkEnv}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

/**
 * What happens once per Spark application, on the first use of any feature: the `enzyme` metrics source is
 * registered and each feature's startup check is started.
 */
object EnzymeRuntime extends Logging {
  private val startedFor = new AtomicReference[SparkContext]()

  /** Called by a feature's rule; cheap after the first call of an application. */
  def onFirstUse(session: SparkSession): Unit = {
    val sc = session.sparkContext
    val previous = startedFor.get()
    if ((previous ne sc) && startedFor.compareAndSet(previous, sc)) {
      val features = EnzymeFeatures.all
      try {
        SparkEnv.get.metricsSystem.registerSource(new EnzymeSource(features))
      } catch {
        case NonFatal(e) => logWarning("enzyme: metrics source not registered", e)
      }
      features.foreach { feature =>
        try {
          feature.startupCheck(session).foreach(check => runInBackground(session, feature.name, check))
        } catch {
          case NonFatal(e) => logWarning(s"enzyme ${feature.name}: startup check not started", e)
        }
      }
    }
  }

  /**
   * Runs `body` on a daemon thread. The caller is in the middle of planning a query, and a new thread inherits
   * its local properties (job group, tags, scheduler pool, SQL execution id: SparkContext.scala:379-383); they
   * are cleared first, so that nothing the check does is attributed to the user's job group or execution.
   * Startup checks plan queries only and run no job.
   */
  def runInBackground(session: SparkSession, feature: String, body: () => Unit): Thread = {
    val thread = new Thread(() => {
      try {
        session.sparkContext.setLocalProperties(new java.util.Properties())
        body()
      } catch {
        case e: Throwable => logWarning(s"enzyme $feature: startup self-check could not run", e)
      }
    }, s"enzyme-$feature-startup-check")
    thread.setDaemon(true)
    thread.start()
    thread
  }
}
