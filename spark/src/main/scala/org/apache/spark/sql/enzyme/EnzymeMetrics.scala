/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder

import com.codahale.metrics.{Gauge, MetricRegistry}

import org.apache.spark.metrics.source.Source

/** Process-wide counters by outcome name; what a feature's gauges read. */
class OutcomeCounters {
  private val counters = new ConcurrentHashMap[String, LongAdder]()

  def count(outcome: String): Unit = counters.computeIfAbsent(outcome, _ => new LongAdder).increment()

  def value(outcome: String): Long = {
    val c = counters.get(outcome)
    if (c == null) 0L else c.sum()
  }

  // No scala.jdk.CollectionConverters: on Scala 2.12 it comes from scala-collection-compat, which Spark 3.5.0
  // and 3.5.1 do not ship.
  def snapshot(): Map[String, Long] = {
    val b = Map.newBuilder[String, Long]
    counters.forEach((k, v) => b += k -> v.sum())
    b.result()
  }

  def reset(): Unit = counters.clear()

  /** One gauge per outcome, named `<prefix>.<outcome>`, for [[EnzymeFeature.gauges]]. */
  def gauges(prefix: String, outcomes: Seq[String]): Seq[(String, () => Long)] =
    outcomes.map(o => MetricRegistry.name(prefix, o) -> (() => value(o)))
}

/**
 * The driver's metrics source `enzyme`: the gauges of every feature, as `<feature>.<gauge>` (for example
 * `broadcast.build.compact`). Registered once per application by [[EnzymeRuntime]].
 */
private[spark] class EnzymeSource(features: Seq[EnzymeFeature]) extends Source {
  override val sourceName: String = EnzymeSource.Name
  override val metricRegistry: MetricRegistry = new MetricRegistry

  for (feature <- features; (name, read) <- feature.gauges) {
    metricRegistry.register(MetricRegistry.name(feature.name, name), new Gauge[Long] {
      override def getValue: Long = read()
    })
  }
}

object EnzymeSource {
  val Name = "enzyme"
}
