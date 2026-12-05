/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme

import org.apache.spark.internal.config.ConfigBuilder
import org.apache.spark.sql.internal.SQLConf

/**
 * Configuration namespace: every feature's keys are `spark.enzyme.<feature>.*`,
 * global keys (none yet) go directly under `spark.enzyme.`. The entries are ordinary SQL confs: settable per
 * session, listed by `SET -v`.
 *
 * In Spark's package because `ConfigBuilder` is `private[spark]`.
 */
object EnzymeConf {
  val Prefix: String = "spark.enzyme."

  /** `spark.enzyme.<feature>.` */
  def featurePrefix(feature: String): String = s"$Prefix$feature."

  /** A SQL conf of a feature: `spark.enzyme.<feature>.<key>`. */
  private[spark] def buildConf(feature: String, key: String): ConfigBuilder =
    SQLConf.buildConf(featurePrefix(feature) + key)
}
