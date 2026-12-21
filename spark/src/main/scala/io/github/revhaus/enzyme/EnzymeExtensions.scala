/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.enzyme.EnzymeFeatures

/**
 * The entry point of Enzyme:
 *
 * `spark.sql.extensions=io.github.revhaus.enzyme.EnzymeExtensions`
 *
 * Registers every feature of this build (`org.apache.spark.sql.enzyme.EnzymeFeatures`): its SQL confs
 * (`spark.enzyme.<feature>.*`) and its rules. Each feature has its own `spark.enzyme.<feature>.enabled`
 * switch, read per query. Features today:
 *  - `broadcast`: broadcast hash joins get a memory-compact hashed relation (one columnar rule;
 *    see `org.apache.spark.sql.execution.joins.ReplaceBroadcastModeRule`).
 *  - `asof` (off by default): `Dataset.joinAsOf` runs as a broadcast as-of join or a shuffled sort-merge join
 *    with a cursor (see `org.apache.spark.sql.enzyme.asof.CaptureAsOfJoin`).
 */
class EnzymeExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    EnzymeFeatures.all.foreach { feature =>
      feature.registerConf()
      feature.inject(extensions)
    }
  }
}
