/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme.asof

import java.util.Locale

import org.apache.spark.sql.enzyme.EnzymeConf
import org.apache.spark.sql.internal.SQLConf

/** Session configuration of the as-of join feature, `spark.enzyme.asof.*` (`EnzymeConf`). */
object AsOfConf {

  /** The feature name: keys `spark.enzyme.asof.*`. */
  val Feature: String = "asof"

  private def buildConf(key: String) = EnzymeConf.buildConf(Feature, key)

  val ENABLED = buildConf("enabled")
    .doc("When true, as-of joins built by Dataset.joinAsOf (PySpark DataFrame._joinAsOf, pandas-on-Spark " +
      "merge_asof, Spark Connect) run as a broadcast as-of join (small right side) or a shuffled sort-merge " +
      "join with a cursor (one pass over both sides, constant memory per key) instead of Spark's " +
      "correlated min_by subquery. Join conditions: equalities between the sides (the keys) and predicates " +
      "over one side; any other shape keeps Spark's plan.")
    .version("0.2.0")
    .booleanConf
    .createWithDefault(false)

  val BROADCAST_ENABLED = buildConf("broadcast.enabled")
    .doc("When true, an as-of join whose right side Spark would broadcast (a BROADCAST hint on it, or no " +
      "SHUFFLE_MERGE, SHUFFLE_HASH or SHUFFLE_REPLICATE_NL hint (the last on inner joins only, as in Spark) and " +
      "a size within spark.sql.autoBroadcastJoinThreshold, under adaptive execution " +
      "spark.sql.adaptive.autoBroadcastJoinThreshold) broadcasts it as sorted runs per key and " +
      "probes them with a binary search: no shuffle and no sort of the left side. When false every captured " +
      "as-of join is a shuffled sort-merge join.")
    .version("0.2.0")
    .booleanConf
    .createWithDefault(true)

  /** Tie rules, see [[TIES]]. */
  val TiesLast = "last"
  val TiesFirst = "first"
  val TiesAny = "any"

  val TIES = buildConf("ties")
    .doc("Which right row wins when several right rows of a key have the same as-of value. Spark's own " +
      "plan picks an arbitrary one, and so does the default 'any' (no extra sort; the row may differ between " +
      "runs). 'last' / 'first': the last / first of them in the ascending order of the other right columns " +
      "that the query reads (in the order of the right side's output; columns of a type that cannot be " +
      "sorted do not take part), so the answer does not depend on scan or shuffle order. The winner depends " +
      "on which right columns the query reads: a query that reads other columns of the right side may get " +
      "another row of the tie.")
    .version("0.2.0")
    .stringConf
    .transform(_.toLowerCase(Locale.ROOT))
    .checkValues(Set(TiesLast, TiesFirst, TiesAny))
    .createWithDefault(TiesAny)

  /** Forces the registration of the entries (the extension calls it). */
  def register(): Unit = ()

  def enabled(conf: SQLConf): Boolean = conf.getConf(ENABLED)
}
