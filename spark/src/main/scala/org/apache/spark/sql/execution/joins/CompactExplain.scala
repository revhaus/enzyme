/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DateType, Decimal, DecimalType, LongType, TimestampNTZType, TimestampType}
import org.apache.spark.util.Utils

/**
 * The `broadcast` part of Enzyme's extended explain information: for every
 * broadcast exchange of a hash join, whether the compact relation is used and, when not, why; what is known
 * at planning time (how the key will be indexed), and after the broadcast ran what was built (index, value
 * format, keys, rows, sizes against the built-in relation, build time).
 *
 * Reads the plan and the reports the modes kept from their builds; runs only on EXPLAIN and when Spark renders
 * the plan description (SQL UI), never on the query path.
 */
private[joins] object CompactExplain extends Logging {

  /**
   * One INFO line per build of a compact mode with the report EXPLAIN shows (`built`): the way to see it on
   * Spark 3.5, which has no explain provider hook, and in driver logs on every version. Once per build, on the
   * driver, after it.
   */
  def logBuild(mode: CompactBroadcastMode, report: CompactBuildReport): Unit = logInfo {
    val keys = mode.key.map(_.dataType.simpleString).mkString(", ")
    s"enzyme broadcast: build of a broadcast hash join (key types $keys" +
      (if (mode.isNullAware) ", null-aware anti join" else "") + "): " + built(report).mkString("; ")
  }

  def describe(plan: SparkPlan, conf: SQLConf): String = {
    val sites = SparkShims.instance.broadcastSites(plan)
      .filter(_.exchange.mode.isInstanceOf[HashedRelationBroadcastMode])
    if (sites.isEmpty) {
      "no broadcast hash join\n"
    } else {
      val installed = extensionInstalled
      sites.zipWithIndex.map { case (site, i) => describe(i + 1, site, conf, installed) }.mkString
    }
  }

  private def extensionInstalled: Option[Boolean] =
    SparkSession.getActiveSession.map(_.sessionState.columnarRules.exists(_.isInstanceOf[CompactColumnarRule]))

  private def describe(n: Int, site: BroadcastSite, conf: SQLConf, installed: Option[Boolean]): String = {
    val exchange = site.exchange
    val mode = exchange.mode.asInstanceOf[HashedRelationBroadcastMode]
    val header = s"broadcast hash join $n: build keys ${keyNames(exchange, mode.key)}" +
      (if (mode.isNullAware) " (null-aware anti join, NOT IN)" else "") + "\n"
    val body: Seq[String] = mode match {
      case compact: CompactBroadcastMode =>
        compact.lastReport match {
          case Some(report) => built(report)
          case None => Seq("compact mode; not built yet (index, value format and sizes are known once the " +
            "broadcast has run)", s"key: ${plannedKey(mode.key, compact.longIndexForFixedKeys)}")
        }
      case _ =>
        val why =
          if (!CompactConf.enabled(conf)) {
            s"${CompactConf.ENABLED.key}=false"
          } else if (installed.contains(false)) {
            "the Enzyme extension is not installed in this session (spark.sql.extensions)"
          } else if (exchange.getClass != classOf[BroadcastExchangeExec]) {
            s"the exchange is a ${exchange.getClass.getName}, which Enzyme leaves alone"
          } else if (site.pending) {
            null
          } else {
            "the rule did not reach this exchange (counted as broadcast.rule.missed; the driver log has a warning)"
          }
        if (why == null) {
          Seq("pending: adaptive execution applies the compact mode when it creates the broadcast stage",
            s"key: ${plannedKey(mode.key, conf.getConf(CompactConf.DATE_AS_LONG_ENABLED))}")
        } else {
          Seq(s"Spark's built-in relation: $why")
        }
    }
    header + body.map(line => s"  $line\n").mkString
  }

  private def built(r: CompactBuildReport): Seq[String] = {
    val took = if (r.buildNanos >= 0) s", built in ${r.buildNanos / 1000000} ms" else ""
    r.outcome match {
      case CompactBuildReport.Compact =>
        val vsBuiltin =
          if (r.builtinSizeEstimate > 0) {
            f", built-in relation (estimate) ${size(r.builtinSizeEstimate)} " +
              f"(compact = ${100.0 * r.sizeBytes / r.builtinSizeEstimate}%.1f%%)"
          } else {
            ""
          }
        val reported =
          if (r.reportedSize >= 0 && r.reportedSize != r.sizeBytes) {
            s"; size reported to planning ${size(r.reportedSize)} (${CompactConf.PLANNING_BUILTIN_SIZE.key})"
          } else {
            ""
          }
        Seq(s"compact relation: ${r.relation}, ${r.index} index, key ${r.key}, values ${r.values}, " +
          s"${r.keys} keys, ${r.rows} rows",
          s"size ${size(r.sizeBytes)}$vsBuiltin$reported$took")
      case CompactBuildReport.Fallback =>
        Seq(s"Spark's built-in relation (fallback): ${r.relation}, size ${size(r.sizeBytes)}$took",
          s"reason: ${r.reason}: ${reasonText(r.reason)}" + Option(r.detail).map(d => s" ($d)").getOrElse(""))
      case CompactBuildReport.Empty =>
        Seq(s"empty build side: Spark's empty relation, as Spark builds it$took")
      case CompactBuildReport.AllNullKeys =>
        Seq(s"a build key is null in a NOT IN join: Spark's all-null-keys relation, as Spark builds it$took")
      case other =>
        Seq(s"outcome $other$took")
    }
  }

  /** What each fallback reason (a `broadcast.build.<reason>` counter) means. */
  def reasonText(reason: String): String = reason match {
    case "disabled" => s"${CompactConf.ENABLED.key} was false when the relation was built"
    case "nullAwareDisabled" => s"null-aware anti join and ${CompactConf.NULL_AWARE_ENABLED.key}=false"
    case "keyNotBinaryStable" => "a key type cannot be compared by its bytes (for example a collated string)"
    case "minRows" =>
      s"fewer build rows than ${CompactConf.MIN_ROWS_LONG.key} / ${CompactConf.MIN_ROWS_BYTES.key}"
    case "perfectHash" => "no perfect hash function was found for the keys"
    case "arenaTooLarge" => "the rows do not fit into the arena"
    case "unitTooLarge" => s"a row (or a key with its first row) is larger than ${CompactConf.ARENA_CHUNK_SIZE.key}"
    case "groupTooLarge" =>
      s"the rows (with length words) of one key are larger than the largest arena chunk a relation may take " +
        s"(the larger of ${CompactConf.ARENA_CHUNK_SIZE.key} and 256 MiB)"
    case "rowKeyMismatch" => "a key read back from its stored row differs from the key"
    case "bigEndian" => "compact relations need a little-endian platform"
    case other => other
  }

  /** How a key will be indexed, from its types and the setting the rule snapshotted. */
  private def plannedKey(key: Seq[Expression], fixedAsLong: Boolean): String = key match {
    case Seq(k) if k.dataType == LongType =>
      "long (dense table or perfect hash, chosen by the key density at build time)"
    case Seq(k) if fixedAsLong && (k.dataType match {
        case DateType | TimestampType | TimestampNTZType => true
        case d: DecimalType => d.precision <= Decimal.MAX_LONG_DIGITS
        case _ => false
      }) =>
      s"${k.dataType.simpleString} indexed as a long (dense table or perfect hash, chosen at build time)"
    case _ => "key bytes (perfect hash)"
  }

  /** The key expressions with the columns of the build side in place of their ordinals. */
  private def keyNames(exchange: BroadcastExchangeExec, key: Seq[Expression]): String = {
    val output = exchange.child.output
    key.map { k =>
      try {
        k.transform { case b: BoundReference if b.ordinal < output.length => output(b.ordinal) }.sql
      } catch {
        case NonFatal(_) => k.toString
      }
    }.mkString("[", ", ", "]")
  }

  private def size(bytes: Long): String = if (bytes < 0) "unknown" else Utils.bytesToString(bytes)
}
