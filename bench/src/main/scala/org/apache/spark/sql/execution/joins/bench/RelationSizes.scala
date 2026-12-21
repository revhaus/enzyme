/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins.bench

import java.io._

import org.apache.spark.sql.execution.joins._

/**
 * In-memory size of the built-in relation and of Enzyme's on the benchmark build sides (not a timing: sizes are
 * deterministic). For every shape: `HashedRelation.estimatedSize` of
 *  - builtin: the built-in relation as the driver builds it (with the slack of its last memory page),
 *  - builtin_read: the built-in relation after Java serialization, as an executor holds it,
 *  - enzyme: Enzyme's relation (product defaults; the same after serialization),
 *  - enzyme_rows: Enzyme with the value rows kept as they are (`values.v2 = off`), for fixed-width values,
 *  - enzyme_table: Enzyme with the dense table instead of dense direct records or the presence bitmap
 *    (`dense.direct.enabled = false`, the 0.1 layout), for dense long keys.
 *
 *   RelationSizes [--out FILE] [key:value:rows ...]
 *
 * Writes one JSON line per shape to `--out` (appending) and a table to stdout.
 */
object RelationSizes {
  val DefaultShapes: Seq[String] = Seq(
    "long:narrow:10000000", "dense:narrow:10000000", "strided:narrow:10000000", "string:narrow:10000000",
    "composite:narrow:10000000", "long:fixed17:1000000", "string:fixed17:1000000", "long:wide:1000000",
    "string:wide:1000000", "dense:fixed4:10000000", "pct70:narrow:10000000", "pct70:fixed4:10000000",
    "dense:keyonly:10000000", "pct40:keyonly:10000000")

  private def roundTrip(r: HashedRelation): HashedRelation = {
    val f = File.createTempFile("enzyme-bench-", ".ser")
    try {
      val out = new ObjectOutputStream(new BufferedOutputStream(new FileOutputStream(f), 1 << 20))
      try out.writeObject(r) finally out.close()
      val in = new ObjectInputStream(new BufferedInputStream(new FileInputStream(f), 1 << 20))
      try in.readObject().asInstanceOf[HashedRelation] finally in.close()
    } finally f.delete()
  }

  def main(argv: Array[String]): Unit = {
    val outIdx = argv.indexOf("--out")
    val out = if (outIdx >= 0) Some(new File(argv(outIdx + 1))) else None
    val specs = argv.zipWithIndex.filter { case (_, i) => outIdx < 0 || (i != outIdx && i != outIdx + 1) }.map(_._1)
    println("| shape | builtin MB | builtin_read MB | enzyme MB | enzyme / builtin | enzyme / builtin_read | enzyme_rows MB | enzyme_table MB |")
    println("|---|---|---|---|---|---|---|---|")
    for (spec <- if (specs.isEmpty) DefaultShapes else specs.toSeq) {
      val Array(key, value, rows) = spec.split(":")
      val shape = BenchData.Shape(key, value, rows.toInt)
      def size(impl: String): (Long, Long) = {
        val r =
          if (impl == "enzyme-table") {
            BenchData.build("enzyme", shape, new BenchData.RowGen(shape).iterator,
              CompactBuildConf(tuneIndex = o => o.denseDirect = false))
          } else {
            BenchData.build(impl, shape)
          }
        val built = r.estimatedSize
        val read = if (impl == "builtin") roundTrip(r).estimatedSize else -1L
        System.gc()
        (built, read)
      }
      val (builtin, builtinRead) = size("builtin")
      val (enzyme, _) = size("enzyme")
      val (rowsKept, _) = if (shape.fixedColumns > 0 && !shape.strings) size("enzyme-rows") else (-1L, -1L)
      val denseKey = shape.denseStep == 1 || shape.densePct > 0
      val (table, _) = if (denseKey) size("enzyme-table") else (-1L, -1L)
      def mb(b: Long) = if (b < 0) "" else f"${b / 1e6}%.1f"
      println(f"| ${shape.name} | ${mb(builtin)} | ${mb(builtinRead)} | ${mb(enzyme)} | " +
        f"${enzyme.toDouble / builtin}%.2f | ${enzyme.toDouble / builtinRead}%.2f | ${mb(rowsKept)} | ${mb(table)} |")
      out.foreach { f =>
        val w = new FileWriter(f, true)
        try w.write(s"""{"key":"$key","value":"$value","rows":$rows,"builtin":$builtin,""" +
          s""""builtin_read":$builtinRead,"enzyme":$enzyme,"enzyme_rows":$rowsKept,"enzyme_table":$table}""" + "\n")
        finally w.close()
      }
    }
  }
}
