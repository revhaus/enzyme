/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.enzyme

import org.apache.spark.SPARK_VERSION

/**
 * Finds the per-Spark-version implementation of a feature's shim interface: the class
 * `<package>.Spark<major><minor><suffix>` (for example `...joins.shims.Spark41Shims`), compiled only into the
 * artifact of that Spark minor version (`spark/v<major.minor>`, build.sbt).
 */
object EnzymeShims {
  def load[T](feature: String, packageName: String, suffix: String = "Shims"): T = {
    val parts = SPARK_VERSION.split("\\.")
    val name = s"$packageName.Spark${parts(0)}${parts(1)}$suffix"
    try {
      // scalastyle:off classforname
      Class.forName(name).getDeclaredConstructor().newInstance().asInstanceOf[T]
      // scalastyle:on classforname
    } catch {
      case e: ClassNotFoundException =>
        throw new UnsupportedOperationException(
          s"enzyme $feature: no shim for Spark $SPARK_VERSION ($name is not on the classpath; is this the " +
            s"enzyme artifact for Spark ${parts(0)}.${parts(1)}?)", e)
    }
  }
}
