/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
import sbt._

/**
 * The Spark axis of the build matrix: one artifact per Spark minor version,
 * `enzyme-spark<major.minor>_<scala binary>`. A strong axis: a row depends only on rows of the same Spark
 * version.
 *
 * @param sparkVersion the Spark release compiled and tested against (`Provided`; any patch of the minor runs)
 * @param scalaVersions the Scala versions this Spark minor is published for, each the exact version Spark was
 *                      built with (Scala 2.13 is not forward compatible)
 * @param extraSourceDirs source trees under `spark/` shared with other Spark minors (`v4.x`)
 * @param javaRelease the bytecode level of the artifact's own classes (`-release`; the lowest Java version this
 *                    Spark minor runs on that the artifact supports)
 */
final case class SparkAxis(
    sparkVersion: String,
    scalaVersions: Seq[String],
    extraSourceDirs: Seq[String] = Nil,
    javaRelease: Int = 17)
    extends VirtualAxis.StrongAxis {
  /** "4.1" */
  val minor: String = sparkVersion.split('.').take(2).mkString(".")
  /** Sources and tests of this Spark minor only: `spark/v<minor>/src/{main,test}/scala`. */
  val sourceDir: String = s"v$minor"
  /** All version-specific source trees of this row: its own, then the shared ones. */
  val sourceDirs: Seq[String] = sourceDir +: extraSourceDirs
  override val directorySuffix: String = s"spark$minor"
  override val idSuffix: String = "Spark" + minor.replace(".", "")
}
