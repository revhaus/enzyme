// Copyright 2026 Artem Kupchinskiy
// SPDX-License-Identifier: Apache-2.0
// Enzyme: built-in catalysts for Spark. Modules:
// - `core` (`core/`): plain Java, no Spark, no Scala library. Not published on its own: its classes are packaged
//   into every Spark artifact, so users need one jar.
// - `enzyme` (`spark/`): the Spark extension, a project matrix with a Spark axis and a Scala axis; one artifact
//   per row, `enzyme-spark<major.minor>_<scala binary>`. `spark/src` holds the sources of every Spark version,
//   `spark/v<major.minor>/src` those of one version (its shim and version-only tests).
// - `bench` (`bench/`): JMH benchmarks against the Spark 4.1 row (bench/README.md); not part of the product build.
//
// sbt ids: core, enzymeSpark43 (Spark 4.3, Scala 2.13), enzymeSpark42 (Spark 4.2, Scala 2.13), enzymeSpark41
// (Spark 4.1, Scala 2.13), enzymeSpark40 (Spark 4.0, Scala 2.13), enzymeSpark35 (Spark 3.5, Scala 2.13),
// enzymeSpark352_12 (Spark 3.5, Scala 2.12). `testAll` (alias,
// scripts/test_all.sh) tests every row.

ThisBuild / organization := "io.github.revhaus"
// No `version` setting: sbt-dynver derives it from git (tag v0.1.0 -> 0.1.0; later commits ->
// 0.1.0+N-<sha>-SNAPSHOT; no tag yet -> 0.0.0+N-<sha>-SNAPSHOT). docs/RELEASING.md.
// Maven Central metadata (POM). The homepage / SCM URL is the public GitHub repo `revhaus/enzyme` (organization revhaus).
ThisBuild / description := "Enzyme: drop-in Spark extensions; first feature: memory-compact broadcast hash join relations"
ThisBuild / licenses := Seq("Apache-2.0" -> url("https://www.apache.org/licenses/LICENSE-2.0.txt"))
ThisBuild / homepage := Some(url("https://github.com/revhaus/enzyme"))
ThisBuild / scmInfo := Some(ScmInfo(url("https://github.com/revhaus/enzyme"),
  "scm:git:https://github.com/revhaus/enzyme.git"))
ThisBuild / developers := List(Developer("akupchinskiy", "Artem Kupchinskiy", "", url("https://github.com/akupchinskiy")))
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / javacOptions ++= Seq("--release", "17")
ThisBuild / scalacOptions ++= Seq("-release", "17", "-deprecation", "-feature")

// ---- the matrix: Spark versions and the Scala versions each one is built with
// `extraSourceDirs`: source trees shared by several Spark minors, `spark/<dir>/src/{main,test}/scala`
// (`v4.x`: Spark 4.0 and later, e.g. the ExtendedExplainGenerator provider; `v4.1+`: Spark 4.1 and later, the
// streaming test with the 4.1 packages; `v4.2+`: Spark 4.2 and later, the shim of the page-based built-in long
// map; `v3.5-4.0`: Spark 3.5 and 4.0, e.g. the streaming test with the pre-4.1 packages).
// Other patches of the same minors (nightly CI, docs/RELEASING.md): ENZYME_SPARK_VERSIONS="3.5=3.5.0,4.0=4.0.0,4.1=4.1.0"
// builds and tests those rows against the given Spark releases instead (Scala versions unchanged).
// A malformed value fails the build with the entry named, rather than testing a different Spark silently.
val sparkVersionOverrides: Map[String, String] = sys.env.get("ENZYME_SPARK_VERSIONS").fold(Map.empty[String, String]) { raw =>
  val minors = Set("3.5", "4.0", "4.1", "4.2", "4.3")
  def bad(entry: String, why: String) =
    sys.error(s"ENZYME_SPARK_VERSIONS='$raw': entry '$entry' $why (expected e.g. 3.5=3.5.0,4.1=4.1.0)")
  val pairs = raw.split(",", -1).toSeq.map(_.trim).map { entry =>
    entry.split("=", -1).map(_.trim) match {
      case Array(k, v) if !minors(k) => bad(entry, s"names no Spark row (rows: ${minors.toSeq.sorted.mkString(", ")})")
      case Array(k, v) if !v.matches(raw"\d+\.\d+\.\d+") || !v.startsWith(k + ".") =>
        bad(entry, s"is not a release of Spark $k")
      case Array(k, v) => k -> v
      case _ => bad(entry, "is not <minor>=<version>")
    }
  }
  pairs.groupBy(_._1).collectFirst { case (k, ps) if ps.size > 1 => bad(k, "is given more than once") }
  pairs.toMap
}
def patched(axis: SparkAxis): SparkAxis =
  sparkVersionOverrides.get(axis.minor).fold(axis)(v => axis.copy(sparkVersion = v))

val spark43 = patched(SparkAxis("4.3.0", Seq("2.13.18"), extraSourceDirs = Seq("v4.2+", "v4.1+", "v4.x")))
val spark42 = patched(SparkAxis("4.2.1", Seq("2.13.18"), extraSourceDirs = Seq("v4.2+", "v4.1+", "v4.x")))
val spark41 = patched(SparkAxis("4.1.4", Seq("2.13.17"), extraSourceDirs = Seq("v4.1+", "v4.x")))
val spark40 = patched(SparkAxis("4.0.5", Seq("2.13.16"), extraSourceDirs = Seq("v4.x", "v3.5-4.0")))
// Spark 3.5 runs on Java 8 / 11 / 17: its artifacts target Java 11 (Java 8 is not supported)
val spark35 = patched(SparkAxis("3.5.10", Seq("2.13.8", "2.12.18"), extraSourceDirs = Seq("v3.5-4.0"), javaRelease = 11))
val sparkAxes = Seq(spark43, spark42, spark41, spark40, spark35)

/** The default `scalaVersion` of the build (the root and `core`). */
ThisBuild / scalaVersion := spark41.scalaVersions.head

// Spark 4.1.4 is built with and ships scala-library 2.13.17; a transitive dependency asks for 2.13.18.
// Pin the library to what the Spark distribution has at runtime: per project, its own scalaVersion (a
// `ThisBuild` setting would see the build-wide scalaVersion only, which is wrong for the 4.0 / 3.5 rows).
def pinScalaLibrary: Seq[Setting[_]] = Seq(
  dependencyOverrides ++= Seq(
    "org.scala-lang" % "scala-library" % scalaVersion.value,
    "org.scala-lang" % "scala-reflect" % scalaVersion.value))

// JVM flags Spark needs on Java 17 (same list as spark-class / JavaModuleOptions).
val sparkJavaOpts = Seq(
  "-XX:+IgnoreUnrecognizedVMOptions",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "-Djdk.reflect.useDirectMethodHandle=false",
  "-Dio.netty.tryReflectionSetAccessible=true"
)

// One test JVM at a time (laptop memory): forked test groups never run concurrently.
Global / concurrentRestrictions := Seq(Tags.limitAll(1))

// Index and arena: plain Java, no Scala library, no Spark. Built and tested once for every Spark and Scala
// version; not published, its classes go into each Spark artifact (see sparkRow).
lazy val core = (project in file("core"))
  .settings(
    name := "enzyme-core",
    publish / skip := true,
    // the lowest Java level of any artifact core is packaged into (Spark 3.5 rows: 11); its
    // tests run on JDK 17 and may use its APIs
    Compile / javacOptions := Seq("--release", "11"),
    Test / javacOptions := Seq("--release", "17"),
    crossPaths := false,
    autoScalaLibrary := false,
    libraryDependencies ++= Seq(
      "junit" % "junit" % "4.13.2" % Test,
      "com.github.sbt" % "junit-interface" % "0.13.3" % Test
    ),
    Test / fork := true,
    Test / javaOptions ++= Seq("-Xmx4g"),
    Test / testOptions += Tests.Argument(TestFrameworks.JUnit, "-v", "-a")
  )

def isAxisDir(dir: File): Boolean = dir.getName.matches("(scala|java).*jvm.*")

/** The settings of one Spark row of the matrix. */
def sparkRow(axis: SparkAxis): Seq[Setting[_]] = pinScalaLibrary ++ Seq(
  // Spark brings the Scala library: `provided` like Spark itself, so the POM does not make users package it
  autoScalaLibrary := false,
  libraryDependencies += "org.scala-lang" % "scala-library" % scalaVersion.value % Provided,
  // the artifact's classes at the row's Java level; tests are not shipped and stay at 17 (they run on JDK 17
  // and use Java 17 APIs)
  Compile / scalacOptions := Seq("-release", axis.javaRelease.toString, "-deprecation", "-feature"),
  Test / scalacOptions := Seq("-release", "17", "-deprecation", "-feature"),
  name := s"enzyme-spark${axis.minor}",
  // one jar for users: the core classes (and sources) are packaged in; the POM does not list core because the
  // dependency on it is compile-internal
  Compile / packageBin / mappings ++= (core / Compile / packageBin / mappings).value,
  Compile / packageSrc / mappings ++= (core / Compile / packageSrc / mappings).value,
  // Apache-2.0 asks for LICENSE and NOTICE in every distributed artifact.
  Compile / packageBin / mappings ++= Seq(
    (ThisBuild / baseDirectory).value / "LICENSE" -> "META-INF/LICENSE",
    (ThisBuild / baseDirectory).value / "NOTICE" -> "META-INF/NOTICE"),
  Compile / packageSrc / mappings ++= Seq(
    (ThisBuild / baseDirectory).value / "LICENSE" -> "META-INF/LICENSE",
    (ThisBuild / baseDirectory).value / "NOTICE" -> "META-INF/NOTICE"),
  // the default (normalizedName) would turn "4.1" into "4-1"
  moduleName := name.value,
  // the matrix adds `src/main/scala<axes>` directories named after all axes (`scalaspark4.1-jvm`, ...); the
  // per-version sources live in spark/v<minor> instead
  Compile / unmanagedSourceDirectories ~= (_.filterNot(isAxisDir)),
  Test / unmanagedSourceDirectories ~= (_.filterNot(isAxisDir)),
  libraryDependencies += "org.apache.spark" %% "spark-sql" % axis.sparkVersion % Provided,
  Compile / unmanagedSourceDirectories ++= axis.sourceDirs.map(d =>
    (ThisBuild / baseDirectory).value / "spark" / d / "src" / "main" / "scala"),
  Test / unmanagedSourceDirectories ++= axis.sourceDirs.map(d =>
    (ThisBuild / baseDirectory).value / "spark" / d / "src" / "test" / "scala"),
  // local-cluster suites: the in-process standalone worker launches executors from a Spark home; an empty
  // `jars` directory is enough, the executors get the test classpath (spark.executor.extraClassPath).
  Test / envVars ++= Map(
    "SPARK_HOME" -> (target.value / "spark-home").getAbsolutePath,
    "SPARK_SCALA_VERSION" -> scalaBinaryVersion.value)
)

// The Spark extension: shared infrastructure (io.github.revhaus.enzyme, org.apache.spark.sql.enzyme) and
// the features (today: broadcast, in org.apache.spark.sql.execution.joins). One row per (Spark, Scala) pair.
lazy val enzyme = sparkAxes.foldLeft(
  (projectMatrix in file("spark"))
    .dependsOn(core % "compile-internal->compile;test-internal->test")
    .settings(
      libraryDependencies ++= Seq(
        "org.scalatest" %% "scalatest" % "3.2.19" % Test,
        // estimatedSize against the retained size of the object graph (CompactRelationSizeSuite)
        "org.openjdk.jol" % "jol-core" % "0.17" % Test
      ),
      Test / fork := true,
      Test / parallelExecution := false,
      // jol.magicFieldOffset: JOL cannot ask for the field offsets of hidden classes (lambdas) otherwise
      Test / javaOptions ++= sparkJavaOpts ++ Seq("-Xmx4g", "-Xss4m", "-Djol.magicFieldOffset=true"),
      Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-oD")
    )) { (matrix, axis) =>
  matrix.customRow(
    scalaVersions = axis.scalaVersions,
    axisValues = Seq(axis, VirtualAxis.jvm),
    settings = sparkRow(axis))
}

// JMH benchmarks (bench/README.md, scripts/bench/run_jmh.sh) against the Spark 4.1 row. In
// org.apache.spark.sql.execution.joins.bench because the relations and their builder are private[joins].
// Not aggregated by `root` and not in `testAll`: the product build and CI never compile it; not published.
lazy val bench = (project in file("bench"))
  .dependsOn(enzyme.finder(spark41, VirtualAxis.jvm)(spark41.scalaVersions.head), core)
  .enablePlugins(JmhPlugin)
  .settings(
    pinScalaLibrary,
    scalaVersion := spark41.scalaVersions.head,
    name := "enzyme-bench",
    publish / skip := true,
    libraryDependencies += "org.apache.spark" %% "spark-sql" % spark41.sparkVersion,
    // bench/runMain and bench/Jmh/run fork a JVM with Spark's flags; JMH forks inherit them
    run / fork := true,
    run / javaOptions ++= sparkJavaOpts ++ Seq("-Xmx6g", "-Xss4m"),
    Jmh / run / fork := true,
    Jmh / run / javaOptions ++= sparkJavaOpts ++ Seq("-Xmx6g", "-Xss4m")
  )

lazy val root = (project in file("."))
  .aggregate(core)
  .aggregate(enzyme.projectRefs: _*)
  .settings(publish / skip := true)

// Every row of the matrix (core, each Spark x Scala row's full test suite); CI-ready, see
// scripts/test_all.sh. The rows come from the matrix, so a new row is included automatically.
addCommandAlias("testAll", (Seq("core/test") ++
  enzyme.projectRefs.collect { case LocalProject(id) => s"$id/test" }.sorted.reverse).mkString("; "))
