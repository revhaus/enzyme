// Copyright 2026 Artem Kupchinskiy
// SPDX-License-Identifier: Apache-2.0
// One artifact per (Spark minor, Scala binary) version; see build.sbt and project/SparkAxis.scala.
addSbtPlugin("com.eed3si9n" % "sbt-projectmatrix" % "0.11.0")
// Releases (docs/RELEASING.md): version from git tags (sbt-dynver), signing (sbt-pgp), Central Portal upload.
addSbtPlugin("com.github.sbt" % "sbt-ci-release" % "1.12.1")
