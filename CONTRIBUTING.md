# Contributing

Thanks for looking into Enzyme. Issues and pull requests are welcome.

## Build and test

JDK 17 and sbt 1.11. The build is a matrix: one sbt project per Spark minor and Scala version
(`enzymeSpark43`, `enzymeSpark42`, `enzymeSpark41`, `enzymeSpark40`, `enzymeSpark35`, `enzymeSpark352_12`), plus
`core` (plain Java, packed into every artifact).

```
scripts/sbt.sh -batch core/test enzymeSpark41/test   # core and one row (the script picks the JDK)
sbt enzymeSpark41/test        # one row
sbt testAll                   # every row, as CI does (about 30 minutes)
```

Local-cluster suites start executors in separate JVMs; tests run one JVM at a time to fit a laptop.

## Source layout

```
core/                       index, arena, perfect hash (plain Java, no Spark, no Scala); packaged into each Spark jar
spark/                      enzyme-spark<minor>_<scala>: one sbt project matrix (Spark axis x Scala axis)
  src/main/scala/           sources of every Spark version
    io/github/revhaus/enzyme/          public: EnzymeExtensions, EnzymeKryoRegistrator
    org/apache/spark/sql/enzyme/            shared: features, config namespace, metrics, runtime, shim loader
    org/apache/spark/sql/execution/joins/   the broadcast feature (needs Spark-private access)
  src/main/scala-2.12|2.13/ the few Scala-version-specific calls (collections)
  v4.3/src/, v4.2/src/, v4.1/src/, v4.0/src/, v3.5/src/   one Spark minor only: its shim (3.5: also test helpers)
  v4.x/src/                 Spark 4.0 and later: the explain provider (Spark 4 API), shared Spark 4 shim, tests
  v4.2+/src/                Spark 4.2 and later: the shim of the page-based built-in long map
  v4.1+/src/                Spark 4.1 and later: the streaming test (4.1 packages)
  v3.5-4.0/src/             Spark 3.5 and 4.0: the streaming test (pre-4.1 packages)
```

## Pull requests

- One topic per pull request, against `main`. CI runs every row; it has to be green.
- A user-visible change adds a line under `## [Unreleased]` in CHANGELOG.md.
- New configuration keys: an entry in docs/CONFIGURATION.md, with the default and what it trades.
- Results must stay identical to vanilla Spark: a change to the relation or the rule comes with tests that
  compare against Spark's built-in relation (see the `*EquivalenceSuite` and `CompactJoinSuite` tests).
- Hot-path changes (index, arena, probe, build): include before / after numbers (a JMH benchmark of
  `bench/`, see bench/README.md, or a query timing) measured on an idle machine, before and after runs
  interleaved.
- Every source file carries the SPDX header of the others (`SPDX-License-Identifier: Apache-2.0`).

## License

By contributing you agree that your contributions are licensed under the Apache License 2.0 (section 5 of the
license).
