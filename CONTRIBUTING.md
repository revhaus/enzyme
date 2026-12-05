# Contributing

Thanks for looking into Enzyme. Issues and pull requests are welcome.

## Build and test

JDK 17 and sbt 1.11. The build is a matrix: one sbt project per Spark minor and Scala version
(`enzymeSpark43`, `enzymeSpark42`, `enzymeSpark41`, `enzymeSpark40`, `enzymeSpark35`, `enzymeSpark352_12`), plus
`core` (plain Java, packed into every artifact).

```
sbt enzymeSpark41/test        # one row
sbt testAll                   # every row, as CI does (about 30 minutes)
```

Local-cluster suites start executors in separate JVMs; tests run one JVM at a time to fit a laptop.

## Pull requests

- One topic per pull request, against `main`. CI runs every row; it has to be green.
- A user-visible change adds a line under `## [Unreleased]` in CHANGELOG.md.
- New configuration keys: an entry in README "Configuration", with the default and what it trades.
- Results must stay identical to vanilla Spark: a change to the relation or the rule comes with tests that
  compare against Spark's built-in relation (see the `*EquivalenceSuite` and `CompactJoinSuite` tests).
- Hot-path changes (index, arena, probe, build): include before / after numbers (a JMH benchmark or a
  query timing) measured on an idle machine, before and after runs interleaved.
- Every source file carries the SPDX header of the others (`SPDX-License-Identifier: Apache-2.0`).

## License

By contributing you agree that your contributions are licensed under the Apache License 2.0 (section 5 of the
license).
