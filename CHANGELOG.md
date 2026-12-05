# Changelog

All notable changes to Enzyme. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [early semantic versioning](https://www.scala-lang.org/blog/2021/02/16/preventing-version-conflicts-with-versionscheme.html)
(`0.y.z`: a new `y` may change configuration keys and behaviour, a new `z` does not).

## [Unreleased]

## [0.1.0] - 2026-12-06

First release: the `broadcast` enzyme.

### Added
- Compact broadcast hash join relations in place of Spark's `LongHashedRelation` / `UnsafeHashedRelation`, the
  same rows in less memory on the driver and every executor: a dense table for long keys whose range is
  mostly used (also keys spaced by a common stride, such as hourly timestamps or scaled decimals), a minimal
  perfect hash otherwise; rows in a write-once arena; compact "v2" records for fixed-width value columns;
  no row bytes for build sides that consist of the key alone; null-aware anti joins (`NOT IN`).
- Joins return exactly the rows of vanilla Spark, in the same order, with and without adaptive query
  execution; what the compact relation does not support falls back to Spark's built-in relation.
- Observability: an `EXPLAIN` section per broadcast hash join (Spark 4, `EnzymeExplainGenerator`),
  `EnzymeExplain` and a driver log line on every version, SQL metrics in the UI, a metrics source `enzyme`,
  a startup self-check.
- Configuration under `spark.enzyme.broadcast.*` (README "Configuration"), including the on/off switch
  `spark.enzyme.broadcast.enabled`.
- Artifacts for Spark 4.3, 4.2, 4.1, 4.0 (Scala 2.13) and 3.5 (Scala 2.13 and 2.12), one jar each with no
  dependency besides Spark.

[Unreleased]: https://github.com/revhaus/enzyme/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/revhaus/enzyme/releases/tag/v0.1.0
