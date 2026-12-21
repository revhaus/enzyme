# Changelog

All notable changes to Enzyme. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [early semantic versioning](https://www.scala-lang.org/blog/2021/02/16/preventing-version-conflicts-with-versionscheme.html)
(`0.y.z`: a new `y` may change configuration keys and behaviour, a new `z` does not).

## [Unreleased]

### Added
- The `asof` enzyme (off by default, `spark.enzyme.asof.enabled`): as-of joins built with `Dataset.joinAsOf`
  (PySpark `_joinAsOf`, pandas-on-Spark `merge_asof`, Spark Connect) run as a broadcast as-of join (right side
  hinted `BROADCAST`, or within Spark's broadcast thresholds without a `SHUFFLE_MERGE` hint; sorted runs per
  key in the compact value formats, a binary search per left row, no shuffle or sort of the left side) or a
  shuffled sort-merge as-of join with a forward-only cursor, instead of Spark's correlated subquery. Answers
  are those of the running Spark version, including its tolerance boundary; ties among right rows with the
  same key and as-of value are open as in Spark (`spark.enzyme.asof.ties=any`; `last` / `first` choose
  deterministically), and `nearest` at equal distance takes the row before. Inner and left outer joins with
  equality keys and predicates over one side; float / double keys or as-of values, two-sided conditions and
  Spark 4.3 SQL `ASOF JOIN` keep Spark's plan. EXPLAIN shows an `asof` block per join. All Spark rows (3.5 to 4.3).

## [0.1.1] - 2026-12-10

### Fixed
- Joins against keys with many build rows (hundreds or more per key) could run several times slower in some
  executors. Code on the probe path had branches that only rare data takes: the step to a key's next row when
  the rows continue in the next arena chunk, and the first decoded value row of each task. The JIT compiles
  such a branch as a trap, and when a probe takes it in the middle of a query, the executor may run the rest
  of the join's probe loop without compiled code. The step to the next row of one size now computes whether
  it moves to the next chunk instead of testing for it, the rows of a key with rows of different sizes are
  kept in one arena chunk, the value decoder is resolved before the first probe, and variable-length key parts
  are copied into decoded rows the same way whether they are empty or not. Results are unchanged.

### Changed
- When the rows of one key have different sizes and together do not fit into an arena chunk
  (`spark.enzyme.broadcast.arena.chunkSize`, 32 MiB by default), that relation is built with chunks large
  enough for them, up to the larger of the configured chunk size and 256 MiB; above that, Spark's built-in relation is built (fallback reason
  `groupTooLarge`). As before, a key whose first row alone does not fit into a chunk falls back as
  `unitTooLarge`. A key's rows of different sizes
  that do not fit into the rest of a chunk start the next one; the unused rest is not allocated, but a
  shorter chunk can still occupy whole G1 heap regions, so relations whose keys each hold about half a chunk of
  rows can take up to about twice the heap. In typical shapes (up to thousands of rows per key) the size does
  not change.
- The serialized relation format is version 5. Driver and executors must run the same Enzyme build, as before.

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

[Unreleased]: https://github.com/revhaus/enzyme/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/revhaus/enzyme/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/revhaus/enzyme/releases/tag/v0.1.0
