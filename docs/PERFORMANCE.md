# Performance and known limitations

Measured on a laptop (Apple M2, local mode, AC power, interleaved rounds) and one x86 VM (AWS m6id).

- **Memory.** TPC-DS SF 10 (103 queries): the broadcast relations take 0.42 of Spark's built-in relations at the
  default 10 MiB threshold and 0.23 at a 200 MiB threshold (24.8 GB -> 5.8 GB; the largest relation 2.15 GB ->
  0.42 GB). A second, synthetic workload (digital-economy tables, scale factor 1): 54.6% less than the exact
  size of the built-in relations. Build sides with variable-length value columns (strings) keep their rows as they are
  and save less (the index and the page slack only). The broadcast's serialized size after Spark's LZ4
  compression is close to the built-in one: the saving is in driver and executor memory, not in network bytes.
- **Query time.** TPC-DS SF 10, geometric means over per-query medians of 3 rounds: 0.97 of vanilla Spark at the
  default threshold, 0.94 at a 200 MiB threshold (per-query noise on this machine is about +-20%). The largest
  gain is on build sides with many rows per key (q72 at 200 MiB: 323 s -> 51 s with the same plan, where the
  built-in relation chains duplicates through a large page). Results were identical in all 1,236 runs.
- **Probe speed** (JMH, 100k to 10M keys): faster for string and composite keys (0.35-0.83 of
  the built-in time), for dense long keys and for misses; on par or faster for long keys up to about 1M rows.

Known limitations:

- **Large sparse long keys** (random-looking 64-bit ids, hashes, snowflake-style ids with 10M+ distinct keys):
  probes are 1.5-2.3x slower than the built-in relation. The lookup is memory-bound (three dependent loads
  instead of two). Transparent huge pages on the executors (`-XX:+UseTransparentHugePages`) removed about 60%
  of the gap on x86 and speed up the built-in relation too.
- **Wide fixed-width value rows with a long key** (v2 records, e.g. 17 numeric columns): each hit decodes the
  record, about 1.2 ns per stored column in cache (17 columns: +22 ns at 1M rows, +54 ns at 10M; up to 4
  columns about on par). `spark.enzyme.broadcast.values.v2.longKey.maxColumns` keeps the rows as they are
  above a number of stored columns (12 removes the probe cost for these rows; they then take about 2.3x the
  memory of v2 records), `values.v2=off` everywhere (less memory saved, probe on par). The v2 build of
  such rows is now on par with the built-in build for long keys (generated code);
  with a string key it is about 1.16x.
- **Long keys between 30% and 3% density** use the perfect hash, which at 10M keys probes 1.5x slower than the
  dense table would (at 1M keys the dense table is slower below about 10% density). A semi-dense index for this
  range is planned.
- **Drivers with few cores**: the build uses `spark.enzyme.broadcast.build.threads` threads (default
  max(1, min(4, cores / 2))); with 1-2 threads a long-key build takes about 1.5x the built-in build instead of 0.7x.
- **Spark 4.3, projected dynamic partition pruning** (`spark.sql.optimizer.dynamicPartitionPruning.broadcastProjection.enabled`,
  internal, off by default): a compact relation with a non-long key does not provide the value domain, so
  that broadcast prunes nothing; results are unchanged.
