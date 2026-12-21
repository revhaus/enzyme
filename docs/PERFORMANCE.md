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
  built-in relation chains duplicates through a large page; at the default threshold vanilla Spark does not
  broadcast that side and runs q72 in about 36 s). Results were identical in all 1,236 runs.
- **Probe speed** (JMH, 100k to 10M unique keys, 10% and 90% hits): string and composite keys 0.28-0.73 of the
  built-in time (string keys at 100k keys and 90% hits: on par); dense and strided long keys 0.10-0.64 up to 1M
  keys (except in cache, below) and on par at 10M; sparse long keys 0.32-0.54 at 1M keys. Misses are faster for every key kind except
  sparse long keys at 10M. In cache (100k keys, 90% hits) long-key probes take 1-2 ns more (1.18x sparse, 1.20x
  dense).
- **Build time** (10M rows, 4 build threads, rows generated before the timed build): 0.42 of the built-in build
  for dense long keys, 0.80 for string keys, 0.95 for sparse long keys; 1M sparse long keys 1.29x.
- **Memory, benchmark build sides** (`estimatedSize` against the built-in relation as an executor holds it): 10M
  rows of a key and a bigint: sparse long 0.25, dense long 0.30, strided long 0.14, string 0.36, composite 0.23;
  17 fixed-width value columns (1M rows) 0.36 with a long key and 0.39 with a string key; rows with two string
  columns about 0.9.

- **Dense direct records** (0.2, `dense.direct.enabled`): dense unique long keys without the dense table.
  10M keys, against the 0.1 layout: a key and a bigint 120 -> 80 MB, four fixed-width columns 200 -> 160 MB,
  70% of the range used 137 -> 116 MB (with four columns at 70% the build keeps the table: direct records would
  be larger); key-only build sides 40 MB -> 0 (the whole range) and 100 -> 3.1 MB (40% of the range: the
  presence bitmap). Probes, 0.1 layout -> dense direct, 90% / 10% hits: 10M keys 37.9 -> 22.5 / 8.7 -> 4.4 ns
  (a bigint), 44.2 -> 29.1 / 9.7 -> 5.5 ns (four columns), 38.7 -> 26.0 ns (70% of the range), key-only
  15.6 -> 4.3 ns (22.8 -> 4.9 ns at 40% of the range); 1M keys 5.6 -> 4.9 ns (a bigint), 11.3 -> 7.9 ns (four
  columns), key-only on par (4.3 ns). TPC-DS SF 10 at a 200 MiB threshold: 196 of 467 broadcast relations take
  it; v2-record relations shrink to a median 0.68 of their 0.1 size, key-only ones to 0.22, relations that keep
  fixed-size rows to 0.91; results identical. The build peaks lower too when the keys arrive roughly in order: 5M
  rows of a key and three numeric columns, 302 -> 262 MiB above the heap without a build (0.87); with the keys
  scattered, and for builds that keep the dense table or another index, the peak is as in 0.1.
- **As-of joins** (0.2, `asof`): times in README "How `asof` works" (Spark 4.3.0, laptop). The broadcast as-of
  relation takes about 16 bytes per right row with an int key, a long as-of value and two 8-byte columns (5M
  rows: 76 MiB, built in 0.5-0.65 s with 4 threads). Its build peaks at 541 MiB above the heap without a
  build, about what Spark's own broadcast hash join of the same rows needs (527 MiB, for a 256 MiB relation):
  most of the peak is the rows Spark collects on the driver for any broadcast.

Probe, build and size numbers: one JMH run on an Apple M2 Pro (10 cores, 16 GB, AC power), Temurin JDK 17.0.21,
Spark 4.1.4, 2 forks; probes 3 x 2 s warm-up and 5 x 2 s measurement, builds 8 warm-up and 10 measured single
builds. Reproduce with `scripts/bench/run_jmh.sh` (bench/README.md).

Known limitations:

- **Large sparse long keys** (random-looking 64-bit ids, hashes, snowflake-style ids with 10M+ distinct keys):
  probes at 10M keys are 1.24x (misses) to 1.47x (90% hits) slower than the built-in relation. The lookup is
  memory-bound (three dependent loads instead of two). Transparent huge pages on the executors (`-XX:+UseTransparentHugePages`) removed about 60%
  of the gap on x86 and speed up the built-in relation too.
- **Wide fixed-width value rows with a long key** (v2 records, e.g. 17 numeric columns): each hit decodes the
  record. Against the rows kept as they are, 17 columns cost +7 ns per hit in cache (100k rows), +23 ns at 1M
  rows and +54 ns at 10M; up to 4 columns the decode costs nothing measurable.
  `spark.enzyme.broadcast.values.v2.longKey.maxColumns` keeps the rows as they are above a number of stored
  columns (12 removes the probe cost for these rows; they then take about 2.3x the
  memory of v2 records), `values.v2=off` everywhere (less memory saved, probe on par). The v2 build of
  such rows (1M rows, generated code) takes 1.29x the built-in build with a long key and 1.26x with a string
  key.
- **Long keys between 30% and 3% density** use the perfect hash, which at 10M keys probes about 1.6x slower than
  the dense table would (measured at 25% to 6% density; at 1M keys the dense table is faster at 25% density and
  slower at 12.5% and below). A semi-dense index for this range is planned.
- **Drivers with few cores**: the build uses `spark.enzyme.broadcast.build.threads` threads (default
  max(1, min(4, cores / 2))); a 10M-row long-key build takes 1.9x the built-in build with 1 thread and 1.25x
  with 2, against 0.95x with 4 (1M rows: 2.6x, 1.7x, 1.3x).
- **Spark 4.3, projected dynamic partition pruning** (`spark.sql.optimizer.dynamicPartitionPruning.broadcastProjection.enabled`,
  internal, off by default): a compact relation with a non-long key does not provide the value domain, so
  that broadcast prunes nothing; results are unchanged.
