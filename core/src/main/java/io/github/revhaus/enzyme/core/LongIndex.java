/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * long key -> arena position of its group, or 0.
 *
 * Dense mode: a 32-bit position per value of [min, max], no stored key and no fingerprint (the slot is the
 * key). A strided dense table ({@link #stride} > 1) has a slot per value
 * {@code min + i * stride} only: keys such as hourly timestamps or scaled decimals, whose gaps share a
 * common divisor. MPHF mode: perfect hash -> 40-bit entry -> fingerprint check -> the key is compared, either with the
 * key word stored in front of the group or with the key read back from the first row ({@link RowKey}).
 *
 * {@link #lookup} is the complete lookup for any mode. The relations use the two halves instead
 * ({@link #denseCandidate}, {@link #mphfCandidate}): they pick the method once per relation and do the key
 * comparison themselves, on the arena chunk they resolve once for both the comparison and the row.
 */
public final class LongIndex {
  /** Stock Spark's small-range rule: below this range the dense table is always used. */
  public static final long ALWAYS_DENSE_RANGE = 1024;
  /** Bytes per distinct key in MPHF mode with a stored key: entry + pilot share + the key. */
  public static final double MPHF_BYTES_PER_KEY = 13.3;
  public static final int DENSE_ENTRY_BYTES = 4;
  /**
   * The default of the dense rule: 4 bytes per slot of the range against 13.3 bytes
   * per key, rounded; kept as a speed-for-memory choice now that the stored key is usually gone.
   */
  public static final double DEFAULT_MIN_DENSITY = 0.3;
  static final long MAX_DENSE_SLOTS = Integer.MAX_VALUE - 16;

  private final boolean dense;
  private final long min;
  private final long max;
  /** Dense mode: the distance between the keys of two neighbouring slots (1 = consecutive values). */
  private final long stride;
  private final boolean strided;
  /** stride > 1: the inverse of the odd part of the stride modulo 2^64, and its number of trailing zeros. */
  private final long inverse;
  private final int strideShift;
  private final int[] table;
  private final long seedMix;
  private final Mphf mphf;
  private final long[] entries;
  private final Arena arena;
  private final ArenaLayout layout;

  private LongIndex(boolean dense, long min, long max, long stride, int[] table, long seed, Mphf mphf,
      long[] entries, Arena arena, ArenaLayout layout) {
    if (stride < 1) {
      throw new IllegalArgumentException("stride " + stride);
    }
    this.dense = dense;
    this.min = min;
    this.max = max;
    this.stride = stride;
    this.strided = stride != 1;
    this.strideShift = Long.numberOfTrailingZeros(stride);
    this.inverse = inverseOfOdd(stride >>> strideShift);
    this.table = table;
    this.seedMix = Hash64.longSeedMix(seed);
    this.mphf = mphf;
    this.entries = entries;
    this.arena = arena;
    this.layout = layout;
  }

  static LongIndex dense(long min, long max, int[] table) {
    return dense(min, max, 1, table);
  }

  static LongIndex dense(long min, long max, long stride, int[] table) {
    return new LongIndex(true, min, max, stride, table, 0, null, null, null, null);
  }

  static LongIndex mphf(long seed, Mphf mphf, long[] entries, Arena arena, ArenaLayout layout) {
    return new LongIndex(false, 0, -1, 1, null, seed, mphf, entries, arena, layout);
  }

  /** The inverse of an odd number modulo 2^64 (Newton's iteration; each step doubles the correct low bits). */
  static long inverseOfOdd(long odd) {
    if ((odd & 1) == 0) {
      throw new IllegalArgumentException("not odd: " + odd);
    }
    long x = odd; // correct in the low 3 bits: odd * odd = 1 (mod 8)
    for (int i = 0; i < 5; i++) {
      x *= 2 - odd * x;
    }
    return x;
  }

  /**
   * The slot of {@code key} in a dense table over [min, min + stride * (slots - 1)], or a number that is not
   * below {@code slots} (as an unsigned number) when no slot holds the key: below min, above the last slot, or
   * not {@code min + i * stride}. Any key, any stride >= 1; one multiplication and one rotation for a stride
   * above 1 (exact division by an odd number is multiplication by its inverse modulo 2^64, Granlund and
   * Montgomery; the even part is a rotation that moves a non-zero remainder into the high bits). Requires
   * {@code stride * (slots - 1) < 2^63}, which a dense table always satisfies.
   */
  static long slotOf(long key, long min, long inverse, int strideShift) {
    return Long.rotateRight((key - min) * inverse, strideShift);
  }

  /** The number of trailing zeros of a stride, for {@link #slotOf}. */
  static int strideShift(long stride) {
    return Long.numberOfTrailingZeros(stride);
  }

  /** The inverse of the odd part of a stride, for {@link #slotOf}. */
  static long strideInverse(long stride) {
    return inverseOfOdd(stride >>> Long.numberOfTrailingZeros(stride));
  }

  /** {@link #chooseDense(long, long, long, double)} at the default density. */
  public static boolean chooseDense(long min, long max, long distinctKeys) {
    return chooseDense(min, max, distinctKeys, DEFAULT_MIN_DENSITY);
  }

  /**
   * The mode rule: dense when the range is small, or when more than
   * {@code minDensity} of the values of [min, max] are keys.
   */
  public static boolean chooseDense(long min, long max, long distinctKeys, double minDensity) {
    if (distinctKeys == 0) {
      return true;
    }
    long range = max - min;
    if (range < 0 || range >= MAX_DENSE_SLOTS) {
      // max - min overflowed, or the table would not fit in one array
      return false;
    }
    return range < ALWAYS_DENSE_RANGE || (range + 1) * minDensity < distinctKeys;
  }

  /** Bytes per key of a perfect-hash index without the key: 5 per entry at load 0.99, one pilot per 3 keys. */
  public static final double MPHF_INDEX_BYTES_PER_KEY = 5.4;

  /**
   * The adaptive part of the dense rule (off when {@code maxGrowth} is 0):
   * below the density rule the dense table is still used when the whole relation with it is at most
   * {@code 1 + maxGrowth} times the relation with the perfect hash. The relation sizes are estimates: the
   * dense table ({@value #DENSE_ENTRY_BYTES} bytes per slot) plus the rows as the dense layout stores them,
   * against {@link #MPHF_INDEX_BYTES_PER_KEY} per key plus the rows as the perfect-hash layout stores them
   * (with the key word where it is stored).
   *
   * @param slots slots of the dense table
   * @param denseRowBytes the arena of the dense layout
   * @param hashRowBytes the arena of the perfect-hash layout, stored keys included
   */
  public static boolean denseWithinGrowth(long slots, long distinctKeys, long denseRowBytes, long hashRowBytes,
      double maxGrowth) {
    if (maxGrowth <= 0 || slots <= 0 || slots > MAX_DENSE_SLOTS) {
      return false;
    }
    double dense = (double) DENSE_ENTRY_BYTES * slots + denseRowBytes;
    double hash = MPHF_INDEX_BYTES_PER_KEY * distinctKeys + hashRowBytes;
    return dense <= (1 + maxGrowth) * hash;
  }

  public boolean isDense() {
    return dense;
  }

  /** Dense mode with a stride above 1: probes go through {@link #stridedCandidate}. */
  public boolean isStrided() {
    return strided;
  }

  /** Dense mode: the distance between the keys of neighbouring slots; 1 otherwise. */
  public long stride() {
    return stride;
  }

  /**
   * Dense mode with stride 1 only: the position of the group of {@code key}, or 0. Nothing else to verify.
   * A strided table needs {@link #stridedCandidate}: a test of the stride in here made the plain dense probe
   * of v2 rows 10% slower at 10M keys, so the relations pick the method
   * once ({@link #isStrided}).
   */
  public long denseCandidate(long key) {
    long slot = key - min;
    // one unsigned comparison covers key < min, key > max and an overflowed difference
    if (Long.compareUnsigned(slot, table.length) >= 0) {
      return 0;
    }
    return table[(int) slot] & 0xFFFFFFFFL;
  }

  /** Dense mode, any stride: the position of the group of {@code key}, or 0. */
  public long stridedCandidate(long key) {
    // a key between two slots, like a key outside the range, gives a slot beyond the table
    long slot = Long.rotateRight((key - min) * inverse, strideShift);
    if (Long.compareUnsigned(slot, table.length) >= 0) {
      return 0;
    }
    return table[(int) slot] & 0xFFFFFFFFL;
  }

  /**
   * MPHF mode only: the position of the only group that can hold {@code key}, or 0 when the slot is empty or
   * its fingerprint differs. The caller compares the key.
   */
  public long mphfCandidate(long key) {
    long hash = Hash64.hashLongMixed(key, seedMix);
    long entry = EntryTable.get(entries, mphf.slot(hash));
    return (entry >>> 32) == Hash64.fingerprint(hash) ? entry & 0xFFFFFFFFL : 0;
  }

  public long lookup(long key) {
    if (dense) {
      return strided ? stridedCandidate(key) : denseCandidate(key);
    }
    long position = mphfCandidate(key);
    if (position == 0) {
      return 0;
    }
    return layout.longKey(arena, position) == key ? position : 0;
  }

  int[] denseTable() {
    return table;
  }

  Mphf mphf() {
    return mphf;
  }

  public long sizeInBytes() {
    if (dense) {
      return 16 + 4L * table.length;
    }
    return mphf.sizeInBytes() + EntryTable.sizeInBytes(entries);
  }
}
