/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * Seeded 64-bit hashes. The perfect hash takes its part, bucket and slot from the whole value; the 8-bit
 * fingerprint stored in the entry table is the low byte.
 */
public final class Hash64 {
  private static final long K1 = 0x9E3779B97F4A7C15L;
  private static final long K2 = 0xD6E8FEB86659FD93L;
  private static final long K3 = 0xA0761D6478BD642FL;

  private Hash64() {}

  /** A bijection of the key for every seed: distinct long keys never collide. */
  public static long hashLong(long key, long seed) {
    return fmix(key ^ (seed * K1));
  }

  /** The seed-dependent part of {@link #hashLong}, computed once per index. */
  public static long longSeedMix(long seed) {
    return seed * K1;
  }

  /** {@code hashLong(key, seed)} with {@code seedMix = longSeedMix(seed)}. */
  public static long hashLongMixed(long key, long seedMix) {
    return fmix(key ^ seedMix);
  }

  /** Hash of a byte range, 8 bytes at a time (128-bit multiply folded), then a finalizer. */
  public static long hashBytes(Object base, long offset, int length, long seed) {
    long h = (seed * K1) ^ (length * K3) ^ K2;
    int i = 0;
    for (; i <= length - 8; i += 8) {
      h = fold(h ^ Mem.getLong(base, offset + i));
    }
    if (i < length) {
      long tail = 0;
      for (int shift = 0; i < length; i++, shift += 8) {
        tail |= (Mem.getByte(base, offset + i) & 0xFFL) << shift;
      }
      h = fold(h ^ tail);
    }
    return fmix(h);
  }

  /** The fingerprint kept next to the arena offset: rejects most misses without touching the arena. */
  public static long fingerprint(long hash) {
    return hash & 0xFF;
  }

  private static long fold(long a) {
    return (a * K3) ^ Math.multiplyHigh(a, K3);
  }

  private static long fmix(long x) {
    x ^= x >>> 32;
    x *= K2;
    x ^= x >>> 32;
    x *= K2;
    x ^= x >>> 32;
    return x;
  }
}
