/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * Packed 40-bit entries in a long[]: the low 32 bits are an arena position in 8-byte words (0 = empty slot,
 * the arena starts with a header word), the high 8 bits a key fingerprint. An entry is read with one
 * unaligned 8-byte load.
 */
public final class EntryTable {
  public static final int ENTRY_BYTES = 5;
  private static final long MASK40 = (1L << 40) - 1;

  private EntryTable() {}

  public static long[] allocate(int numSlots) {
    // the last entry is read as 8 bytes starting at 5 * (numSlots - 1)
    return Alloc.longs((int) Mem.words((long) numSlots * ENTRY_BYTES + 3), Alloc.ENTRY_TABLE);
  }

  /** The 40-bit entry: {@code position | fingerprint << 32}. */
  public static long get(long[] table, int slot) {
    return Mem.getLong(table, Mem.LONG_ARRAY_OFFSET + (long) slot * ENTRY_BYTES) & MASK40;
  }

  public static void set(long[] table, int slot, long position, long fingerprint) {
    long offset = Mem.LONG_ARRAY_OFFSET + (long) slot * ENTRY_BYTES;
    long old = Mem.getLong(table, offset);
    Mem.putLong(table, offset, (old & ~MASK40) | (position & 0xFFFFFFFFL) | ((fingerprint & 0xFF) << 32));
  }

  public static long sizeInBytes(long[] table) {
    return 16 + 8L * table.length;
  }
}
