/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.Random;
import org.junit.Test;

/** Hash64, EntryTable, GroupSorter, StagingBuffer. */
public class SmallPartsTest {

  @Test
  public void hashLongIsSeededAndInjectiveOnASample() {
    java.util.HashSet<Long> seen = new java.util.HashSet<>();
    for (long k = -50_000; k < 50_000; k++) {
      assertTrue(seen.add(Hash64.hashLong(k, 1)));
    }
    assertTrue(Hash64.hashLong(5, 1) != Hash64.hashLong(5, 2));
  }

  @Test
  public void hashBytesDependsOnEveryByteAndOnLength() {
    Random random = new Random(1);
    for (int length = 0; length <= 40; length++) {
      byte[] a = new byte[length + 8];
      random.nextBytes(a);
      long h = Hash64.hashBytes(a, Mem.BYTE_ARRAY_OFFSET, length, 7);
      assertEquals(h, Hash64.hashBytes(a.clone(), Mem.BYTE_ARRAY_OFFSET, length, 7));
      assertTrue(h != Hash64.hashBytes(a, Mem.BYTE_ARRAY_OFFSET, length, 8));
      assertTrue(h != Hash64.hashBytes(a, Mem.BYTE_ARRAY_OFFSET, length + 1, 7));
      for (int i = 0; i < length; i++) {
        byte[] b = a.clone();
        b[i] ^= 0x10;
        assertTrue("length " + length + " byte " + i, h != Hash64.hashBytes(b, Mem.BYTE_ARRAY_OFFSET, length, 7));
      }
      // bytes after the range do not matter
      byte[] c = a.clone();
      c[length] ^= 1;
      assertEquals(h, Hash64.hashBytes(c, Mem.BYTE_ARRAY_OFFSET, length, 7));
    }
  }

  @Test
  public void hashBytesBucketsAreBalanced() {
    // 8-byte keys 0..n-1 (what packed integer keys look like): top and bottom bytes are both usable
    int n = 1 << 20;
    int[] top = new int[256];
    int[] low = new int[256];
    long[] key = new long[1];
    for (int i = 0; i < n; i++) {
      key[0] = i;
      long h = Hash64.hashBytes(key, Mem.LONG_ARRAY_OFFSET, 8, 0);
      top[(int) (h >>> 56)]++;
      low[(int) (h & 0xFF)]++;
    }
    for (int b = 0; b < 256; b++) {
      assertTrue(Math.abs(top[b] - n / 256) < 400);
      assertTrue(Math.abs(low[b] - n / 256) < 400);
    }
  }

  @Test
  public void entryTable() {
    for (int slots : new int[] {1, 2, 3, 7, 8, 9, 1000}) {
      long[] table = EntryTable.allocate(slots);
      Random random = new Random(slots);
      long[] position = new long[slots];
      long[] fingerprint = new long[slots];
      for (int round = 0; round < 3; round++) {
        for (int i = 0; i < slots; i++) {
          int slot = random.nextInt(slots);
          position[slot] = random.nextLong() & 0xFFFFFFFFL;
          fingerprint[slot] = random.nextInt(256);
          EntryTable.set(table, slot, position[slot], fingerprint[slot]);
        }
        for (int i = 0; i < slots; i++) {
          long entry = EntryTable.get(table, i);
          assertEquals(position[i], entry & 0xFFFFFFFFL);
          assertEquals(fingerprint[i], entry >>> 32);
        }
      }
    }
    long[] table = EntryTable.allocate(3);
    EntryTable.set(table, 2, 0xFFFFFFFFL, 0xFF);
    assertEquals(0, EntryTable.get(table, 0));
    assertEquals(0, EntryTable.get(table, 1));
    assertEquals((1L << 40) - 1, EntryTable.get(table, 2));
  }

  @Test
  public void radixSortMatchesAStableSort() {
    Random random = new Random(5);
    for (int n : new int[] {0, 1, 2, 3, 100, 5000}) {
      for (int bits : new int[] {1, 8, 20, 64}) {
        long[] keys = new long[n + 3];
        long[] payload = new long[n + 3];
        Long[][] expected = new Long[n][];
        for (int i = 0; i < n; i++) {
          keys[i] = bits == 64 ? random.nextLong() : random.nextLong() >>> (64 - bits) << 3;
          payload[i] = i;
          expected[i] = new Long[] {keys[i], (long) i};
        }
        Arrays.sort(expected, (a, b) -> Long.compareUnsigned(a[0], b[0])); // stable for objects
        long[] keysOnly = keys.clone();
        GroupSorter.sort(keys, payload, n);
        GroupSorter.sort(keysOnly, null, n);
        for (int i = 0; i < n; i++) {
          assertEquals((long) expected[i][0], keys[i]);
          assertEquals((long) expected[i][1], payload[i]);
          assertEquals(keys[i], keysOnly[i]);
        }
        assertEquals(Arrays.stream(keys, 0, n).distinct().count(), GroupSorter.countRuns(keys, n));
      }
    }
  }

  @Test
  public void stagingBufferKeepsRecordsInOrder() {
    StagingBuffer staging = new StagingBuffer();
    Random random = new Random(3);
    int n = 20_000;
    byte[][] keys = new byte[n][];
    byte[][] rows = new byte[n][];
    long[] address = new long[n];
    for (int i = 0; i < n; i++) {
      // a few records larger than a staging chunk
      keys[i] = new byte[random.nextInt(40)];
      rows[i] = new byte[i % 7000 == 6999 ? 5_000_000 : random.nextInt(600)];
      random.nextBytes(keys[i]);
      random.nextBytes(rows[i]);
      address[i] = staging.append(keys[i], Mem.BYTE_ARRAY_OFFSET, keys[i].length, rows[i], Mem.BYTE_ARRAY_OFFSET,
          rows[i].length);
    }
    assertEquals(n, staging.records());
    long a = staging.first();
    for (int i = 0; i < n; i++) {
      assertEquals(address[i], a);
      assertEquals(keys[i].length, staging.keyLength(a));
      assertEquals(rows[i].length, staging.rowLength(a));
      byte[] key = new byte[keys[i].length];
      byte[] row = new byte[rows[i].length];
      Mem.copy(staging.base(a), staging.keyOffset(a), key, Mem.BYTE_ARRAY_OFFSET, key.length);
      Mem.copy(staging.base(a), staging.rowOffset(a), row, Mem.BYTE_ARRAY_OFFSET, row.length);
      assertArrayEquals(keys[i], key);
      assertArrayEquals(rows[i], row);
      a = staging.next(a);
    }
    assertEquals(-1, a);
    assertEquals(-1, new StagingBuffer().first());
  }

  @Test
  public void unsignedMultiplyHighMatchesThePortableForm() {
    // Mem.mulHiU uses Math.unsignedMultiplyHigh on JDK 18+ and the portable form on 17: same values
    java.util.Random random = new java.util.Random(5);
    java.math.BigInteger two64 = java.math.BigInteger.ONE.shiftLeft(64);
    long[] as = {0, 1, -1, Long.MIN_VALUE, Long.MAX_VALUE, 0x8000000000000001L, 0xFFFFFFFFL, 1L << 32};
    long[] ns = {0, 1, 2, 3, 255, 1 << 20, Integer.MAX_VALUE, (1L << 40) + 7, Long.MAX_VALUE};
    for (int i = 0; i < 20000; i++) {
      long a = i < as.length * ns.length ? as[i % as.length] : random.nextLong();
      long n = i < as.length * ns.length ? ns[i / as.length] : random.nextLong() >>> (1 + random.nextInt(62));
      java.math.BigInteger ua = java.math.BigInteger.valueOf(a);
      if (a < 0) {
        ua = ua.add(two64);
      }
      long expected = ua.multiply(java.math.BigInteger.valueOf(n)).shiftRight(64).longValue();
      org.junit.Assert.assertEquals(expected, Mem.mulHiUPortable(a, n));
      org.junit.Assert.assertEquals(expected, Mem.mulHiU(a, n));
    }
    System.out.println("MEASURE unsignedMultiplyHigh intrinsic path = " + Mem.usesUnsignedMultiplyHigh()
        + " on Java " + System.getProperty("java.version"));
  }
}
