/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.Test;

/**
 * The build: rows written in arrival order, layout changes found while rows
 * arrive, the rewrite passes, the radix sort of the hashes, several build threads, limits and replay.
 */
public class BuildRewriteTest {

  private static CompactIndexBuilder.Options options(int chunkShift) {
    CompactIndexBuilder.Options o = new CompactIndexBuilder.Options();
    o.chunkShift = chunkShift;
    return o;
  }

  /** One appended record. */
  private static final class Rec {
    final long longKey;
    final byte[] key;
    final byte[] row;

    Rec(long longKey, byte[] key, byte[] row) {
      this.longKey = longKey;
      this.key = key;
      this.row = row;
    }
  }

  private static byte[] bytes(Random random, int length) {
    byte[] b = new byte[length];
    random.nextBytes(b);
    return b;
  }

  private static CompactIndexBuilder fill(boolean longKeys, List<Rec> records, CompactIndexBuilder.Options o) {
    CompactIndexBuilder builder = new CompactIndexBuilder(longKeys, o);
    for (Rec r : records) {
      if (longKeys) {
        builder.appendLong(r.longKey, r.row, Mem.BYTE_ARRAY_OFFSET, r.row.length);
      } else {
        builder.appendBytes(r.key, Mem.BYTE_ARRAY_OFFSET, r.key.length, r.row, Mem.BYTE_ARRAY_OFFSET, r.row.length);
      }
    }
    return builder;
  }

  /** Expected rows per key, newest first. */
  private static Map<Object, List<byte[]>> expected(boolean longKeys, List<Rec> records) {
    Map<Object, List<byte[]>> map = new LinkedHashMap<>();
    for (Rec r : records) {
      Object key = longKeys ? (Object) r.longKey : ByteBuffer.wrap(r.key);
      map.computeIfAbsent(key, k -> new ArrayList<>()).add(0, r.row);
    }
    return map;
  }

  private static void check(String clue, boolean longKeys, List<Rec> records, CompactIndex index) {
    Map<Object, List<byte[]>> expected = expected(longKeys, records);
    assertEquals(clue, expected.size(), index.numKeys());
    assertEquals(clue, records.size(), index.numRows());
    for (Map.Entry<Object, List<byte[]>> e : expected.entrySet()) {
      long position = longKeys ? index.lookupLong((Long) e.getKey())
          : TestSupport.lookupBytes(index, ((ByteBuffer) e.getKey()).array());
      assertNotEquals(clue, 0, position);
      List<byte[]> rows = TestSupport.rows(index, position);
      assertEquals(clue, e.getValue().size(), rows.size());
      for (int i = 0; i < rows.size(); i++) {
        assertArrayEquals(clue + " row " + i, e.getValue().get(i), rows.get(i));
      }
    }
    long keys = 0;
    CompactIndex.KeyCursor cursor = index.keyCursor();
    while (cursor.next()) {
      keys++;
    }
    assertEquals(clue, expected.size(), keys);
  }

  /** Builds with one and with four threads, checks both and the round trip; the results must be identical. */
  private static CompactIndex buildAndCheck(String clue, boolean longKeys, List<Rec> records,
      CompactIndexBuilder.Options o) throws Exception {
    o.threads = 1;
    CompactIndex one = fill(longKeys, records, o).build();
    o.threads = 4;
    CompactIndex four = fill(longKeys, records, o).build();
    byte[] serialized = TestSupport.serialize(one);
    assertArrayEquals(clue + ": threads", serialized, TestSupport.serialize(four));
    CompactIndex copy = TestSupport.deserialize(serialized);
    assertEquals(clue, one.sizeInBytes(), copy.sizeInBytes());
    for (CompactIndex index : new CompactIndex[] {one, four, copy}) {
      check(clue, longKeys, records, index);
    }
    return one;
  }

  // ---------------------------------------------------------------- the sort

  @Test
  public void radixPairsMatchAStableSort() {
    Random random = new Random(5);
    int[] sizes = {0, 1, 2, 100, 4095, 4096, 4097, 50_000, 300_000};
    for (int n : sizes) {
      for (int shape = 0; shape < 7; shape++) {
        long[] values = new long[n];
        int[] payload = new int[n];
        for (int i = 0; i < n; i++) {
          long x = random.nextLong();
          switch (shape) {
            case 0: break;                                   // uniform
            case 1: x &= 0xFFFF; break;                      // small values, many ties
            case 2: x &= 0xFFFL << 48; break;                // a weak hash: ties on everything else
            case 3: x = 7; break;                            // one value
            case 4: x = (x & 0xFF) | (x & (0xFFL << 56)); break; // ties in the middle bytes
            case 5: x = 1_000_000L + (x & 0x3FFFF); break;    // dense slots
            default: x = i % 3 == 0 ? x : x & 0xFFFFFFFFL; break; // a mix
          }
          values[i] = x;
          payload[i] = i;
        }
        Integer[] order = new Integer[n];
        for (int i = 0; i < n; i++) {
          order[i] = i;
        }
        Arrays.sort(order, Comparator.comparing((Integer i) -> values[i], Long::compareUnsigned));
        long[] before = values.clone();
        for (int threads : new int[] {1, 4}) {
          RadixPairs sorted = RadixPairs.sort(values, payload, n, threads);
          RadixPairs valuesOnly = RadixPairs.sort(values, null, n, threads);
          assertArrayEquals(before, values);
          for (int i = 0; i < n; i++) {
            String clue = "n=" + n + " shape=" + shape + " i=" + i;
            assertEquals(clue, values[order[i]], sorted.values[i]);
            assertEquals(clue, (int) order[i], sorted.payload[i]);
            assertEquals(clue, values[order[i]], valuesOnly.values[i]);
          }
        }
      }
    }
  }

  @Test
  public void perfectHashDoesNotDependOnTheThreadCount() throws Exception {
    Random random = new Random(9);
    int n = 1_500_000;
    long[] hashes = new long[n];
    for (int i = 0; i < n; i++) {
      hashes[i] = Hash64.hashLong(i, 3) ^ random.nextInt(1);
    }
    byte[] reference = null;
    for (int threads : new int[] {1, 2, 4, 16}) {
      Mphf mphf = MphfBuilder.build(hashes, n, MphfBuilder.DEFAULT_LAMBDA, MphfBuilder.DEFAULT_ALPHA, threads);
      assertTrue(mphf.numParts() > 4);
      java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
      mphf.writeTo(new java.io.DataOutputStream(bytes));
      if (reference == null) {
        reference = bytes.toByteArray();
        boolean[] taken = new boolean[mphf.numSlots()];
        for (long h : hashes) {
          int slot = mphf.slot(h);
          assertTrue(!taken[slot]);
          taken[slot] = true;
        }
      } else {
        assertArrayEquals("threads=" + threads, reference, bytes.toByteArray());
      }
    }
  }

  // ---------------------------------------------------------------- arrival order

  @Test
  public void uniqueRowsStayInArrivalOrder() throws Exception {
    Random random = new Random(11);
    for (boolean longKeys : new boolean[] {true, false}) {
      for (int rowBytes : new int[] {24, -1}) {
        List<Rec> records = new ArrayList<>();
        for (int i = 0; i < 20_000; i++) {
          long k = Hash64.hashLong(i, 1);
          byte[] row = bytes(random, rowBytes >= 0 ? rowBytes : 8 * random.nextInt(9));
          records.add(new Rec(k, ByteBuffer.allocate(8).putLong(k).array(), row));
        }
        CompactIndexBuilder.Options o = options(8);
        // the key is the first word of a 24-byte row in the row-key variant below; here it is stored
        CompactIndex index = buildAndCheck("arrival " + longKeys + " " + rowBytes, longKeys, records, o);
        assertTrue(index.header().unique);
        long previous = 0;
        for (Rec r : records) {
          long position = longKeys ? index.lookupLong(r.longKey) : TestSupport.lookupBytes(index, r.key);
          assertTrue("positions rise with the arrival order", position > previous);
          previous = position;
        }
      }
    }
  }

  // ---------------------------------------------------------------- layout changes while rows arrive

  @Test
  public void aLateRowOfAnotherSizeTurnsFixedRowsIntoVariableOnes() throws Exception {
    Random random = new Random(13);
    for (boolean longKeys : new boolean[] {true, false}) {
      for (int at : new int[] {1, 2, 2999, 3000}) {
        for (int dup : new int[] {1, 3}) {
          List<Rec> records = new ArrayList<>();
          for (int i = 0; i <= 3000; i++) {
            long k = Hash64.hashLong(i / dup, 2);
            records.add(new Rec(k, ByteBuffer.allocate(8).putLong(k).array(), bytes(random, i == at ? 40 : 16)));
          }
          String clue = "late row size: long=" + longKeys + " at=" + at + " dup=" + dup;
          CompactIndex index = buildAndCheck(clue, longKeys, records, options(7));
          assertEquals(clue, FormatHeader.VALUE_VAR, index.header().valueMode);
          // without the odd row the same data is stored with fixed rows
          records.remove(at);
          index = buildAndCheck(clue, longKeys, records, options(7));
          assertEquals(clue, FormatHeader.VALUE_FIXED, index.header().valueMode);
        }
      }
    }
  }

  @Test
  public void aLateKeyOfAnotherSizeAddsTheLengthWord() throws Exception {
    Random random = new Random(17);
    for (int at : new int[] {1, 1500, 3000}) {
      for (boolean rows : new boolean[] {true, false}) {
        List<Rec> records = new ArrayList<>();
        for (int i = 0; i <= 3000; i++) {
          byte[] key = ByteBuffer.allocate(i == at ? 13 : 8).putLong(Hash64.hashLong(i, 5)).array();
          records.add(new Rec(0, key, rows ? bytes(random, 24) : new byte[0]));
        }
        String clue = "late key size at=" + at + " rows=" + rows;
        CompactIndexBuilder.Options o = options(7);
        o.storeValues = rows;
        CompactIndex index = buildAndCheck(clue, false, records, o);
        assertEquals(clue, -1, index.header().fixedKeyBytes);
        assertTrue(clue, index.layout().hasMeta);
        records.remove(at);
        index = buildAndCheck(clue, false, records, o);
        assertEquals(clue, 8, index.header().fixedKeyBytes);
        assertTrue(clue, !index.layout().hasMeta);
      }
    }
  }

  private static byte[] rowWithKey(Random random, int words, int word, long key) {
    byte[] row = bytes(random, 8 * words);
    ByteBuffer.wrap(row).order(java.nio.ByteOrder.LITTLE_ENDIAN).putLong(8 * word, key);
    return row;
  }

  @Test
  public void aRowTooShortForItsKeyFieldsBringsTheStoredKeyBack() throws Exception {
    Random random = new Random(19);
    RowKey rowKey = new RowKey(new int[] {2}, new int[] {64}, new int[] {64});
    for (int at : new int[] {0, 1, 2000, 4000}) {
      for (int dup : new int[] {1, 2}) {
        List<Rec> records = new ArrayList<>();
        for (int i = 0; i <= 4000; i++) {
          long k = Hash64.hashLong(i / dup, 2);
          records.add(new Rec(k, null, i == at ? bytes(random, 16) : rowWithKey(random, 3, 2, k)));
        }
        String clue = "short row at=" + at + " dup=" + dup;
        CompactIndexBuilder.Options o = options(7);
        o.rowKey = rowKey;
        CompactIndex index = buildAndCheck(clue, true, records, o);
        assertTrue(clue, index.header().rowKey == null && index.layout().longKeyWords == 1);
        records.remove(at);
        index = buildAndCheck(clue, true, records, o);
        assertTrue(clue, index.header().rowKey != null && index.layout().longKeyWords == 0);
      }
    }
  }

  // ---------------------------------------------------------------- the rewrite passes

  @Test
  public void denseKeysWithoutARowKeyDropTheSpeculativeKeyWord() throws Exception {
    Random random = new Random(23);
    for (int rowBytes : new int[] {0, 16, -1}) {
      for (int dup : new int[] {1, 4}) {
        for (int shift : new int[] {5, 22}) {
          List<Rec> records = new ArrayList<>();
          for (int i = 0; i < 6000; i++) {
            long k = 500 + (i * 7919L) % (6000 / dup);
            records.add(new Rec(k, null, bytes(random, rowBytes >= 0 ? rowBytes : 8 * random.nextInt(4))));
          }
          String clue = "dense rowBytes=" + rowBytes + " dup=" + dup + " shift=" + shift;
          // the dense table (direct records are checked below)
          CompactIndexBuilder.Options o = options(shift);
          o.denseDirect = false;
          CompactIndex index = buildAndCheck(clue, true, records, o);
          assertTrue(clue, index.longIndex().isDense() && !index.longIndex().isDirect());
          assertEquals(clue, dup == 1 ? 0 : 1, index.layout().longHeadWords);
          if (rowBytes == 16 && dup == 1) {
            // nothing but the rows and the header word
            assertEquals(clue, 1 + 2 * 6000, index.arena().usedWords());
          }
          // direct records (forced: these keys arrive scattered, so at 2^5-word chunks the default keeps the
          // table for the build peak): unique keys of one row size (the range is full: no presence bitmap)
          CompactIndexBuilder.Options forced = options(shift);
          forced.forceDenseDirect = true;
          index = buildAndCheck(clue, true, records, forced);
          assertTrue(clue, index.longIndex().isDense());
          assertEquals(clue, dup == 1 && rowBytes > 0, index.longIndex().isDirect());
          if (rowBytes == 16 && dup == 1) {
            // the rows at their slots, the header word and the first word of every other chunk
            long chunks = LongIndex.directChunks(6000, 2, shift);
            assertEquals(clue, 2 * 6000 + chunks, index.arena().usedWords());
            assertFalse(clue, index.longIndex().hasPresence());
          }
        }
      }
    }
  }

  @Test
  public void duplicateGroupsAcrossManyChunks() throws Exception {
    Random random = new Random(29);
    for (boolean longKeys : new boolean[] {true, false}) {
      for (int rowBytes : new int[] {8, -1}) {
        List<Rec> records = new ArrayList<>();
        // a few heavy keys, many single ones, rows of one key far apart
        for (int i = 0; i < 30_000; i++) {
          long k = i % 5 == 0 ? random.nextInt(7) : Hash64.hashLong(i, 9);
          byte[] key = ByteBuffer.allocate(i % 2 == 0 || longKeys ? 8 : 11).putLong(k).array();
          records.add(new Rec(k, key, bytes(random, rowBytes >= 0 ? rowBytes : 8 * random.nextInt(6))));
        }
        CompactIndexBuilder.Options o = options(6);
        o.allowDense = false;
        CompactIndex index = buildAndCheck("dups long=" + longKeys + " rowBytes=" + rowBytes, longKeys, records, o);
        assertTrue(!index.header().unique);
        if (rowBytes >= 0) {
          assertTrue(index.arena().chunks().length > 1000);
        } else {
          // rows with a length word: the heavy keys (430 to 860 rows each) do not fit into 64-word chunks, so the
          // relation takes chunks large enough for one heavy key
          assertEquals(FormatHeader.VALUE_VAR, index.header().valueMode);
          assertTrue("shift " + index.arena().shift() + " chunks " + index.arena().chunks().length,
              index.arena().shift() >= 11 && index.arena().shift() <= 13 && index.arena().chunks().length > 10);
          assertTrue(index.arena().chunks().length > 10);
        }
      }
    }
  }

  /** A stand-in for the v2 encoder: rows of 24 bytes become one word. */
  private static final RowTransform SUM = new RowTransform() {
    @Override
    public int rowBytes() {
      return 24;
    }

    @Override
    public int words() {
      return 1;
    }

    @Override
    public void apply(long[] src, int srcIndex, long[] dst, int dstIndex) {
      dst[dstIndex] = src[srcIndex] * 31 + src[srcIndex + 1] * 17 + src[srcIndex + 2];
    }
  };

  private static byte[] summed(byte[] row) {
    ByteBuffer b = ByteBuffer.wrap(row).order(java.nio.ByteOrder.LITTLE_ENDIAN);
    long sum = b.getLong(0) * 31 + b.getLong(8) * 17 + b.getLong(16);
    return ByteBuffer.allocate(8).order(java.nio.ByteOrder.LITTLE_ENDIAN).putLong(sum).array();
  }

  @Test
  public void aTransformReencodesTheRowsInEveryRewritePath() throws Exception {
    Random random = new Random(31);
    RowKey rowKey = new RowKey(new int[] {1}, new int[] {64}, new int[] {64});
    for (int variant = 0; variant < 16; variant++) {
      boolean longKeys = (variant & 1) == 0;
      boolean dense = (variant & 2) != 0;
      int dup = (variant & 4) != 0 ? 3 : 1;
      boolean withRowKey = (variant & 8) != 0;
      List<Rec> records = new ArrayList<>();
      List<Rec> encoded = new ArrayList<>();
      for (int i = 0; i < 9000; i++) {
        long k = dense ? 77 + (i * 31L) % (9000 / dup) : Hash64.hashLong(i / dup, 4);
        byte[] row = rowWithKey(random, 3, 1, k);
        byte[] key = ByteBuffer.allocate(8).putLong(k).array();
        records.add(new Rec(k, key, row));
        encoded.add(new Rec(k, key, summed(row)));
      }
      String clue = "transform variant=" + variant;
      for (int threads : new int[] {1, 4}) {
        CompactIndexBuilder.Options o = options(variant % 3 == 0 ? 6 : 22);
        o.threads = threads;
        o.rowKey = longKeys && withRowKey ? rowKey : null;
        CompactIndexBuilder builder = fill(longKeys, records, o);
        builder.transform(SUM);
        CompactIndex index = builder.build();
        assertEquals(clue, FormatHeader.VALUE_ENCODED, index.header().valueMode);
        assertEquals(clue, 1, index.header().fixedRowWords);
        // encoded rows do not hold the key: it is stored (perfect hash) or is the slot (dense)
        assertTrue(clue, index.header().rowKey == null);
        if (longKeys) {
          assertEquals(clue, dense, index.longIndex().isDense());
        }
        check(clue, longKeys, encoded, index);
        check(clue, longKeys, encoded, TestSupport.deserialize(TestSupport.serialize(index)));
      }
      // rows of another size: the transform does not apply and the rows are stored as they are
      List<Rec> other = new ArrayList<>(records);
      other.add(new Rec(-5, new byte[] {1, 2, 3}, bytes(random, 32)));
      CompactIndexBuilder builder = fill(longKeys, other, options(22));
      builder.transform(SUM);
      CompactIndex index = builder.build();
      assertEquals(clue, FormatHeader.VALUE_VAR, index.header().valueMode);
      check(clue, longKeys, other, index);
    }
  }

  @Test
  public void aKeyDescriptionThatDoesNotMatchTheRowsIsAFallbackAlsoWhenTheRowsAreEncoded() throws Exception {
    Random random = new Random(33);
    for (boolean encode : new boolean[] {false, true}) {
      for (boolean dense : new boolean[] {false, true}) {
        CompactIndexBuilder.Options o = options(22);
        o.rowKey = new RowKey(new int[] {1}, new int[] {64}, new int[] {64});
        o.allowDense = dense;
        List<Rec> records = new ArrayList<>();
        for (int i = 0; i < 3000; i++) {
          long k = dense ? 50 + i : Hash64.hashLong(i, 4);
          // row 1234 does not hold its key
          records.add(new Rec(k, null, rowWithKey(random, 3, 1, i == 1234 ? k + 1 : k)));
        }
        CompactIndexBuilder builder = fill(true, records, o);
        if (encode) {
          builder.transform(SUM);
        }
        if (dense) {
          // the dense table does not read keys from rows: nothing is wrong
          assertTrue(builder.build().longIndex().isDense());
        } else {
          try {
            builder.build();
            fail("encode=" + encode);
          } catch (BuildFallbackException e) {
            assertEquals("rowKeyMismatch", e.reason());
          }
          assertReplay("rowKeyMismatch encode=" + encode, true, records, builder);
        }
      }
    }
  }

  // ---------------------------------------------------------------- limits and replay

  private static void assertReplay(String clue, boolean longKeys, List<Rec> records, CompactIndexBuilder builder) {
    CompactIndexBuilder.Replay replay = builder.replay();
    for (Rec r : records) {
      assertTrue(clue, replay.next());
      byte[] row = new byte[replay.rowLength()];
      Mem.copy(replay.base(), replay.rowOffset(), row, Mem.BYTE_ARRAY_OFFSET, row.length);
      assertArrayEquals(clue, r.row, row);
      if (!longKeys) {
        byte[] key = new byte[replay.keyLength()];
        Mem.copy(replay.base(), replay.keyOffset(), key, Mem.BYTE_ARRAY_OFFSET, key.length);
        assertArrayEquals(clue, r.key, key);
      }
    }
    assertTrue(clue, !replay.next());
  }

  @Test
  public void aLimitHitWhileRowsArriveIsReportedByBuildAndEveryRowCanBeReplayed() throws Exception {
    Random random = new Random(37);
    for (boolean longKeys : new boolean[] {true, false}) {
      for (int scenario = 0; scenario < 4; scenario++) {
        CompactIndexBuilder.Options o = options(6);
        String reason;
        List<Rec> records = new ArrayList<>();
        for (int i = 0; i < 2000; i++) {
          long k = Hash64.hashLong(i % 1500, 6);
          int rowBytes = 16;
          if (scenario == 1 && i == 700) {
            rowBytes = 8 * 80; // larger than a chunk of 64 words
          } else if (scenario == 2 && i == 1900) {
            rowBytes = 24;     // the rewrite with length words does not fit under the limit
          } else if (scenario == 3) {
            rowBytes = 8 * random.nextInt(5);
          }
          records.add(new Rec(k, ByteBuffer.allocate(8).putLong(k).array(), bytes(random, rowBytes)));
        }
        if (scenario == 0) {
          o.maxArenaWords = 3000;
          reason = "arenaTooLarge";
        } else if (scenario == 1) {
          reason = "unitTooLarge";
        } else if (scenario == 2) {
          o.maxArenaWords = 6100;
          reason = "arenaTooLarge";
        } else {
          // one chunk, variable rows: the rows fit as they arrive (key + length + row each); the final arena
          // (1500 heads with a row count, 2000 rows) is 1000 words larger and does not
          o = options(22);
          o.maxArenaWords = rawWords(records) + 300;
          reason = "arenaTooLarge";
        }
        String clue = "limit long=" + longKeys + " scenario=" + scenario;
        CompactIndexBuilder builder = fill(longKeys, records, o);
        assertEquals(clue, records.size(), builder.numRecords());
        assertReplay(clue + " before build", longKeys, records, builder);
        try {
          builder.build();
          fail(clue);
        } catch (BuildFallbackException e) {
          assertEquals(clue, reason, e.reason());
        }
        assertReplay(clue + " after build", longKeys, records, builder);
      }
    }
  }

  /** Words the records take in arrival order in one chunk: a key word, a length word and the row each. */
  private static long rawWords(List<Rec> records) {
    long words = 1;
    for (Rec r : records) {
      words += 2 + r.row.length / 8;
    }
    return words;
  }

  @Test
  public void aFailedPerfectHashLeavesTheRowsReadable() throws Exception {
    Random random = new Random(41);
    for (boolean longKeys : new boolean[] {true, false}) {
      List<Rec> records = new ArrayList<>();
      for (int i = 0; i < 5000; i++) {
        records.add(new Rec(i, ByteBuffer.allocate(8).putLong(i).array(), bytes(random, 8 * random.nextInt(3))));
      }
      CompactIndexBuilder.Options o = options(8);
      o.weakHashMask = 0xFFL << 48;
      o.weakSeeds = 100;
      o.maxSeeds = 3;
      o.allowDense = false;
      CompactIndexBuilder builder = fill(longKeys, records, o);
      try {
        builder.build();
        fail();
      } catch (BuildFallbackException e) {
        assertEquals("perfectHash", e.reason());
      }
      assertReplay("perfectHash long=" + longKeys, longKeys, records, builder);
    }
  }
}
