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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.Test;

/** LongIndex (dense and MPHF), BytesIndex, the chunked arena, the serialized format. */
public class CompactIndexTest {

  private static CompactIndexBuilder.Options options(int chunkShift) {
    CompactIndexBuilder.Options o = new CompactIndexBuilder.Options();
    o.chunkShift = chunkShift;
    return o;
  }

  private static byte[] randomRow(Random random, int fixedBytes) {
    byte[] row = new byte[fixedBytes >= 0 ? fixedBytes : 8 * random.nextInt(12)];
    random.nextBytes(row);
    return row;
  }

  private static void assertRows(String clue, List<byte[]> expected, List<byte[]> actual) {
    assertEquals(clue, expected.size(), actual.size());
    for (int i = 0; i < expected.size(); i++) {
      assertArrayEquals(clue + " row " + i, expected.get(i), actual.get(i));
    }
  }

  /** The rows of a key come back in reverse arrival order, as from both stock relations. */
  private static List<byte[]> stockOrder(List<byte[]> arrival) {
    List<byte[]> reversed = new ArrayList<>(arrival);
    java.util.Collections.reverse(reversed);
    return reversed;
  }

  /** Builds from a reference map, checks every key, misses, the key cursor, and the same after a round trip. */
  private static CompactIndex checkLong(String clue, Map<Long, List<byte[]>> reference, long[] misses,
      CompactIndexBuilder.Options o, Random shuffle) throws Exception {
    List<long[]> order = new ArrayList<>();
    for (Map.Entry<Long, List<byte[]>> e : reference.entrySet()) {
      for (int i = 0; i < e.getValue().size(); i++) {
        order.add(new long[] {e.getKey(), i});
      }
    }
    // interleave the groups; rows of a key keep their relative order
    List<long[]> shuffled = new ArrayList<>(order);
    java.util.Collections.shuffle(shuffled, shuffle);
    Map<Long, Integer> nextRow = new LinkedHashMap<>();
    CompactIndexBuilder builder = new CompactIndexBuilder(true, o);
    for (long[] item : shuffled) {
      int rowIndex = nextRow.merge(item[0], 1, Integer::sum) - 1;
      byte[] row = reference.get(item[0]).get(rowIndex);
      builder.appendLong(item[0], row, Mem.BYTE_ARRAY_OFFSET, o.storeValues ? row.length : 0);
    }
    CompactIndex built = builder.build();
    CompactIndex copy = TestSupport.deserialize(TestSupport.serialize(built));
    CompactIndex copy2 = TestSupport.deserialize(TestSupport.serialize(copy));
    assertArrayEquals(TestSupport.serialize(built), TestSupport.serialize(copy2));
    for (CompactIndex index : new CompactIndex[] {built, copy, copy2}) {
      TestSupport.checkVarGroupsInOneChunk(clue, index);
      assertEquals(clue, reference.size(), index.numKeys());
      assertEquals(clue, built.sizeInBytes(), index.sizeInBytes());
      for (Map.Entry<Long, List<byte[]>> e : reference.entrySet()) {
        long position = index.lookupLong(e.getKey());
        assertNotEquals(clue + " key " + e.getKey(), 0, position);
        List<byte[]> expected = stockOrder(e.getValue());
        if (o.dedupe) {
          expected = e.getValue().subList(0, 1);
        }
        if (!o.storeValues) {
          List<byte[]> empty = new ArrayList<>();
          for (int i = 0; i < expected.size(); i++) {
            empty.add(new byte[0]);
          }
          expected = empty;
        }
        assertRows(clue + " key " + e.getKey(), expected, TestSupport.rows(index, position));
      }
      for (long miss : misses) {
        if (!reference.containsKey(miss)) {
          assertEquals(clue + " miss " + miss, 0, index.lookupLong(miss));
        }
      }
      Set<Long> keys = new HashSet<>();
      CompactIndex.KeyCursor cursor = index.keyCursor();
      while (cursor.next()) {
        assertTrue(keys.add(cursor.longKey()));
        assertEquals(index.lookupLong(cursor.longKey()), cursor.position());
      }
      assertEquals(clue, reference.keySet(), keys);
    }
    return built;
  }

  private static long[] commonMisses(Random random) {
    long[] misses = new long[2000];
    for (int i = 0; i < misses.length; i++) {
      misses[i] = i < 1000 ? random.nextLong() : random.nextInt(100_000) - 50_000;
    }
    misses[0] = Long.MIN_VALUE;
    misses[1] = Long.MAX_VALUE;
    misses[2] = 0;
    misses[3] = -1;
    return misses;
  }

  @Test
  public void denseRule() {
    // dense when the range is below 1024 or more than minDensity (0.3) of the range is used
    assertTrue(LongIndex.chooseDense(0, 1022, 1));
    assertTrue(LongIndex.chooseDense(-500, 523, 2));
    assertFalse(LongIndex.chooseDense(0, 1024, 2));
    assertTrue(LongIndex.chooseDense(0, 3331, 1000));   // 3332 * 0.3 = 999.6 < 1000
    assertFalse(LongIndex.chooseDense(0, 3333, 1000));  // 3334 * 0.3 = 1000.2, not below
    // the configurable density; ranges below 1024 are dense whatever it is
    assertTrue(LongIndex.chooseDense(0, 9_998, 1000, 0.1));
    assertFalse(LongIndex.chooseDense(0, 10_000, 1000, 0.1));
    assertFalse(LongIndex.chooseDense(0, 1_999, 1000, 0.5));
    assertTrue(LongIndex.chooseDense(0, 1_998, 1000, 0.5));
    assertTrue(LongIndex.chooseDense(0, 999, 1000, 1.0));
    assertFalse(LongIndex.chooseDense(0, 1_999, 1999, 1.0));
    assertTrue(LongIndex.chooseDense(0, 1_023, 1, 1.0));
    assertTrue(LongIndex.chooseDense(0, 1_023, 1, 0.99));
    assertTrue(LongIndex.chooseDense(1_000_000, 1_999_999, 1_000_000));
    assertTrue(LongIndex.chooseDense(0, 3_299_999, 1_000_000));
    assertFalse(LongIndex.chooseDense(0, 3_400_000, 1_000_000));
    // range overflow
    assertFalse(LongIndex.chooseDense(Long.MIN_VALUE, Long.MAX_VALUE, 1L << 40));
    assertFalse(LongIndex.chooseDense(-2, Long.MAX_VALUE, 1L << 40));
    assertFalse(LongIndex.chooseDense(Long.MIN_VALUE, 0, 3));
    // a table that would not fit in one array
    assertFalse(LongIndex.chooseDense(0, 3_000_000_000L, 2_000_000_000L));
    assertTrue(LongIndex.chooseDense(Long.MAX_VALUE - 5, Long.MAX_VALUE, 3));
    assertTrue(LongIndex.chooseDense(Long.MIN_VALUE, Long.MIN_VALUE + 5, 3));
  }

  @Test
  public void longKeysRandomized() throws Exception {
    long[] seeds = {1, 2, 3, 4, 5, 6, 7, 8};
    for (long seed : seeds) {
      for (int variant = 0; variant < 24; variant++) {
        Random random = new Random(seed * 1000 + variant);
        boolean wantDense = (variant & 1) == 0;
        int dupMode = (variant >> 1) % 3;          // unique, ~50% duplicates, skewed
        int valueMode = (variant >> 1) / 3;        // var rows, fixed rows, no values, dedupe
        int chunkShift = new int[] {5, 7, 22}[random.nextInt(3)];
        int n = new int[] {1, 2, 17, 500, 3000}[random.nextInt(5)];
        String clue = "seed=" + seed + " variant=" + variant + " n=" + n + " chunkShift=" + chunkShift;
        CompactIndexBuilder.Options o = options(chunkShift);
        o.storeValues = valueMode < 2;
        o.dedupe = valueMode == 3;
        Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
        long base = random.nextBoolean() ? random.nextLong() >> 2 : random.nextInt(1000) - 500;
        int fixed = valueMode == 1 ? 8 * (1 + random.nextInt(4)) : -1;
        for (int i = 0; i < n; i++) {
          long key = wantDense ? base + random.nextInt(2 * n) : random.nextLong();
          int copies = dupMode == 0 ? 1 : dupMode == 1 ? 1 + random.nextInt(2)
              : (random.nextInt(50) == 0 ? 200 : 1);
          List<byte[]> rows = reference.computeIfAbsent(key, k -> new ArrayList<>());
          for (int c = 0; c < copies; c++) {
            rows.add(randomRow(random, fixed));
          }
        }
        CompactIndex index = checkLong(clue, reference, commonMisses(random), o, random);
        if (n >= 500) {
          assertEquals(clue, wantDense, index.longIndex().isDense());
        }
        boolean single = reference.values().stream().allMatch(rows -> rows.size() == 1);
        assertEquals(clue, single || o.dedupe, index.header().unique);
        {
        }
        if (valueMode == 1) {
          assertEquals(clue, FormatHeader.VALUE_FIXED, index.header().valueMode);
        }
      }
    }
  }

  @Test
  public void longKeyBoundaries() throws Exception {
    Random random = new Random(11);
    long[][] keySets = {
        {Long.MIN_VALUE, Long.MAX_VALUE},
        {Long.MIN_VALUE, Long.MAX_VALUE, 0, -1, 1},
        {Long.MAX_VALUE},
        {Long.MIN_VALUE},
        {Long.MAX_VALUE - 3, Long.MAX_VALUE - 1, Long.MAX_VALUE},
        {Long.MIN_VALUE, Long.MIN_VALUE + 2, Long.MIN_VALUE + 1000},
        {-1, 0},
        {0},
        {Long.MIN_VALUE, -1},     // range = MAX: no overflow, but far too sparse
        {-2, Long.MAX_VALUE},     // range overflows
    };
    long[] misses = {Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MIN_VALUE + 3, -2, -1, 0, 1, 2, 1000,
        Long.MAX_VALUE - 2, Long.MAX_VALUE - 1, Long.MAX_VALUE, Long.MAX_VALUE - 4, Long.MIN_VALUE + 1001};
    for (long[] keys : keySets) {
      for (boolean allowDense : new boolean[] {true, false}) {
        Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
        for (long key : keys) {
          List<byte[]> rows = new ArrayList<>();
          rows.add(randomRow(random, -1));
          rows.add(randomRow(random, -1));
          reference.put(key, rows);
        }
        CompactIndexBuilder.Options o = options(6);
        o.allowDense = allowDense;
        CompactIndex index = checkLong(java.util.Arrays.toString(keys) + " dense=" + allowDense, reference,
            misses, o, random);
        if (!allowDense) {
          assertFalse(index.longIndex().isDense());
        }
      }
    }
  }

  @Test
  public void emptyRelations() throws Exception {
    for (boolean longKeys : new boolean[] {true, false}) {
      CompactIndex index = new CompactIndexBuilder(longKeys, options(22)).build();
      for (CompactIndex ix : new CompactIndex[] {index, TestSupport.deserialize(TestSupport.serialize(index))}) {
        assertEquals(0, ix.numKeys());
        assertFalse(ix.keyCursor().next());
        if (longKeys) {
          for (long key : new long[] {0, -1, 1, Long.MIN_VALUE, Long.MAX_VALUE}) {
            assertEquals(0, ix.lookupLong(key));
          }
        } else {
          assertEquals(0, TestSupport.lookupBytes(ix, new byte[0]));
          assertEquals(0, TestSupport.lookupBytes(ix, new byte[16]));
        }
        assertTrue(ix.sizeInBytes() < 300);
      }
    }
  }

  private static CompactIndex checkBytes(String clue, Map<ByteBuffer, List<byte[]>> reference,
      List<byte[]> misses, CompactIndexBuilder.Options o, Random shuffle) throws Exception {
    List<Object[]> items = new ArrayList<>();
    for (Map.Entry<ByteBuffer, List<byte[]>> e : reference.entrySet()) {
      for (int i = 0; i < e.getValue().size(); i++) {
        items.add(new Object[] {e.getKey()});
      }
    }
    java.util.Collections.shuffle(items, shuffle);
    Map<ByteBuffer, Integer> nextRow = new LinkedHashMap<>();
    CompactIndexBuilder builder = new CompactIndexBuilder(false, o);
    for (Object[] item : items) {
      ByteBuffer key = (ByteBuffer) item[0];
      byte[] row = reference.get(key).get(nextRow.merge(key, 1, Integer::sum) - 1);
      // keys are appended from the middle of a larger array: offsets must be honoured
      byte[] padded = new byte[key.remaining() + 3];
      System.arraycopy(key.array(), 0, padded, 3, key.remaining());
      builder.appendBytes(padded, Mem.BYTE_ARRAY_OFFSET + 3, key.remaining(), row, Mem.BYTE_ARRAY_OFFSET,
          o.storeValues ? row.length : 0);
    }
    CompactIndex built = builder.build();
    CompactIndex copy = TestSupport.deserialize(TestSupport.serialize(built));
    CompactIndex copy2 = TestSupport.deserialize(TestSupport.serialize(copy));
    assertArrayEquals(TestSupport.serialize(built), TestSupport.serialize(copy2));
    for (CompactIndex index : new CompactIndex[] {built, copy, copy2}) {
      TestSupport.checkVarGroupsInOneChunk(clue, index);
      assertEquals(clue, reference.size(), index.numKeys());
      for (Map.Entry<ByteBuffer, List<byte[]>> e : reference.entrySet()) {
        long position = TestSupport.lookupBytes(index, e.getKey().array());
        assertNotEquals(clue, 0, position);
        List<byte[]> expected = o.dedupe ? e.getValue().subList(0, 1) : stockOrder(e.getValue());
        if (!o.storeValues) {
          List<byte[]> empty = new ArrayList<>();
          for (int i = 0; i < expected.size(); i++) {
            empty.add(new byte[0]);
          }
          expected = empty;
        }
        assertRows(clue, expected, TestSupport.rows(index, position));
      }
      for (byte[] miss : misses) {
        if (!reference.containsKey(ByteBuffer.wrap(miss))) {
          assertEquals(clue, 0, TestSupport.lookupBytes(index, miss));
        }
      }
      Set<ByteBuffer> keys = new HashSet<>();
      CompactIndex.KeyCursor cursor = index.keyCursor();
      ArenaLayout layout = index.layout();
      Arena arena = index.arena();
      while (cursor.next()) {
        byte[] key = new byte[layout.keyLength(arena, cursor.position())];
        long keyPosition = layout.keyPosition(cursor.position());
        Mem.copy(arena.chunks()[(int) (keyPosition >>> arena.shift())],
            Mem.LONG_ARRAY_OFFSET + 8 * (keyPosition & ((1L << arena.shift()) - 1)), key, Mem.BYTE_ARRAY_OFFSET,
            key.length);
        assertTrue(keys.add(ByteBuffer.wrap(key)));
      }
      assertEquals(clue, reference.keySet(), keys);
    }
    return built;
  }

  private static byte[] randomKey(Random random, int fixedLength, int alphabet) {
    byte[] key = new byte[fixedLength >= 0 ? fixedLength : random.nextInt(41)];
    for (int i = 0; i < key.length; i++) {
      key[i] = (byte) random.nextInt(alphabet);
    }
    return key;
  }

  @Test
  public void bytesKeysRandomized() throws Exception {
    for (long seed = 1; seed <= 8; seed++) {
      for (int variant = 0; variant < 24; variant++) {
        Random random = new Random(seed * 7919 + variant);
        boolean fixedKeys = (variant & 1) == 0;
        int dupMode = (variant >> 1) % 3;
        int valueMode = (variant >> 1) / 3;
        int chunkShift = new int[] {6, 8, 22}[random.nextInt(3)];
        int n = new int[] {1, 2, 17, 500, 3000}[random.nextInt(5)];
        String clue = "seed=" + seed + " variant=" + variant + " n=" + n + " chunkShift=" + chunkShift;
        CompactIndexBuilder.Options o = options(chunkShift);
        o.storeValues = valueMode < 2;
        o.dedupe = valueMode == 3;
        int keyLength = fixedKeys ? 8 * (1 + random.nextInt(3)) : -1;
        int fixedRow = valueMode == 1 ? 8 * (1 + random.nextInt(4)) : -1;
        Map<ByteBuffer, List<byte[]>> reference = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
          ByteBuffer key = ByteBuffer.wrap(randomKey(random, keyLength, 256));
          int copies = dupMode == 0 ? 1 : dupMode == 1 ? 1 + random.nextInt(2)
              : (random.nextInt(50) == 0 ? 200 : 1);
          List<byte[]> rows = reference.computeIfAbsent(key, k -> new ArrayList<>());
          for (int c = 0; c < copies; c++) {
            rows.add(randomRow(random, fixedRow));
          }
        }
        List<byte[]> misses = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
          misses.add(randomKey(random, keyLength, 256));
        }
        // near misses: a stored key with one byte changed, truncated, extended
        for (ByteBuffer key : reference.keySet()) {
          byte[] k = key.array();
          if (k.length > 0 && misses.size() < 1500) {
            byte[] changed = k.clone();
            changed[random.nextInt(k.length)] ^= 1;
            misses.add(changed);
            misses.add(java.util.Arrays.copyOf(k, k.length - 1));
            misses.add(java.util.Arrays.copyOf(k, k.length + 8));
          }
        }
        CompactIndex index = checkBytes(clue, reference, misses, o, random);
        if (fixedKeys && (dupMode == 0 || o.dedupe)) {
          assertFalse(clue, index.layout().hasMeta);
        }
      }
    }
  }

  @Test
  public void fingerprintRejectsMostMissesBeforeTheArena() throws Exception {
    Random random = new Random(21);
    int n = 100_000;
    CompactIndexBuilder builder = new CompactIndexBuilder(false, options(22));
    Set<ByteBuffer> present = new HashSet<>();
    byte[] row = new byte[16];
    while (present.size() < n) {
      byte[] key = randomKey(random, 16, 256);
      if (present.add(ByteBuffer.wrap(key))) {
        builder.appendBytes(key, Mem.BYTE_ARRAY_OFFSET, 16, row, Mem.BYTE_ARRAY_OFFSET, 16);
      }
    }
    CompactIndex index = builder.build();
    BytesIndex bytesIndex = index.bytesIndex();
    int probes = 1_000_000;
    int candidates = 0;
    for (int i = 0; i < probes; i++) {
      byte[] key = randomKey(random, 16, 256);
      long hash = bytesIndex.hash(key, Mem.BYTE_ARRAY_OFFSET, 16);
      if (bytesIndex.candidate(hash) != 0) {
        candidates++;
        assertEquals(0, TestSupport.lookupBytes(index, key));
      }
    }
    // expected 1/256 = 0.39% of the misses reach the key comparison
    double rate = (double) candidates / probes;
    TestSupport.measure(String.format(Locale.ROOT, "bytes_index miss probes reaching the arena: %.4f%%", 100 * rate));
    assertTrue("rate " + rate, rate > 0.002 && rate < 0.006);
  }

  @Test
  public void hashCollisionsTriggerAReseed() throws Exception {
    Random random = new Random(31);
    for (boolean longKeys : new boolean[] {true, false}) {
      CompactIndexBuilder.Options o = options(10);
      o.weakHashMask = 0xFFFL << 48; // 4096 distinct hashes for 5000 keys
      o.weakSeeds = 2;
      o.allowDense = false;
      CompactIndexBuilder builder = new CompactIndexBuilder(longKeys, o);
      Map<Long, byte[]> rows = new LinkedHashMap<>();
      for (long key = 0; key < 5000; key++) {
        byte[] row = randomRow(random, 16);
        rows.put(key, row);
        if (longKeys) {
          builder.appendLong(key, row, Mem.BYTE_ARRAY_OFFSET, 16);
        } else {
          builder.appendBytes(new long[] {key}, Mem.LONG_ARRAY_OFFSET, 8, row, Mem.BYTE_ARRAY_OFFSET, 16);
        }
      }
      CompactIndex index = builder.build();
      assertEquals(3, builder.seedsUsed());
      assertEquals(2, index.header().seed);
      CompactIndex copy = TestSupport.deserialize(TestSupport.serialize(index));
      for (Map.Entry<Long, byte[]> e : rows.entrySet()) {
        for (CompactIndex ix : new CompactIndex[] {index, copy}) {
          long position = longKeys ? ix.lookupLong(e.getKey())
              : ix.lookupBytes(new long[] {e.getKey()}, Mem.LONG_ARRAY_OFFSET, 8);
          assertNotEquals(0, position);
          assertArrayEquals(e.getValue(), TestSupport.rows(ix, position).get(0));
        }
      }
    }
  }

  private static int replayed(CompactIndexBuilder builder) {
    CompactIndexBuilder.Replay replay = builder.replay();
    int records = 0;
    while (replay.next()) {
      records++;
    }
    return records;
  }

  @Test
  public void buildGivesUpAfterTheSeedBudget() {
    for (boolean longKeys : new boolean[] {true, false}) {
      CompactIndexBuilder.Options o = options(10);
      o.weakHashMask = 0xFFL << 48;
      o.weakSeeds = 100;
      o.maxSeeds = 4;
      o.allowDense = false;
      CompactIndexBuilder builder = new CompactIndexBuilder(longKeys, o);
      for (long key = 0; key < 5000; key++) {
        if (longKeys) {
          builder.appendLong(key, null, 0, 0);
        } else {
          builder.appendBytes(new long[] {key}, Mem.LONG_ARRAY_OFFSET, 8, null, 0, 0);
        }
      }
      try {
        builder.build();
        fail();
      } catch (BuildFallbackException e) {
        assertEquals("perfectHash", e.reason());
        assertEquals(4, builder.seedsUsed());
        // the staged input is still there for the fallback
        assertEquals(5000, builder.numRecords());
        assertEquals(5000, replayed(builder));
      }
    }
  }

  @Test
  public void chunkedArena() throws Exception {
    // 16-word chunks, rows of 0..10 words: units keep hitting chunk ends
    Random random = new Random(41);
    CompactIndexBuilder.Options o = options(4);
    // multiples of one number: a strided dense table otherwise; this test is about the perfect-hash arena
    o.allowStrided = false;
    Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
    for (int i = 0; i < 2000; i++) {
      List<byte[]> rows = reference.computeIfAbsent((long) random.nextInt(600) * 1_000_003L, k -> new ArrayList<>());
      rows.add(randomRow(random, -1));
    }
    CompactIndex index = checkLong("chunked", reference, commonMisses(random), o, random);
    Arena arena = index.arena();
    // rows with a length word: a key with more than 16 words of rows raises the chunk size of the arena
    assertTrue(arena.shift() > 4 && arena.shift() <= 7);
    assertTrue(arena.chunks().length > 100);
    long used = 0;
    for (long[] chunk : arena.chunks()) {
      assertTrue(chunk.length <= 1 << arena.shift());
      used += chunk.length;
    }
    assertEquals(used, arena.usedWords());
    assertEquals(16 + 8L * arena.chunks().length + 16L * arena.chunks().length + 8 * used, arena.sizeInBytes());
    // exact fit: units of 8 words (key + a 7-word row) in 8-word chunks; the first chunk holds only the
    // header word
    CompactIndexBuilder.Options exact = options(3);
    exact.allowStrided = false;
    Map<Long, List<byte[]>> fixed = new LinkedHashMap<>();
    for (long key = 0; key < 50; key++) {
      List<byte[]> rows = new ArrayList<>();
      rows.add(randomRow(random, 56));
      fixed.put(key * 1_000_000_007L, rows);
    }
    CompactIndex exactIndex = checkLong("exact", fixed, commonMisses(random), exact, random);
    assertEquals(FormatHeader.VALUE_FIXED, exactIndex.header().valueMode);
    assertEquals(51, exactIndex.arena().chunks().length);
    assertEquals(1, exactIndex.arena().chunks()[0].length);
    assertEquals(8, exactIndex.arena().chunks()[50].length);
    // duplicates with fixed rows of a full chunk each: the head sits alone at a chunk end
    Map<Long, List<byte[]>> wide = new LinkedHashMap<>();
    for (long key = 0; key < 20; key++) {
      List<byte[]> rows = new ArrayList<>();
      for (int i = 0; i < 1 + key % 4; i++) {
        rows.add(randomRow(random, 48));
      }
      wide.put(key * 1_000_000_007L, rows);
    }
    checkLong("wide", wide, commonMisses(random), exact, random);
  }

  @Test
  public void groupsOfRowsWithALengthWordLieInOneChunk() throws Exception {
    // 64-word chunks, rows of 1..5 words with a length word: groups of up to maxRows rows
    for (int variant = 0; variant < 8; variant++) {
      Random random = new Random(7_000 + variant);
      boolean large = variant % 2 == 1;
      boolean dense = variant >= 4;
      // large: one key with 200 rows (about 600 words, more than a 64-word chunk holds), the others small
      String clue = "variant=" + variant + " large=" + large + " dense=" + dense;
      CompactIndexBuilder.Options o = options(6);
      o.allowStrided = false;
      o.allowDense = dense;
      Map<Long, List<byte[]>> longs = new LinkedHashMap<>();
      Map<ByteBuffer, List<byte[]>> bytes = new LinkedHashMap<>();
      for (int k = 0; k < 300; k++) {
        long key = dense ? k : k * 1_000_000_007L;
        int rows = large && k == 17 ? 200 : 1 + random.nextInt(10);
        List<byte[]> group = new ArrayList<>();
        for (int r = 0; r < rows; r++) {
          group.add(randomRow(random, 8 * random.nextInt(5)));
        }
        longs.put(key, group);
        bytes.put(ByteBuffer.wrap(randomKey(random, 16, 256)), group);
      }
      CompactIndex longIndex = checkLong(clue, longs, commonMisses(random), o, random);
      CompactIndex bytesIndex = checkBytes(clue, bytes, new ArrayList<>(), o, random);
      for (CompactIndex index : new CompactIndex[] {longIndex, bytesIndex}) {
        assertEquals(clue, FormatHeader.VALUE_VAR, index.header().valueMode);
        // the chunk size is raised for the large group only
        assertEquals(clue, large, index.arena().shift() > 6);
        assertTrue(clue, index.arena().usableWords() < 2 * 64 * 16);
        assertTrue(clue, index.arena().chunks().length > (large ? 1 : 20));
      }
    }
  }

  @Test
  public void aGroupOfRowsWithALengthWordAboveTheChunkCapFallsBack() throws Exception {
    // 64-word chunks, at most 128-word chunks for a group: a key with 30 rows of 3 or 4 words (with the length word)
    // (about 107 words) fits after one raise, a key with 50 such rows (about 177) does not
    for (int rows : new int[] {30, 50}) {
      CompactIndexBuilder.Options o = options(6);
      o.maxGroupChunkShift = 7;
      o.allowDense = false;
      CompactIndexBuilder builder = new CompactIndexBuilder(true, o);
      Random random = new Random(rows);
      for (int i = 0; i < rows; i++) {
        byte[] row = randomRow(random, (i & 1) == 0 ? 24 : 16);
        builder.appendLong(7, row, Mem.BYTE_ARRAY_OFFSET, row.length);
        byte[] other = randomRow(random, 8);
        builder.appendLong(1000 + i, other, Mem.BYTE_ARRAY_OFFSET, other.length);
      }
      try {
        CompactIndex index = builder.build();
        assertTrue(rows == 30);
        assertEquals(7, index.arena().shift());
        TestSupport.checkVarGroupsInOneChunk("rows=" + rows, index);
        assertEquals(rows, TestSupport.rows(index, index.lookupLong(7)).size());
      } catch (BuildFallbackException e) {
        assertEquals(50, rows);
        assertEquals("groupTooLarge", e.reason());
        // the appended rows stay readable for the stock relation
        assertEquals(2 * rows, replayed(builder));
      }
    }
  }

  /**
   * A perfect-hash relation (key word and row count in front of each group) with one key of {@code wide} rows of
   * 16 bytes and {@code narrow} rows of 8 bytes (with their length words 3 and 2 words: the group has 2 + 3 *
   * wide + 2 * narrow words), and 20 single-row keys.
   */
  private static CompactIndex groupOf(int chunkShift, int maxGroupChunkShift, int wide, int narrow)
      throws BuildFallbackException {
    CompactIndexBuilder.Options o = options(chunkShift);
    o.maxGroupChunkShift = maxGroupChunkShift;
    o.allowDense = false;
    CompactIndexBuilder builder = new CompactIndexBuilder(true, o);
    for (int i = 0; i < wide + narrow; i++) {
      byte[] row = new byte[i < wide ? 16 : 8];
      row[0] = (byte) i;
      builder.appendLong(7, row, Mem.BYTE_ARRAY_OFFSET, row.length);
      if (i < 20) {
        builder.appendLong(1000 + i, row, Mem.BYTE_ARRAY_OFFSET, 8);
      }
    }
    return builder.build();
  }

  @Test
  public void theChunkCapForGroupsOfRowsWithALengthWord() throws Exception {
    // 64-word chunks, groups up to 128 words (2^7): exactly 128 words fit after one raise
    CompactIndex fits = groupOf(6, 7, 2, 60);
    assertEquals(7, fits.arena().shift());
    assertEquals(128, fits.arena().usableWords());
    long position = fits.lookupLong(7);
    assertEquals(128, fits.layout().groupEnd(fits.arena(), position) - position);
    TestSupport.checkVarGroupsInOneChunk("exactly 128 words", fits);
    assertEquals(62, TestSupport.rows(fits, position).size());
    // one word more falls back
    try {
      groupOf(6, 7, 1, 62);
      fail("129 words");
    } catch (BuildFallbackException e) {
      assertEquals("groupTooLarge", e.reason());
    }
    // a cap below the configured chunk is the configured chunk: no raise at all
    for (int cap : new int[] {7, 5}) {
      CompactIndex atChunk = groupOf(7, cap, 2, 60);
      assertEquals(7, atChunk.arena().shift());
      try {
        groupOf(7, cap, 1, 62);
        fail("129 words in 128-word chunks, cap " + cap);
      } catch (BuildFallbackException e) {
        assertEquals("groupTooLarge", e.reason());
      }
    }
  }

  @Test
  public void limitsBecomeFallbacks() {
    // a unit larger than a chunk
    CompactIndexBuilder builder = new CompactIndexBuilder(true, options(4));
    builder.appendLong(1, new byte[8 * 20], Mem.BYTE_ARRAY_OFFSET, 8 * 20);
    try {
      builder.build();
      fail();
    } catch (BuildFallbackException e) {
      assertEquals("unitTooLarge", e.reason());
    }
    // the address space limit
    CompactIndexBuilder.Options o = options(10);
    o.maxArenaWords = 1000;
    builder = new CompactIndexBuilder(false, o);
    for (long key = 0; key < 400; key++) {
      builder.appendBytes(new long[] {key}, Mem.LONG_ARRAY_OFFSET, 8, new byte[16], Mem.BYTE_ARRAY_OFFSET, 16);
    }
    try {
      builder.build();
      fail();
    } catch (BuildFallbackException e) {
      assertEquals("arenaTooLarge", e.reason());
    }
  }

  @Test
  public void formatVersionAndMagicAreChecked() throws Exception {
    CompactIndexBuilder builder = new CompactIndexBuilder(true, options(22));
    builder.appendLong(5, new byte[8], Mem.BYTE_ARRAY_OFFSET, 8);
    byte[] bytes = TestSupport.serialize(builder.build());
    TestSupport.deserialize(bytes);
    byte[] wrongVersion = bytes.clone();
    wrongVersion[7] = (byte) (FormatHeader.VERSION + 1);
    try {
      TestSupport.deserialize(wrongVersion);
      fail();
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("format version " + (FormatHeader.VERSION + 1)));
    }
    byte[] wrongMagic = bytes.clone();
    wrongMagic[0] ^= 1;
    try {
      TestSupport.deserialize(wrongMagic);
      fail();
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("magic"));
    }
    try {
      TestSupport.deserialize(java.util.Arrays.copyOf(bytes, bytes.length - 5));
      fail();
    } catch (IOException e) {
      // truncated stream
    }
  }

  // ------------------------------------------------------------------ duplicate order, dense rule, key from the row

  @Test
  public void duplicateRowsComeBackInReverseArrivalOrder() throws Exception {
    // rows carry their arrival number; every layout of both paths, also across chunk boundaries
    for (int variant = 0; variant < 16; variant++) {
      boolean longKeys = (variant & 1) == 0;
      boolean fixed = (variant & 2) != 0;
      boolean dense = (variant & 4) != 0;
      boolean smallChunks = (variant & 8) != 0;
      String clue = "variant " + variant;
      CompactIndexBuilder.Options o = options(smallChunks ? 5 : 22);
      o.allowDense = dense;
      o.forceDense = dense;
      CompactIndexBuilder builder = new CompactIndexBuilder(longKeys, o);
      int keys = 37;
      int rows = 1500;
      Random random = new Random(variant);
      List<List<byte[]>> arrival = new ArrayList<>();
      for (int k = 0; k < keys; k++) {
        arrival.add(new ArrayList<>());
      }
      for (int i = 0; i < rows; i++) {
        int k = random.nextInt(3) == 0 ? 0 : random.nextInt(keys);
        byte[] row = new byte[fixed ? 16 : 8 * (1 + random.nextInt(3))];
        ByteBuffer.wrap(row).putInt(i);
        arrival.get(k).add(row);
        if (longKeys) {
          builder.appendLong(1000L * k * (dense ? 1 : 1_000_003L), row, Mem.BYTE_ARRAY_OFFSET, row.length);
        } else {
          byte[] key = ("key-" + k).getBytes("UTF-8");
          builder.appendBytes(key, Mem.BYTE_ARRAY_OFFSET, key.length, row, Mem.BYTE_ARRAY_OFFSET, row.length);
        }
      }
      CompactIndex built = builder.build();
      if (longKeys) {
        assertEquals(clue, dense, built.longIndex().isDense());
      }
      for (CompactIndex index : new CompactIndex[] {built, TestSupport.deserialize(TestSupport.serialize(built))}) {
        for (int k = 0; k < keys; k++) {
          if (arrival.get(k).isEmpty()) {
            continue;
          }
          long position = longKeys ? index.lookupLong(1000L * k * (dense ? 1 : 1_000_003L))
              : TestSupport.lookupBytes(index, ("key-" + k).getBytes("UTF-8"));
          assertNotEquals(clue, 0, position);
          assertRows(clue + " key " + k, stockOrder(arrival.get(k)), TestSupport.rows(index, position));
        }
      }
    }
  }

  /** A row of {@code words} random words whose word {@code keyWord} holds {@code field}. */
  private static byte[] rowWithField(Random random, int words, int keyWord, long field) {
    byte[] row = new byte[8 * words];
    random.nextBytes(row);
    Mem.putLong(row, Mem.BYTE_ARRAY_OFFSET + 8L * keyWord, field);
    return row;
  }

  /** Keys that are not in the index but whose perfect-hash slot holds a group with the same fingerprint. */
  private static List<Long> collidingMisses(CompactIndex index, Set<Long> present, Random random, int wanted) {
    List<Long> result = new ArrayList<>();
    for (int tries = 0; result.size() < wanted && tries < 5_000_000; tries++) {
      long candidate = random.nextLong();
      if (!present.contains(candidate) && index.longIndex().mphfCandidate(candidate) != 0) {
        result.add(candidate);
      }
    }
    return result;
  }

  @Test
  public void keyVerifiedFromTheRowGivesTheSameMatchesAsTheStoredKey() throws Exception {
    for (int variant = 0; variant < 24; variant++) {
      Random random = new Random(900 + variant);
      boolean fixed = (variant & 1) == 0;
      int dupMode = (variant >> 1) % 3;
      int keyWord = 1 + (variant >> 1) % 4;       // after one null-bit word
      int chunkShift = new int[] {6, 7, 22}[variant % 3];
      int n = new int[] {1, 2, 40, 3000}[variant % 4];
      String clue = "variant=" + variant + " n=" + n + " keyWord=" + keyWord + " chunkShift=" + chunkShift;
      CompactIndexBuilder.Options stored = options(chunkShift);
      stored.allowDense = false;
      CompactIndexBuilder.Options fromRow = options(chunkShift);
      fromRow.allowDense = false;
      fromRow.rowKey = new RowKey(new int[] {keyWord}, new int[] {64}, new int[] {64});
      Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
      long[] special = {Long.MIN_VALUE, Long.MAX_VALUE, 0, -1, 1, Integer.MIN_VALUE, Integer.MAX_VALUE};
      for (int i = 0; i < n; i++) {
        long key = i < special.length && n > 2 ? special[i] : random.nextLong();
        int copies = dupMode == 0 ? 1 : dupMode == 1 ? 1 + random.nextInt(2) : (random.nextInt(40) == 0 ? 90 : 1);
        List<byte[]> rows = reference.computeIfAbsent(key, k -> new ArrayList<>());
        for (int c = 0; c < copies; c++) {
          rows.add(rowWithField(random, fixed ? 6 : 5 + random.nextInt(4), keyWord, key));
        }
      }
      long[] misses = commonMisses(random);
      CompactIndex a = checkLong(clue + " stored", reference, misses, stored, new Random(variant));
      CompactIndex b = checkLong(clue + " fromRow", reference, misses, fromRow, new Random(variant));
      assertTrue(clue, a.header().rowKey == null && a.layout().longKeyWords == 1);
      assertTrue(clue, b.header().rowKey != null && b.layout().longKeyWords == 0);
      if (fixed || n >= 40) {
        assertEquals(clue, fixed ? FormatHeader.VALUE_FIXED : FormatHeader.VALUE_VAR, b.header().valueMode);
      }
      // exactly one word per distinct key is gone; the index part is the same
      assertEquals(clue, a.indexSizeInBytes(), b.indexSizeInBytes());
      if (chunkShift == 22) {
        assertEquals(clue, a.sizeInBytes() - 8L * reference.size(), b.sizeInBytes());
      }
      // near misses and misses that reach the key comparison
      List<Long> hard = collidingMisses(b, reference.keySet(), random, n >= 40 ? 300 : 3);
      if (n >= 40) {
        assertEquals(clue, 300, hard.size());
      }
      for (long key : reference.keySet()) {
        hard.add(key + 1);
        hard.add(key - 1);
        hard.add(~key);
        hard.add(key ^ Long.MIN_VALUE);
        hard.add(key ^ (1L << 32));
      }
      for (long miss : hard) {
        if (!reference.containsKey(miss)) {
          assertEquals(clue + " miss " + miss, 0, b.lookupLong(miss));
          assertEquals(clue + " miss " + miss, 0, a.lookupLong(miss));
        }
      }
    }
  }

  @Test
  public void packedAndNarrowRowKeys() throws Exception {
    // the fields of a packed key are read back with the width of their column: the high bits of a field
    // word are ignored, negative values are sign-extended and masked exactly as the key expression does
    Random random = new Random(77);
    int[][][] shapes = {
        // {word}, {bits}, {width}
        {{2}, {32}, {64}},                       // one int column cast to long
        {{1}, {16}, {64}},                       // one short column
        {{3}, {8}, {64}},                        // one byte column
        {{1, 2}, {32, 32}, {64, 32}},            // (int, int)
        {{2, 1}, {32, 16}, {64, 16}},            // (int, short), columns in another order
        {{1, 2, 3}, {16, 8, 32}, {64, 8, 32}},   // (short, byte, int)
        {{1, 2}, {8, 16}, {64, 32}},             // (byte, short widened to an int field)
        {{1, 1}, {32, 32}, {64, 32}},            // the same column twice
    };
    for (int[][] shape : shapes) {
      RowKey rowKey = new RowKey(shape[0], shape[1], shape[2]);
      String clue = rowKey.toString();
      assertEquals(clue, -1, rowKey.plainWord());
      for (int dupMode = 0; dupMode < 2; dupMode++) {
        CompactIndexBuilder.Options o = options(22);
        o.allowDense = false;
        o.rowKey = rowKey;
        CompactIndexBuilder.Options stored = options(22);
        stored.allowDense = false;
        Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
        for (int i = 0; i < 2000; i++) {
          byte[] row = new byte[40];
          random.nextBytes(row);   // field words get random high bits
          long[] values = new long[shape[0].length];
          for (int p = 0; p < values.length; p++) {
            int bits = shape[1][p];
            long v;
            switch (random.nextInt(6)) {
              case 0: v = -1L << (bits - 1); break;          // minimum
              case 1: v = (1L << (bits - 1)) - 1; break;     // maximum
              case 2: v = -1; break;
              case 3: v = 0; break;
              default: v = random.nextLong() >> (64 - bits);
            }
            if (bits < 64) {
              v = (v << (64 - bits)) >> (64 - bits);
            }
            // a later part on the same word must see the same column value
            boolean seen = false;
            for (int q = 0; q < p; q++) {
              if (shape[0][q] == shape[0][p]) {
                v = values[q];
                seen = true;
              }
            }
            values[p] = v;
            if (!seen) {
              long garbage = bits == 64 ? 0 : random.nextLong() << bits;
              Mem.putLong(row, Mem.BYTE_ARRAY_OFFSET + 8L * shape[0][p], (v & (bits == 64 ? -1L : (1L << bits) - 1)) | garbage);
            }
          }
          // the reference computation: HashJoin.rewriteKeyExpr
          long key = values[0];
          for (int p = 1; p < values.length; p++) {
            key = (key << shape[2][p]) | (values[p] & ((1L << shape[2][p]) - 1));
          }
          List<byte[]> rows = reference.computeIfAbsent(key, k -> new ArrayList<>());
          if (rows.isEmpty() || dupMode == 1) {
            rows.add(row);
          }
        }
        long[] misses = commonMisses(random);
        CompactIndex b = checkLong(clue, reference, misses, o, new Random(5));
        CompactIndex a = checkLong(clue, reference, misses, stored, new Random(5));
        assertTrue(clue, b.header().rowKey != null && a.header().rowKey == null);
        for (long miss : collidingMisses(b, reference.keySet(), random, 200)) {
          assertEquals(clue, 0, b.lookupLong(miss));
        }
        for (long key : reference.keySet()) {
          for (long miss : new long[] {key + 1, key - 1, key ^ (1L << 31), key ^ (1L << 32), key ^ (1L << 15),
              key ^ Long.MIN_VALUE, ~key}) {
            assertEquals(clue, reference.containsKey(miss), b.lookupLong(miss) != 0);
            assertEquals(clue, a.lookupLong(miss) != 0, b.lookupLong(miss) != 0);
          }
        }
      }
    }
  }

  @Test
  public void rowKeyIsIgnoredOrRefusedWhereItDoesNotApply() throws Exception {
    Random random = new Random(3);
    RowKey rowKey = new RowKey(new int[] {1}, new int[] {64}, new int[] {64});
    // dense mode has no key at all
    CompactIndexBuilder.Options o = options(22);
    o.rowKey = rowKey;
    CompactIndexBuilder dense = new CompactIndexBuilder(true, o);
    for (long k = 0; k < 2000; k++) {
      dense.appendLong(k, rowWithField(random, 3, 1, k), Mem.BYTE_ARRAY_OFFSET, 24);
    }
    CompactIndex denseIndex = dense.build();
    assertTrue(denseIndex.longIndex().isDense());
    assertTrue(denseIndex.header().rowKey == null);
    // no stored values: the key stays stored
    o = options(22);
    o.rowKey = rowKey;
    o.storeValues = false;
    o.allowDense = false;
    CompactIndexBuilder keyOnly = new CompactIndexBuilder(true, o);
    for (long k = 0; k < 2000; k++) {
      keyOnly.appendLong(k * 7919, null, 0, 0);
    }
    CompactIndex keyOnlyIndex = keyOnly.build();
    assertTrue(keyOnlyIndex.header().rowKey == null && keyOnlyIndex.layout().longKeyWords == 1);
    // rows too short for the key field: the key stays stored
    o = options(22);
    o.rowKey = new RowKey(new int[] {5}, new int[] {64}, new int[] {64});
    o.allowDense = false;
    CompactIndexBuilder shortRows = new CompactIndexBuilder(true, o);
    for (long k = 0; k < 100; k++) {
      shortRows.appendLong(k * 7919, rowWithField(random, 3, 1, k), Mem.BYTE_ARRAY_OFFSET, 24);
    }
    assertTrue(shortRows.build().header().rowKey == null);
    // a description that does not match the rows is a fallback, never a wrong index
    o = options(22);
    o.rowKey = rowKey;
    o.allowDense = false;
    CompactIndexBuilder wrong = new CompactIndexBuilder(true, o);
    for (long k = 0; k < 100; k++) {
      wrong.appendLong(k * 7919, rowWithField(random, 3, 1, k == 57 ? 1 : k * 7919), Mem.BYTE_ARRAY_OFFSET, 24);
    }
    try {
      wrong.build();
      fail("expected a fallback");
    } catch (BuildFallbackException e) {
      assertEquals("rowKeyMismatch", e.reason());
    }
    assertEquals(100, replayed(wrong));
    // invalid descriptions
    for (int[][] bad : new int[][][] {
        {{1}, {64}, {32}}, {{1}, {24}, {64}}, {{-1}, {64}, {64}}, {{1, 2}, {32, 32}, {64, 16}}, {{}, {}, {}}}) {
      try {
        new RowKey(bad[0], bad[1], bad[2]);
        fail("expected IllegalArgumentException");
      } catch (IllegalArgumentException expected) {
        // ok
      }
    }
  }

  @Test
  public void denseCandidateCoversTheWholeKeyRange() throws Exception {
    long[][] ranges = {{Long.MAX_VALUE - 5, Long.MAX_VALUE}, {Long.MIN_VALUE, Long.MIN_VALUE + 5}, {-3, 2},
        {1000, 1005}};
    for (long[] range : ranges) {
      for (boolean direct : new boolean[] {false, true}) {
        CompactIndexBuilder.Options o = options(22);
        o.denseDirect = direct;
        CompactIndexBuilder builder = new CompactIndexBuilder(true, o);
        for (long k = range[0]; ; k++) {
          builder.appendLong(k, new byte[8], Mem.BYTE_ARRAY_OFFSET, 8);
          if (k == range[1]) {
            break;
          }
        }
        CompactIndex index = builder.build();
        assertTrue(index.longIndex().isDense());
        assertEquals(direct, index.longIndex().isDirect());
        for (long probe : new long[] {Long.MIN_VALUE, Long.MIN_VALUE + 5, Long.MIN_VALUE + 6, -4, -3, 0, 2, 3, 999,
            1000, 1005, 1006, Long.MAX_VALUE - 6, Long.MAX_VALUE - 5, Long.MAX_VALUE, 1L << 32, -(1L << 32)}) {
          boolean inside = probe >= range[0] && probe <= range[1];
          assertEquals(java.util.Arrays.toString(range) + " " + probe, inside,
              (direct ? index.longIndex().directCandidate(probe) : index.longIndex().denseCandidate(probe)) != 0);
          assertEquals(inside, index.lookupLong(probe) != 0);
        }
      }
    }
  }

  // ---------------------------------------------------------------- strided dense tables

  @Test
  public void slotOfFindsExactlyTheKeysOfTheSlots() {
    Random random = new Random(140);
    long[] strides = {1, 2, 3, 7, 8, 100, 3_600_000_000L, 86_400_000_000L, 1L << 40, (1L << 40) * 3, 1L << 61,
        Long.MAX_VALUE / 5};
    for (long stride : strides) {
      for (int t = 0; t < 40; t++) {
        // slots - 1 = last slot; stride * lastSlot must stay below 2^63
        long maxLast = Math.min(1 << 20, Long.MAX_VALUE / stride);
        long lastSlot = t == 0 ? 0 : t == 1 ? maxLast : (long) (random.nextDouble() * maxLast);
        long span = stride * lastSlot;
        long min;
        switch (t % 4) {
          case 0: min = Long.MIN_VALUE; break;
          case 1: min = Long.MAX_VALUE - span; break;
          case 2: min = random.nextInt(2001) - 1000; break;
          default: min = random.nextLong() >> random.nextInt(64);
            if (min > Long.MAX_VALUE - span) {
              min = Long.MAX_VALUE - span;
            }
        }
        long inverse = LongIndex.strideInverse(stride);
        int shift = LongIndex.strideShift(stride);
        long slots = lastSlot + 1;
        java.math.BigInteger big = java.math.BigInteger.valueOf(stride);
        java.math.BigInteger bigMin = java.math.BigInteger.valueOf(min);
        for (int p = 0; p < 300; p++) {
          long key;
          long i = (long) (random.nextDouble() * slots);
          switch (p % 6) {
            case 0: key = min + i * stride; break;
            case 1: key = min + i * stride + 1; break;
            case 2: key = min + i * stride - 1; break;
            case 3: key = min - stride * (1 + random.nextInt(3)); break;
            case 4: key = min + span + stride * (1 + random.nextInt(3)); break;
            default: key = p == 5 ? Long.MIN_VALUE : p == 11 ? Long.MAX_VALUE : random.nextLong();
          }
          java.math.BigInteger[] qr = java.math.BigInteger.valueOf(key).subtract(bigMin).divideAndRemainder(big);
          boolean inSlot = qr[1].signum() == 0 && qr[0].signum() >= 0 && qr[0].compareTo(
              java.math.BigInteger.valueOf(lastSlot)) <= 0;
          long slot = LongIndex.slotOf(key, min, inverse, shift);
          String clue = "stride=" + stride + " min=" + min + " lastSlot=" + lastSlot + " key=" + key;
          assertEquals(clue, inSlot, Long.compareUnsigned(slot, slots) < 0);
          if (inSlot) {
            assertEquals(clue, qr[0].longValueExact(), slot);
          }
        }
      }
    }
    assertEquals(1L, LongIndex.inverseOfOdd(1));
    for (long odd : new long[] {3, 5, 7, 1_000_001, Long.MAX_VALUE, -1, -3}) {
      assertEquals(1L, odd * LongIndex.inverseOfOdd(odd));
    }
  }

  private static long gcdOf(long a, long b) {
    return b == 0 ? a : gcdOf(b, a % b);
  }

  @Test
  public void stridedDenseTables() throws Exception {
    long[] strides = {2, 3, 100, 3_600_000_000L, 86_400_000_000L, 1L << 40, 1_000_003L * 1024};
    int variant = 0;
    for (long stride : strides) {
      for (int k = 0; k < 8; k++, variant++) {
        Random random = new Random(1400 + variant);
        int dupMode = k % 3;
        int valueMode = (k + stride > 50 ? 1 : 0) + (k / 3) % 4;
        valueMode %= 4;
        int n = new int[] {1100, 3000}[k & 1];
        int chunkShift = new int[] {5, 7, 22}[random.nextInt(3)];
        long slotsSpan = 2L * n;
        long span = stride * slotsSpan;
        long min;
        switch (k % 4) {
          case 0: min = Long.MIN_VALUE; break;
          case 1: min = Long.MAX_VALUE - span; break;
          case 2: min = -span / 2; break;
          default: min = 1_700_000_000_000_000L;
        }
        String clue = "stride=" + stride + " k=" + k + " n=" + n + " min=" + min + " values=" + valueMode;
        CompactIndexBuilder.Options o = options(chunkShift);
        o.storeValues = valueMode < 2;
        o.dedupe = valueMode == 3;
        int fixed = valueMode == 1 ? 8 * (1 + random.nextInt(4)) : -1;
        Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
        // slot 0 and the last slot are used: the range is exactly [min, min + span]
        long g = 0;
        for (int i = 0; i < n; i++) {
          long j = i == 0 ? 0 : i == 1 ? slotsSpan : random.nextInt((int) slotsSpan);
          g = gcdOf(g, j);
          long key = min + j * stride;
          int copies = dupMode == 0 ? 1 : dupMode == 1 ? 1 + random.nextInt(2) : (random.nextInt(50) == 0 ? 30 : 1);
          List<byte[]> rows = reference.computeIfAbsent(key, x -> new ArrayList<>());
          for (int c = 0; c < copies; c++) {
            rows.add(randomRow(random, fixed));
          }
        }
        List<Long> missList = new ArrayList<>();
        for (long m : commonMisses(random)) {
          missList.add(m);
        }
        for (long key : reference.keySet()) {
          missList.add(key + 1);
          missList.add(key - 1);
          missList.add(key + stride / 2);
          missList.add(key + stride * 2 * n + stride);
        }
        missList.add(min - stride);
        missList.add(min + span + stride);
        long[] misses = missList.stream().mapToLong(Long::longValue).toArray();
        CompactIndex index = checkLong(clue, reference, misses, o, random);
        assertTrue(clue, index.longIndex().isDense());
        assertEquals(clue, stride * g, index.longIndex().stride());
        assertEquals(clue, stride * g, index.header().denseStride);
        // slots, not values of the range
        assertEquals(clue, 16 + 4L * (slotsSpan / g + 1), index.longIndex().sizeInBytes());

        // without strided tables these keys are far too sparse for the dense table
        CompactIndexBuilder.Options plain = options(chunkShift);
        plain.storeValues = o.storeValues;
        plain.dedupe = o.dedupe;
        plain.allowStrided = false;
        CompactIndex mphf = checkLong(clue + " plain", reference, misses, plain, random);
        assertFalse(clue, mphf.longIndex().isDense());
        assertEquals(clue, 1, mphf.longIndex().stride());
      }
    }
  }

  @Test
  public void stridedDenseEdgeCases() throws Exception {
    Random random = new Random(1401);
    // a range above 2^63 is never strided; tiny ranges keep the plain table; one off-stride key gives stride 1
    long q = 1L << 61;
    long[][] keySets = {
        {Long.MIN_VALUE, Long.MIN_VALUE + q, 0, q, 2 * q, 3 * q},
        {0, 2, 4, 6, 1000},
        {0, 2000, 4000, 6001},
        {-4000, -2000, 0, 2000, 4000},
    };
    long[] expectedStride = {1, 1, 1, 2000};
    boolean[] expectedDense = {false, true, false, true};
    for (int s = 0; s < keySets.length; s++) {
      Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
      for (long key : keySets[s]) {
        List<byte[]> rows = new ArrayList<>();
        rows.add(randomRow(random, -1));
        reference.put(key, rows);
      }
      long[] misses = {Long.MIN_VALUE, Long.MAX_VALUE, -1, 1, 3, 1999, 2001, 6000, -2001, q - 1, q + 1, -q};
      String clue = java.util.Arrays.toString(keySets[s]);
      for (boolean storeValues : new boolean[] {true, false}) {
        CompactIndexBuilder.Options o = options(6);
        o.storeValues = storeValues;
        CompactIndex index = checkLong(clue, reference, misses, o, random);
        assertEquals(clue, expectedDense[s], index.longIndex().isDense());
        assertEquals(clue, expectedStride[s], index.longIndex().stride());
      }
    }
    // forceDense uses the stride too
    CompactIndexBuilder.Options forced = options(22);
    forced.forceDense = true;
    Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
    for (int i = 0; i < 2000; i++) {
      List<byte[]> rows = new ArrayList<>();
      rows.add(randomRow(random, 8));
      reference.put(1_000_000_007L * random.nextInt(1 << 20), rows);
    }
    CompactIndex index = checkLong("forced", reference, commonMisses(random), forced, random);
    assertTrue(index.longIndex().isDense());
    assertEquals(0, index.longIndex().stride() % 1_000_000_007L);
  }

  // ---------------------------------------------------------------- adaptive dense rule

  @Test
  public void denseMaxGrowthTakesTheDenseTableBelowTheDensityRule() throws Exception {
    for (int valueMode = 0; valueMode < 4; valueMode++) {
      for (int dup = 0; dup < 2; dup++) {
        Random random = new Random(1430 + 10 * valueMode + dup);
        Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
        // about 2000 keys in a range of 40000: density 5%
        long base = random.nextLong() >> 8;
        int fixed = valueMode == 1 ? 64 : -1;
        while (reference.size() < 2000) {
          long key = base + random.nextInt(40000);
          List<byte[]> rows = reference.computeIfAbsent(key, k -> new ArrayList<>());
          for (int c = 0; c < 1 + (dup == 1 ? random.nextInt(2) : 0); c++) {
            rows.add(randomRow(random, fixed));
          }
        }
        String clue = "values=" + valueMode + " dup=" + dup;
        for (double growth : new double[] {0, 0.05, 100}) {
          CompactIndexBuilder.Options o = options(10);
          o.storeValues = valueMode < 2;
          o.dedupe = valueMode == 3;
          o.denseMaxGrowth = growth;
          CompactIndex index = checkLong(clue + " growth=" + growth, reference, commonMisses(random), o, random);
          // 160 KB of dense table: never within 5% of a relation of at most ~200 KB
          assertEquals(clue + " growth=" + growth, growth == 100, index.longIndex().isDense());
        }
      }
    }
  }

  // ---------------------------------------------------------------- dense direct records, presence bitmap

  /** Unique keys over [base, base + slots) at density {@code density}, rows of {@code rowBytes}. */
  private static Map<Long, List<byte[]>> denseKeys(Random random, long base, int slots, double density,
      int rowBytes) {
    Map<Long, List<byte[]>> reference = new LinkedHashMap<>();
    for (int i = 0; i < slots; i++) {
      if (i == 0 || i == slots - 1 || random.nextDouble() < density) {
        List<byte[]> rows = new ArrayList<>();
        rows.add(randomRow(random, rowBytes));
        reference.put(base + i, rows);
      }
    }
    return reference;
  }

  /** Misses next to and inside the range: every hole, both neighbours of the range, and far keys. */
  private static long[] denseMisses(Random random, long base, int slots) {
    long[] common = commonMisses(random);
    long[] misses = new long[common.length + slots + 2];
    System.arraycopy(common, 0, misses, 0, common.length);
    for (int i = 0; i < slots; i++) {
      misses[common.length + i] = base + i;
    }
    misses[common.length + slots] = base - 1;
    misses[common.length + slots + 1] = base + slots;
    return misses;
  }

  @Test
  public void directLayoutPlacesEveryRecordInItsOwnWords() {
    for (int shift : new int[] {3, 4, 5, 7, 17, 22}) {
      for (int words : new int[] {0, 1, 2, 3, 5, 7, 19}) {
        int slotShift = LongIndex.directSlotShift(words, shift);
        if (words >= Arena.usableWords(shift)) {
          assertEquals(-1, slotShift);
          continue;
        }
        assertTrue(slotShift >= 0);
        long slots = words == 0 ? 1000 : Math.min(5000, (3L << slotShift) + 7);
        long chunks = LongIndex.directChunks(slots, words, shift);
        long previousEnd = 1;
        for (long slot = 0; slot < slots; slot++) {
          long position = LongIndex.directPosition(slot, words, shift, slotShift);
          long chunk = position >>> shift;
          long index = position & ((1L << shift) - 1);
          String clue = "shift=" + shift + " words=" + words + " slot=" + slot;
          if (words == 0) {
            assertEquals(clue, 1, position);
            continue;
          }
          assertTrue(clue, chunk < chunks && index >= 1);
          assertTrue(clue, index + words <= LongIndex.directChunkWords(chunk, slots, words, shift));
          assertTrue(clue, index + words <= Arena.usableWords(shift));
          // records follow each other; a new chunk starts at word 1
          assertTrue(clue, position == previousEnd || (index == 1 && chunk == ((previousEnd - 1) >>> shift) + 1));
          previousEnd = position + words;
        }
      }
    }
  }

  @Test
  public void denseDirectRecordsAtEveryDensity() throws Exception {
    Random random = new Random(2026);
    for (int shift : new int[] {4, 6, 22}) {
      for (int rowBytes : new int[] {8, 16, 24, 40}) {
        for (double density : new double[] {1.0, 0.95, 0.7, 0.5, 0.35}) {
          long base = random.nextBoolean() ? 1000 : Long.MAX_VALUE - 3000;
          int slots = 1500 + random.nextInt(1000);
          Map<Long, List<byte[]>> reference = denseKeys(random, base, slots, density, rowBytes);
          long[] misses = denseMisses(random, base, slots);
          String clue = "shift=" + shift + " rowBytes=" + rowBytes + " density=" + density;
          CompactIndexBuilder.Options table = options(shift);
          table.denseDirect = false;
          CompactIndex dense = checkLong(clue + " table", reference, misses, table, random);
          assertTrue(clue, dense.longIndex().isDense() && !dense.longIndex().isDirect());
          CompactIndexBuilder.Options forced = options(shift);
          forced.forceDenseDirect = true;
          CompactIndex direct = checkLong(clue + " forced", reference, misses, forced, random);
          assertTrue(clue, direct.longIndex().isDirect() && direct.header().direct);
          assertEquals(clue, reference.size() < slots, direct.longIndex().hasPresence());
          assertEquals(clue, 0, direct.layout().longHeadWords);
          CompactIndex chosen = checkLong(clue + " default", reference, misses, options(shift), random);
          // the memory rule: direct only when it is not larger than the dense table with its arena; with large
          // chunks (the build-peak allowance covers these small builds) exactly then
          String sizes = clue + " " + direct.sizeInBytes() + " vs " + dense.sizeInBytes();
          if (chosen.longIndex().isDirect()) {
            assertTrue(sizes, direct.sizeInBytes() <= dense.sizeInBytes());
          }
          if (shift == 22) {
            assertEquals(sizes, direct.sizeInBytes() <= dense.sizeInBytes(), chosen.longIndex().isDirect());
          }
          assertTrue(clue, chosen.sizeInBytes() <= dense.sizeInBytes());
        }
      }
    }
  }

  @Test
  public void denseDirectRuleAndNote() throws Exception {
    // 8-byte rows: the limit is density 1 - 3.875 / 8 = 0.52; 40-byte rows: 0.90
    for (int rowBytes : new int[] {8, 40}) {
      for (double density : new double[] {0.98, 0.6, 0.4}) {
        Random random = new Random(7);
        CompactIndexBuilder builder = new CompactIndexBuilder(true, options(22));
        int n = 0;
        for (int i = 0; i < 100_000; i++) {
          if (i == 0 || i == 99_999 || random.nextDouble() < density) {
            builder.appendLong(i, randomRow(random, rowBytes), Mem.BYTE_ARRAY_OFFSET, rowBytes);
            n++;
          }
        }
        CompactIndex index = builder.build();
        double limit = 1 - 3.875 / rowBytes;
        String clue = "rowBytes=" + rowBytes + " density=" + density;
        assertEquals(clue, (double) n / 100_000 >= limit + 0.01, index.longIndex().isDirect());
        if (index.longIndex().isDirect()) {
          assertEquals(clue, null, builder.denseDirectNote());
        } else {
          assertTrue(clue, builder.denseDirectNote().startsWith("direct records not used"));
        }
      }
    }
  }

  @Test
  public void denseDirectOnlyForUniqueFixedSizeStride1Builds() throws Exception {
    Random random = new Random(11);
    // rows of different sizes, duplicate keys, a stride: the dense table
    Map<Long, List<byte[]>> varRows = denseKeys(random, 0, 2000, 1.0, -1);
    assertFalse(checkLong("var", varRows, commonMisses(random), options(22), random).longIndex().isDirect());
    Map<Long, List<byte[]>> dups = denseKeys(random, 0, 2000, 1.0, 16);
    dups.get(5L).add(randomRow(random, 16));
    assertFalse(checkLong("dups", dups, commonMisses(random), options(22), random).longIndex().isDirect());
    Map<Long, List<byte[]>> strided = new LinkedHashMap<>();
    for (int i = 0; i < 2000; i++) {
      List<byte[]> rows = new ArrayList<>();
      rows.add(randomRow(random, 16));
      strided.put(7L * i, rows);
    }
    CompactIndex s = checkLong("strided", strided, commonMisses(random), options(22), random);
    assertTrue(s.longIndex().isStrided() && !s.longIndex().isDirect());
    // records of no bytes have no records to place: the dense table
    Map<Long, List<byte[]>> empty = denseKeys(random, 0, 2000, 1.0, 0);
    assertFalse(checkLong("empty rows", empty, commonMisses(random), options(22), random).longIndex().isDirect());
  }

  @Test
  public void presenceBitmapForKeyOnlyBuilds() throws Exception {
    Random random = new Random(12);
    for (double density : new double[] {1.0, 0.9, 0.31}) {
      for (boolean dedupe : new boolean[] {false, true}) {
        String clue = "density=" + density + " dedupe=" + dedupe;
        Map<Long, List<byte[]>> reference = denseKeys(random, -1000, 5000, density, 0);
        if (dedupe) {
          // null-aware builds keep one row per key
          reference.get(-1000L).add(new byte[0]);
        }
        CompactIndexBuilder.Options o = options(22);
        o.storeValues = false;
        o.dedupe = dedupe;
        CompactIndex index = checkLong(clue, reference, denseMisses(random, -1000, 5000), o, random);
        assertTrue(clue, index.longIndex().isDirect());
        assertEquals(clue, reference.size() < 5000, index.longIndex().hasPresence());
        for (long k = -1100; k < 4100; k++) {
          assertEquals(clue + " " + k, reference.containsKey(k), index.longIndex().directContains(k));
          assertEquals(clue + " " + k, reference.containsKey(k), index.lookupLong(k) != 0);
        }
        assertFalse(index.longIndex().directContains(Long.MIN_VALUE) || index.longIndex().directContains(Long.MAX_VALUE));
        // the bitmap (1 bit per slot) or nothing, instead of the 4-byte table
        long expected = 16 + (reference.size() < 5000 ? 16 + 8 * ((5000 + 63) / 64) : 0);
        assertEquals(clue, expected, index.indexSizeInBytes());
        CompactIndexBuilder.Options table = options(22);
        table.storeValues = false;
        table.dedupe = dedupe;
        table.denseDirect = false;
        CompactIndex dense = checkLong(clue, reference, denseMisses(random, -1000, 5000), table, random);
        assertEquals(clue, 16 + 4 * 5000, dense.indexSizeInBytes());
      }
    }
    // a tiny range with a hole: the bitmap array would be larger than the table ({0, 2}: 3 slots)
    Map<Long, List<byte[]>> tiny = new LinkedHashMap<>();
    tiny.put(0L, new ArrayList<>(java.util.Collections.singletonList(new byte[0])));
    tiny.put(2L, new ArrayList<>(java.util.Collections.singletonList(new byte[0])));
    CompactIndexBuilder.Options t = options(22);
    t.storeValues = false;
    assertFalse(checkLong("tiny", tiny, commonMisses(random), t, random).longIndex().isDirect());
    // duplicate keys without dedupe keep their row counts: the dense table
    Map<Long, List<byte[]>> dups = denseKeys(random, 0, 3000, 1.0, 0);
    dups.get(7L).add(new byte[0]);
    CompactIndexBuilder.Options o = options(22);
    o.storeValues = false;
    assertFalse(checkLong("dups", dups, commonMisses(random), o, random).longIndex().isDirect());
  }

  @Test
  public void corruptDenseDirectInputsAreRejected() throws Exception {
    Random random = new Random(13);
    CompactIndexBuilder.Options o = options(5);
    o.forceDenseDirect = true;
    Map<Long, List<byte[]>> reference = denseKeys(random, 100, 700, 0.8, 16);
    CompactIndex index = checkLong("corrupt", reference, commonMisses(random), o, random);
    assertTrue(index.longIndex().hasPresence());
    byte[] good = TestSupport.serialize(index);
    // the flags byte follows the stride: magic, version, 3 bytes, 2 ints, 6 longs
    int flags = 4 + 4 + 3 + 8 + 48;
    assertEquals(3, good[flags]);
    for (int bad : new int[] {1, 2, 4, 7}) {
      byte[] copy = good.clone();
      copy[flags] = (byte) bad;
      try {
        TestSupport.deserialize(copy);
        fail("flags " + bad);
      } catch (IOException expected) {
        // rejected
      }
    }
    // a reversed range whose difference wraps to the slot count of a valid one
    CompactIndexBuilder.Options two = options(22);
    two.storeValues = false;
    CompactIndexBuilder b2 = new CompactIndexBuilder(true, two);
    b2.appendLong(Long.MIN_VALUE, null, 0, 0);
    b2.appendLong(Long.MIN_VALUE + 1, null, 0, 0);
    CompactIndex pair = b2.build();
    assertTrue(pair.longIndex().isDirect() && !pair.longIndex().hasPresence());
    byte[] reversed = TestSupport.serialize(pair);
    java.nio.ByteBuffer header = java.nio.ByteBuffer.wrap(reversed);
    int minAt = 4 + 4 + 3 + 8 + 24;
    header.putLong(minAt, Long.MAX_VALUE).putLong(minAt + 8, Long.MIN_VALUE);
    try {
      TestSupport.deserialize(reversed);
      fail("reversed range");
    } catch (IOException expected) {
      // rejected
    }
    // a key bit more or less in the bitmap (its last word ends the stream)
    for (int bit = 0; bit < 64; bit += 21) {
      byte[] copy = good.clone();
      copy[copy.length - 8 + bit / 8] ^= (byte) (1 << (bit % 8));
      try {
        TestSupport.deserialize(copy);
        fail("bitmap bit " + bit);
      } catch (IOException expected) {
        assertTrue(expected.getMessage(), expected.getMessage().contains("presence bitmap"));
      }
    }
  }

  @Test
  public void denseDirectKeepsTheTableWhenScatteredRowsWouldDoubleTheBuildPeak() throws Exception {
    // rows that hold their key (word 0): the dense table keeps the arrival-order arena as it is, so a direct
    // pass over scattered keys would hold both arenas at once (Codex review, pass 3)
    for (boolean scattered : new boolean[] {false, true}) {
      CompactIndexBuilder.Options o = options(12);
      o.rowKey = new RowKey(new int[] {0}, new int[] {64}, new int[] {64});
      CompactIndexBuilder builder = new CompactIndexBuilder(true, o);
      int n = 65536;
      for (int i = 0; i < n; i++) {
        long key = scattered ? (long) (i % 64) * 1024 + i / 64 : i;
        byte[] row = new byte[16];
        java.nio.ByteBuffer.wrap(row).order(java.nio.ByteOrder.LITTLE_ENDIAN).putLong(0, key).putLong(8, ~key);
        builder.appendLong(key, row, Mem.BYTE_ARRAY_OFFSET, 16);
      }
      CompactIndex index = builder.build();
      String clue = "scattered=" + scattered;
      assertEquals(clue, !scattered, index.longIndex().isDirect());
      if (scattered) {
        assertTrue(clue, builder.denseDirectNote().contains("peak"));
      }
      for (long k = -5; k < n + 5; k++) {
        long p = index.lookupLong(k);
        assertEquals(clue + " " + k, k >= 0 && k < n, p != 0);
        if (p != 0) {
          List<byte[]> rows = TestSupport.rows(index, p);
          assertEquals(k, java.nio.ByteBuffer.wrap(rows.get(0)).order(java.nio.ByteOrder.LITTLE_ENDIAN).getLong(0));
        }
      }
    }
  }
}
