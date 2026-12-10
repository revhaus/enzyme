/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

final class TestSupport {
  private TestSupport() {}

  /** The rows of the group at {@code position}, walked the way a relation walks them. */
  static List<byte[]> rows(CompactIndex index, long position) {
    ArenaLayout layout = index.layout();
    Arena arena = index.arena();
    long mask = (1L << arena.shift()) - 1;
    long count = layout.count(arena, position);
    List<byte[]> result = new ArrayList<>();
    if (layout.valueMode == FormatHeader.VALUE_NONE) {
      for (long i = 0; i < count; i++) {
        result.add(new byte[0]);
      }
      return result;
    }
    long row = layout.firstRow(arena, position);
    for (long i = 0; i < count; i++) {
      if (i > 0) {
        row = arena.nextUnit(row);
      }
      long data = row;
      int length;
      if (layout.valueMode == FormatHeader.VALUE_VAR) {
        length = (int) arena.word(row);
        data = row + 1;
      } else {
        length = layout.fixedRowWords * 8;
      }
      byte[] bytes = new byte[length];
      if (length > 0) {
        Mem.copy(arena.chunks()[(int) (data >>> arena.shift())], Mem.LONG_ARRAY_OFFSET + 8 * (data & mask),
            bytes, Mem.BYTE_ARRAY_OFFSET, length);
      }
      result.add(bytes);
      row = layout.rowEnd(arena, row);
    }
    return result;
  }

  /**
   * The layout invariant of rows with a length word: the rows of a group lie in one arena chunk (of the
   * arena's own size, which the build raises for a group larger than the configured chunk).
   */
  static void checkVarGroupsInOneChunk(String clue, CompactIndex index) {
    if (index.layout().valueMode != FormatHeader.VALUE_VAR) {
      return;
    }
    Arena arena = index.arena();
    ArenaLayout layout = index.layout();
    int shift = arena.shift();
    CompactIndex.KeyCursor cursor = index.keyCursor();
    while (cursor.next()) {
      long position = cursor.position();
      long end = layout.groupEnd(arena, position);
      if ((position >>> shift) != ((end - 1) >>> shift)) {
        throw new AssertionError(clue + ": the group at " + position + " (ends at " + end
            + ") crosses a chunk end, chunks of 2^" + shift + " words");
      }
    }
  }

  static byte[] serialize(CompactIndex index) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(bytes);
    index.writeTo(out);
    out.flush();
    return bytes.toByteArray();
  }

  static CompactIndex deserialize(byte[] bytes) throws IOException {
    DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
    CompactIndex index = CompactIndex.readFrom(in);
    if (in.available() != 0) {
      throw new IOException(in.available() + " trailing bytes");
    }
    return index;
  }

  static long lookupBytes(CompactIndex index, byte[] key) {
    return index.lookupBytes(key, Mem.BYTE_ARRAY_OFFSET, key.length);
  }

  /** Prints a measurement line, prefixed with {@code MEASURE}. */
  static void measure(String line) {
    System.out.println("MEASURE " + line);
  }
}
