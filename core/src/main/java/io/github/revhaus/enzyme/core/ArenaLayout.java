/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * The record format of the arena and how to walk it. One group per distinct key:
 *
 * <pre>
 * long keys, dense : [row count, absent when unique] rows
 * long keys, MPHF  : [key, absent when the key is verified from the row] [row count, absent when unique] rows
 * bytes keys       : [key length u32 << 32 | row count u32, absent when unique and all keys have one size]
 *                    [key bytes, padded to 8] rows
 * row              : VALUE_VAR   [length in bytes] [row bytes, padded to 8]
 *                    VALUE_FIXED [row bytes]
 *                    VALUE_NONE  nothing
 * </pre>
 *
 * The head and the first row are one contiguous unit; every further row is a unit of its own and may start in
 * the next chunk (see {@link Arena#nextUnit}), except in a VALUE_VAR group, which lies in one chunk.
 */
public final class ArenaLayout {
  public final int keyMode;
  public final int valueMode;
  public final boolean unique;
  public final int fixedRowWords;
  public final int fixedKeyBytes;
  /** Bytes keys: the group starts with the length/count word. */
  public final boolean hasMeta;
  /** Long keys: words before the first row. */
  public final int longHeadWords;
  /** Long keys, MPHF: 1 when the group starts with its key word, 0 when the key is read from the row. */
  public final int longKeyWords;
  /** Long keys, MPHF: how to read the key from the first row, or null when it is stored. */
  public final RowKey rowKey;

  public ArenaLayout(FormatHeader h) {
    this.keyMode = h.keyMode;
    this.valueMode = h.valueMode;
    this.unique = h.unique;
    this.fixedRowWords = h.fixedRowWords;
    this.fixedKeyBytes = h.fixedKeyBytes;
    this.hasMeta = keyMode == FormatHeader.KEY_BYTES && (!unique || fixedKeyBytes < 0);
    this.rowKey = h.rowKey;
    this.longKeyWords = keyMode == FormatHeader.KEY_LONG_MPHF && rowKey == null ? 1 : 0;
    this.longHeadWords = longKeyWords + (unique ? 0 : 1);
  }

  /** Long keys, MPHF: the key of the group at {@code position}. */
  public long longKey(Arena arena, long position) {
    long[] chunk = arena.chunks()[(int) (position >>> arena.shift())];
    int index = (int) (position & ((1L << arena.shift()) - 1));
    if (rowKey == null) {
      return chunk[index];
    }
    return rowKey.read(chunk, index + longHeadWords + (valueMode == FormatHeader.VALUE_VAR ? 1 : 0));
  }

  /** Number of rows of the group at {@code position}. */
  public long count(Arena arena, long position) {
    if (unique) {
      return 1;
    }
    switch (keyMode) {
      case FormatHeader.KEY_LONG_DENSE:
        return arena.word(position);
      case FormatHeader.KEY_LONG_MPHF:
        return arena.word(position + longKeyWords);
      default:
        return arena.word(position) & 0xFFFFFFFFL;
    }
  }

  /** Bytes keys: length of the key of the group at {@code position}. */
  public int keyLength(Arena arena, long position) {
    return hasMeta ? (int) (arena.word(position) >>> 32) : fixedKeyBytes;
  }

  /** Bytes keys: position of the first key word. */
  public long keyPosition(long position) {
    return hasMeta ? position + 1 : position;
  }

  /** Position of the first row (for VALUE_NONE: the end of the group). */
  public long firstRow(Arena arena, long position) {
    if (keyMode == FormatHeader.KEY_BYTES) {
      return keyPosition(position) + Mem.words(keyLength(arena, position));
    }
    return position + longHeadWords;
  }

  /** Position right after the row unit at {@code rowPosition}. */
  public long rowEnd(Arena arena, long rowPosition) {
    if (valueMode == FormatHeader.VALUE_VAR) {
      return rowPosition + 1 + Mem.words(arena.word(rowPosition));
    }
    return rowPosition + fixedRowWords;
  }

  /** Position right after the last row of the group (before the chunk-boundary rule for the next group). */
  public long groupEnd(Arena arena, long position) {
    long row = firstRow(arena, position);
    if (valueMode == FormatHeader.VALUE_NONE) {
      return row;
    }
    long count = count(arena, position);
    row = rowEnd(arena, row);
    for (long i = 1; i < count; i++) {
      row = rowEnd(arena, arena.nextUnit(row));
    }
    return row;
  }
}
