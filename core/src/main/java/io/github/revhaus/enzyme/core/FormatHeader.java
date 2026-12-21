/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/** The fixed leading part of a serialized {@link CompactIndex}: magic, version and the per-relation variant. */
public final class FormatHeader {
  public static final int MAGIC = 0x43524C58; // "CRLX"
  /**
   * 2: the key of a perfect-hash long relation may be verified from the row ({@link RowKey}).
   * 3: encoded rows ({@link #VALUE_ENCODED}); the relation header in front of this one carries their format.
   * 4: the stride of a dense table ({@link #denseStride}).
   * 5: the rows of a VALUE_VAR group lie in one arena chunk (see {@link Arena}); the bytes are as in 4.
   * 6: dense direct relations ({@link #direct}) and the presence bitmap ({@link #presence}): a flags byte after
   * the stride.
   */
  public static final int VERSION = 6;

  private static final int FLAG_DIRECT = 1;
  private static final int FLAG_PRESENCE = 2;

  public static final int KEY_LONG_DENSE = 0;
  public static final int KEY_LONG_MPHF = 1;
  public static final int KEY_BYTES = 2;

  /** No value bytes (key-only and null-aware relations). */
  public static final int VALUE_NONE = 0;
  /** All rows have the same size: no length word. */
  public static final int VALUE_FIXED = 1;
  /** A length word before every row. */
  public static final int VALUE_VAR = 2;
  /**
   * All rows are records of {@link #fixedRowWords} words that are not rows themselves: the relation decodes
   * them (the v2 value format). No length word, like VALUE_FIXED.
   */
  public static final int VALUE_ENCODED = 3;

  public final int keyMode;
  public final int valueMode;
  /** One row per key: groups have no row count. */
  public final boolean unique;
  /** Row size in words for VALUE_FIXED, else 0. */
  public final int fixedRowWords;
  /** Key size in bytes when all keys of a KEY_BYTES relation have the same size, else -1. */
  public final int fixedKeyBytes;
  public final long numKeys;
  public final long numRows;
  public final long seed;
  public final long denseMin;
  public final long denseMax;
  /**
   * KEY_LONG_DENSE only: every key is {@code denseMin + i * denseStride}; slot i of the dense table holds that
   * key. 1 = consecutive values (the plain dense table). Other modes: 1.
   */
  public final long denseStride;
  /**
   * KEY_LONG_MPHF only: when not null the groups have no key word and a lookup verifies the key from the
   * first row of the group; null = the key is stored in front of the group.
   */
  public final RowKey rowKey;
  /**
   * KEY_LONG_DENSE, stride 1, unique keys only: no dense table. The record of key k lies at a position computed
   * from its slot {@code k - denseMin} ({@link LongIndex#directPosition}); a relation without stored values
   * keeps no arena besides its header word. The empty slots of the range are zero words.
   */
  public final boolean direct;
  /**
   * {@link #direct} only: a presence bitmap (one bit per slot) says which slots hold a key. Absent when every
   * slot of [denseMin, denseMax] holds one.
   */
  public final boolean presence;

  public FormatHeader(int keyMode, int valueMode, boolean unique, int fixedRowWords, int fixedKeyBytes,
      long numKeys, long numRows, long seed, long denseMin, long denseMax) {
    this(keyMode, valueMode, unique, fixedRowWords, fixedKeyBytes, numKeys, numRows, seed, denseMin, denseMax,
        null);
  }

  public FormatHeader(int keyMode, int valueMode, boolean unique, int fixedRowWords, int fixedKeyBytes,
      long numKeys, long numRows, long seed, long denseMin, long denseMax, RowKey rowKey) {
    this(keyMode, valueMode, unique, fixedRowWords, fixedKeyBytes, numKeys, numRows, seed, denseMin, denseMax,
        1, rowKey);
  }

  public FormatHeader(int keyMode, int valueMode, boolean unique, int fixedRowWords, int fixedKeyBytes,
      long numKeys, long numRows, long seed, long denseMin, long denseMax, long denseStride, RowKey rowKey) {
    this(keyMode, valueMode, unique, fixedRowWords, fixedKeyBytes, numKeys, numRows, seed, denseMin, denseMax,
        denseStride, rowKey, false, false);
  }

  public FormatHeader(int keyMode, int valueMode, boolean unique, int fixedRowWords, int fixedKeyBytes,
      long numKeys, long numRows, long seed, long denseMin, long denseMax, long denseStride, RowKey rowKey,
      boolean direct, boolean presence) {
    if (!directValid(keyMode, valueMode, unique, fixedRowWords, numKeys, denseMin, denseMax, denseStride, direct,
        presence)) {
      throw new IllegalArgumentException("dense direct layout: keyMode " + keyMode + " valueMode " + valueMode
          + " unique " + unique + " rowWords " + fixedRowWords + " keys " + numKeys + " range [" + denseMin + ", "
          + denseMax + "] stride " + denseStride + " presence " + presence);
    }
    this.direct = direct;
    this.presence = presence;
    if (rowKey != null && (keyMode != KEY_LONG_MPHF || valueMode == VALUE_NONE)) {
      throw new IllegalArgumentException("a row key needs perfect-hash long keys and stored rows");
    }
    if (denseStride < 1 || (denseStride != 1 && keyMode != KEY_LONG_DENSE)) {
      throw new IllegalArgumentException("dense stride " + denseStride);
    }
    this.denseStride = denseStride;
    this.rowKey = rowKey;
    this.keyMode = keyMode;
    this.valueMode = valueMode;
    this.unique = unique;
    this.fixedRowWords = fixedRowWords;
    this.fixedKeyBytes = fixedKeyBytes;
    this.numKeys = numKeys;
    this.numRows = numRows;
    this.seed = seed;
    this.denseMin = denseMin;
    this.denseMax = denseMax;
  }

  public void writeTo(DataOutput out) throws IOException {
    out.writeInt(MAGIC);
    out.writeInt(VERSION);
    out.writeByte(keyMode);
    out.writeByte(valueMode);
    out.writeBoolean(unique);
    out.writeInt(fixedRowWords);
    out.writeInt(fixedKeyBytes);
    out.writeLong(numKeys);
    out.writeLong(numRows);
    out.writeLong(seed);
    out.writeLong(denseMin);
    out.writeLong(denseMax);
    out.writeLong(denseStride);
    out.writeByte((direct ? FLAG_DIRECT : 0) | (presence ? FLAG_PRESENCE : 0));
    if (rowKey == null) {
      out.writeByte(0);
    } else {
      rowKey.writeTo(out);
    }
  }

  public static FormatHeader readFrom(DataInput in) throws IOException {
    int magic = in.readInt();
    if (magic != MAGIC) {
      throw new IOException("not a compact relation: magic " + Integer.toHexString(magic));
    }
    int version = in.readInt();
    if (version != VERSION) {
      throw new IOException("unsupported compact relation format version " + version
          + " (this build reads version " + VERSION + "); driver and executors must run the same build");
    }
    int keyMode = in.readByte();
    int valueMode = in.readByte();
    boolean unique = in.readBoolean();
    int fixedRowWords = in.readInt();
    int fixedKeyBytes = in.readInt();
    long numKeys = in.readLong();
    long numRows = in.readLong();
    long seed = in.readLong();
    long denseMin = in.readLong();
    long denseMax = in.readLong();
    long denseStride = in.readLong();
    int flags = in.readByte();
    boolean direct = (flags & FLAG_DIRECT) != 0;
    boolean presence = (flags & FLAG_PRESENCE) != 0;
    int rowKeyParts = in.readByte();
    if (keyMode < KEY_LONG_DENSE || keyMode > KEY_BYTES || valueMode < VALUE_NONE || valueMode > VALUE_ENCODED
        || fixedRowWords < 0 || numKeys < 0 || numRows < numKeys
        || denseStride < 1 || (denseStride != 1 && keyMode != KEY_LONG_DENSE)
        || (rowKeyParts != 0 && (keyMode != KEY_LONG_MPHF || valueMode == VALUE_NONE))
        || (flags & ~(FLAG_DIRECT | FLAG_PRESENCE)) != 0
        || !directValid(keyMode, valueMode, unique, fixedRowWords, numKeys, denseMin, denseMax, denseStride, direct,
            presence)) {
      throw new IOException("corrupt compact relation header");
    }
    RowKey rowKey = rowKeyParts == 0 ? null : RowKey.readFrom(in, rowKeyParts);
    return new FormatHeader(keyMode, valueMode, unique, fixedRowWords, fixedKeyBytes, numKeys, numRows, seed,
        denseMin, denseMax, denseStride, rowKey, direct, presence);
  }

  /**
   * The constraints of a dense direct layout: dense, stride 1, unique, a non-empty range that fits the dense
   * limit, records of one non-zero size (or no values), and a presence bitmap exactly when the keys do not fill
   * the range.
   */
  private static boolean directValid(int keyMode, int valueMode, boolean unique, int fixedRowWords, long numKeys,
      long denseMin, long denseMax, long denseStride, boolean direct, boolean presence) {
    if (!direct) {
      return !presence;
    }
    long range = denseMax - denseMin;
    // denseMin <= denseMax first: a reversed range can wrap to a small positive difference
    return keyMode == KEY_LONG_DENSE && denseStride == 1 && unique && numKeys > 0 && denseMin <= denseMax
        && range >= 0 && range < LongIndex.MAX_DENSE_SLOTS && numKeys <= range + 1
        && (valueMode == VALUE_NONE ? fixedRowWords == 0
            : (valueMode == VALUE_FIXED || valueMode == VALUE_ENCODED) && fixedRowWords > 0)
        && presence == (numKeys < range + 1);
  }
}
