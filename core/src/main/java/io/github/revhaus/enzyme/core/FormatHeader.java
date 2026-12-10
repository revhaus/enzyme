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
   */
  public static final int VERSION = 5;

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
    int rowKeyParts = in.readByte();
    if (keyMode < KEY_LONG_DENSE || keyMode > KEY_BYTES || valueMode < VALUE_NONE || valueMode > VALUE_ENCODED
        || fixedRowWords < 0 || numKeys < 0 || numRows < numKeys
        || denseStride < 1 || (denseStride != 1 && keyMode != KEY_LONG_DENSE)
        || (rowKeyParts != 0 && (keyMode != KEY_LONG_MPHF || valueMode == VALUE_NONE))) {
      throw new IOException("corrupt compact relation header");
    }
    RowKey rowKey = rowKeyParts == 0 ? null : RowKey.readFrom(in, rowKeyParts);
    return new FormatHeader(keyMode, valueMode, unique, fixedRowWords, fixedKeyBytes, numKeys, numRows, seed,
        denseMin, denseMax, denseStride, rowKey);
  }
}
