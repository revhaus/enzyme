/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * The immutable result of a build: index + arena + counts + the variant flags. Shared by all read-only copies
 * of a relation; every method is safe for concurrent readers.
 *
 * A lookup returns the arena position of the key's group (0 = no such key); rows are then reached with
 * {@link #layout()} and {@link #arena()}.
 */
public final class CompactIndex {
  private final FormatHeader header;
  private final ArenaLayout layout;
  private final Arena arena;
  private final LongIndex longIndex;
  private final BytesIndex bytesIndex;

  CompactIndex(FormatHeader header, Arena arena, LongIndex longIndex, BytesIndex bytesIndex) {
    this.header = header;
    this.layout = new ArenaLayout(header);
    this.arena = arena;
    this.longIndex = longIndex;
    this.bytesIndex = bytesIndex;
  }

  public FormatHeader header() {
    return header;
  }

  public ArenaLayout layout() {
    return layout;
  }

  public Arena arena() {
    return arena;
  }

  public LongIndex longIndex() {
    return longIndex;
  }

  public BytesIndex bytesIndex() {
    return bytesIndex;
  }

  public long numKeys() {
    return header.numKeys;
  }

  public long numRows() {
    return header.numRows;
  }

  /** Position of the group of a long key, or 0. */
  public long lookupLong(long key) {
    return longIndex.lookup(key);
  }

  /** Position of the group whose key equals the given bytes, or 0. */
  public long lookupBytes(Object base, long offset, int length) {
    long position = bytesIndex.candidate(bytesIndex.hash(base, offset, length));
    if (position == 0) {
      return 0;
    }
    long[] chunk = arena.chunks()[(int) (position >>> arena.shift())];
    int index = (int) (position & ((1L << arena.shift()) - 1));
    if (layout.hasMeta) {
      if ((int) (chunk[index] >>> 32) != length) {
        return 0;
      }
      index++;
    } else if (length != layout.fixedKeyBytes) {
      return 0;
    }
    return Mem.equalBytes(chunk, Mem.LONG_ARRAY_OFFSET + 8L * index, base, offset, length) ? position : 0;
  }

  /** Heap bytes of everything a relation keeps: all arena chunks, the index tables, the pilots. */
  public long sizeInBytes() {
    return 96 + arena.sizeInBytes() + indexSizeInBytes();
  }

  /** Heap bytes of the index part only (dense table, or entries + pilots). */
  public long indexSizeInBytes() {
    return longIndex != null ? longIndex.sizeInBytes() : bytesIndex.sizeInBytes();
  }

  /** Iterates the distinct keys with the positions of their groups. */
  public KeyCursor keyCursor() {
    return new KeyCursor();
  }

  public final class KeyCursor {
    private long done;
    private long position;
    private long slot = -1;

    private KeyCursor() {}

    public boolean next() {
      if (done == header.numKeys) {
        return false;
      }
      if (header.direct) {
        do {
          slot++;
        } while (!longIndex.holds(slot));
        position = longIndex.directPosition(slot);
      } else if (header.keyMode == FormatHeader.KEY_LONG_DENSE) {
        int[] table = longIndex.denseTable();
        do {
          slot++;
        } while (table[(int) slot] == 0);
        position = table[(int) slot] & 0xFFFFFFFFL;
      } else {
        position = arena.nextUnit(done == 0 ? 1 : layout.groupEnd(arena, position));
      }
      done++;
      return true;
    }

    /** Arena position of the current group. */
    public long position() {
      return position;
    }

    /** Long keys: the current key. */
    public long longKey() {
      return header.keyMode == FormatHeader.KEY_LONG_DENSE ? header.denseMin + slot * header.denseStride
          : layout.longKey(arena, position);
    }
  }

  // ---- serialization: header, arena chunk by chunk, then the dense table, the presence bitmap (dense direct; none
  // when every slot holds a key) or the pilots. MPHF entries are not written; they are rebuilt by one sequential
  // pass over the arena.

  public void writeTo(DataOutput out) throws IOException {
    header.writeTo(out);
    arena.writeTo(out);
    if (header.direct) {
      if (header.presence) {
        long[] bits = longIndex.presence();
        out.writeInt(bits.length);
        byte[] buffer = new byte[1 << 16];
        long done = 0;
        long total = 8L * bits.length;
        while (done < total) {
          int step = (int) Math.min(buffer.length, total - done);
          Mem.copy(bits, Mem.LONG_ARRAY_OFFSET + done, buffer, Mem.BYTE_ARRAY_OFFSET, step);
          out.write(buffer, 0, step);
          done += step;
        }
      }
    } else if (header.keyMode == FormatHeader.KEY_LONG_DENSE) {
      int[] table = longIndex.denseTable();
      out.writeInt(table.length);
      byte[] buffer = new byte[1 << 16];
      long done = 0;
      long total = 4L * table.length;
      while (done < total) {
        int step = (int) Math.min(buffer.length, total - done);
        Mem.copy(table, Mem.INT_ARRAY_OFFSET + done, buffer, Mem.BYTE_ARRAY_OFFSET, step);
        out.write(buffer, 0, step);
        done += step;
      }
    } else {
      (longIndex != null ? longIndex.mphf() : bytesIndex.mphf()).writeTo(out);
    }
  }

  public static CompactIndex readFrom(DataInput in) throws IOException {
    if (!Mem.LITTLE_ENDIAN) {
      throw new IOException("compact relations are supported on little-endian platforms only");
    }
    FormatHeader header = FormatHeader.readFrom(in);
    Arena arena = Arena.readFrom(in);
    if (header.direct) {
      return readDirect(in, header, arena);
    }
    if (header.keyMode == FormatHeader.KEY_LONG_DENSE) {
      int length = in.readInt();
      long range = header.denseMax - header.denseMin;
      long stride = header.denseStride;
      if (length < 0 || (header.numKeys > 0 && (range < 0 || range % stride != 0 || range / stride + 1 != length))) {
        throw new IOException("corrupt dense table length " + length);
      }
      int[] table = Alloc.ints(length, Alloc.DENSE_TABLE);
      byte[] buffer = new byte[1 << 16];
      long done = 0;
      long total = 4L * length;
      while (done < total) {
        int step = (int) Math.min(buffer.length, total - done);
        in.readFully(buffer, 0, step);
        Mem.copy(buffer, Mem.BYTE_ARRAY_OFFSET, table, Mem.INT_ARRAY_OFFSET + done, step);
        done += step;
      }
      return new CompactIndex(header, arena, LongIndex.dense(header.denseMin, header.denseMax, stride, table),
          null);
    }
    Mphf mphf = Mphf.readFrom(in);
    return readMphf(header, arena, mphf);
  }

  /**
   * Dense direct: the arena must have exactly the chunks the layout gives the range (a record outside its chunk
   * would be read from another one), and the presence bitmap exactly the keys of the header.
   */
  private static CompactIndex readDirect(DataInput in, FormatHeader header, Arena arena) throws IOException {
    long slots = header.denseMax - header.denseMin + 1;
    int words = header.valueMode == FormatHeader.VALUE_NONE ? 0 : header.fixedRowWords;
    int shift = arena.shift();
    if (LongIndex.directSlotShift(words, shift) < 0
        || arena.chunks().length != LongIndex.directChunks(slots, words, shift)) {
      throw new IOException("corrupt dense direct arena: " + arena.chunks().length + " chunks of 2^" + shift
          + " words for " + slots + " records of " + words + " words");
    }
    for (int c = 0; c < arena.chunks().length; c++) {
      if (arena.chunks()[c].length != LongIndex.directChunkWords(c, slots, words, shift)) {
        throw new IOException("corrupt dense direct arena chunk " + c + " of " + arena.chunks()[c].length + " words");
      }
    }
    long[] bits = null;
    if (header.presence) {
      int length = in.readInt();
      if (length != (slots + 63) >>> 6) {
        throw new IOException("corrupt presence bitmap length " + length + " for " + slots + " slots");
      }
      bits = Alloc.longs(length, Alloc.PRESENCE_BITMAP);
      byte[] buffer = new byte[1 << 16];
      long done = 0;
      long total = 8L * length;
      while (done < total) {
        int step = (int) Math.min(buffer.length, total - done);
        in.readFully(buffer, 0, step);
        Mem.copy(buffer, Mem.BYTE_ARRAY_OFFSET, bits, Mem.LONG_ARRAY_OFFSET + done, step);
        done += step;
      }
      long count = 0;
      for (long word : bits) {
        count += Long.bitCount(word);
      }
      int tail = (int) (slots & 63);
      if (count != header.numKeys || (tail != 0 && (bits[length - 1] >>> tail) != 0)) {
        throw new IOException("corrupt presence bitmap: " + count + " keys where the header has " + header.numKeys);
      }
    }
    return new CompactIndex(header, arena,
        LongIndex.direct(header.denseMin, header.denseMax, bits, words, shift), null);
  }

  private static CompactIndex readMphf(FormatHeader header, Arena arena, Mphf mphf) {
    long[] entries = EntryTable.allocate(mphf.numSlots());
    boolean longKeys = header.keyMode == FormatHeader.KEY_LONG_MPHF;
    CompactIndex index = new CompactIndex(header, arena,
        longKeys ? LongIndex.mphf(header.seed, mphf, entries, arena, new ArenaLayout(header)) : null,
        longKeys ? null : new BytesIndex(header.seed, mphf, entries));
    KeyCursor cursor = index.keyCursor();
    ArenaLayout layout = index.layout;
    long mask = (1L << arena.shift()) - 1;
    while (cursor.next()) {
      long position = cursor.position();
      long hash;
      if (longKeys) {
        hash = Hash64.hashLong(layout.longKey(arena, position), header.seed);
      } else {
        long key = layout.keyPosition(position);
        hash = Hash64.hashBytes(arena.chunks()[(int) (key >>> arena.shift())],
            Mem.LONG_ARRAY_OFFSET + 8L * (key & mask), layout.keyLength(arena, position), header.seed);
      }
      EntryTable.set(entries, mphf.slot(hash), position, Hash64.fingerprint(hash));
    }
    return index;
  }
}
