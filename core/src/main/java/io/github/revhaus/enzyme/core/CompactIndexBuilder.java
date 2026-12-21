/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme.core;

/**
 * The build pipeline:
 *
 * <ol>
 * <li>Every incoming row is written straight into the arena, in arrival order, in the layout a relation with
 * unique keys has (the common case); only its key (long keys) or key hash (bytes keys) is kept next to it.
 * There is no staging copy of the rows.</li>
 * <li>{@link #build}: the hashes are radix-sorted ({@link RadixPairs}) together with the arena positions of
 * their rows. Equal hashes are adjacent, so the distinct keys and their rows are known, and the sorted
 * hashes are the input of the perfect hash ({@link MphfBuilder}), searched on several threads.</li>
 * <li>When the keys are unique and the rows already have their final layout, the arena is finished: the
 * index entries are filled from the sorted pairs. Otherwise the arena is rewritten once, group by group in
 * the order of each group's oldest row, and the chunks of the first arena are released behind that pass, so
 * the peak stays near one arena. That pass makes the rows of a key contiguous, adds the row counts and
 * applies the changes of layout that were not known while the rows arrived.</li>
 * </ol>
 *
 * The rows of a key are written in reverse arrival order: that is the order in which both stock relations
 * return them (a new row becomes the head of its key's list in {@code LongToUnsafeRowMap.updateIndex} and in
 * {@code BytesToBytesMap.Location.append}), so a compact relation answers {@code get} in exactly stock's
 * order.
 *
 * One instance builds one relation, either with long keys ({@link #appendLong}) or with byte-string keys
 * ({@link #appendBytes}). When {@link #build} throws {@link BuildFallbackException} the appended records are
 * still readable, in arrival order, through {@link #replay()} (and {@link #stagedLongKey}), so the caller can
 * build the stock relation from them. A limit of the arena that is hit while rows arrive does not interrupt
 * the caller: the rows from there on are kept aside and {@link #build} reports the limit.
 */
public final class CompactIndexBuilder {

  public static final class Options {
    /** Arena chunk size as a power of two of 8-byte words (22 = 32 MiB, 23 = 64 MiB). */
    public int chunkShift = Arena.DEFAULT_CHUNK_SHIFT;
    /** false: no value bytes are stored (key-only and null-aware relations). */
    public boolean storeValues = true;
    /** Keep one row per key (null-aware relations: only key presence matters). */
    public boolean dedupe = false;
    public boolean allowDense = true;
    /**
     * Benchmarks only: use the dense table whenever the key range
     * fits into one array, whatever the size rule says.
     */
    public boolean forceDense = false;
    /**
     * Long keys whose gaps share a common divisor (hourly timestamps, scaled decimals) may use a strided dense
     * table: one slot per {@code min + i * stride}. The dense rule is
     * applied to the slots instead of the range.
     */
    public boolean allowStrided = true;
    /**
     * Dense builds with unique keys (stride 1): no dense table. Records of one size are stored at a position
     * computed from the key ({@code (key - min) * width}, see {@link LongIndex#directPosition}) when that is not
     * larger than the dense table with its arena; a build without stored values keeps a presence bitmap (one bit
     * per slot) instead of the table, or nothing when the keys fill the range.
     */
    public boolean denseDirect = true;
    /** Tests and benchmarks: dense direct records whenever the layout allows them, whatever their size. */
    public boolean forceDenseDirect = false;
    /** The dense rule: dense when more than this share of the key range is used. */
    public double denseMinDensity = LongIndex.DEFAULT_MIN_DENSITY;
    /**
     * Below {@link #denseMinDensity}, still dense when the relation grows by at most this share over the one
     * with the perfect hash ({@link LongIndex#denseWithinGrowth}); 0 = no.
     */
    public double denseMaxGrowth = 0;
    /**
     * Long keys with stored rows: how the key can be read back from a row, or null. In perfect-hash mode the
     * key word is then not stored; ignored in dense mode.
     */
    public RowKey rowKey = null;
    public double lambda = MphfBuilder.DEFAULT_LAMBDA;
    public double alpha = MphfBuilder.DEFAULT_ALPHA;
    /** Attempts with a new hash seed before giving up. */
    public int maxSeeds = 8;
    /**
     * Rows with a length word: the largest chunk (a power of two of 8-byte words) a relation may take so that
     * the rows of each key lie in one chunk; a key with more rows falls back ({@code groupTooLarge}). 25 = 256
     * MiB: larger contiguous arrays on the driver and every executor risk failing humongous allocations.
     * Never below {@link #chunkShift}.
     */
    public int maxGroupChunkShift = 25;
    /** Upper bound of the arena address space in words (at most 2^32); lowered only by tests. */
    public long maxArenaWords = 1L << 32;
    /** Tests only: hashes of the first {@code weakSeeds} seeds are ANDed with this mask to force collisions. */
    public long weakHashMask = -1L;
    public int weakSeeds = 0;
    /**
     * Threads that sort the key hashes and search the perfect hash; 1 = the
     * calling thread only. The result does not depend on it.
     */
    public int threads = 1;
  }


  /**
   * {@code -Denzyme.build.trace=true}: the phases of every build with their milliseconds on stderr (a
   * constant, so the calls cost nothing otherwise).
   */
  private static final boolean TRACE = Boolean.getBoolean("enzyme.build.trace");
  private long traceStart;
  private long traceLast;
  private StringBuilder traceLine;

  private void trace(String phase) {
    if (TRACE) {
      long now = System.nanoTime();
      if (traceLine == null) {
        traceLine = new StringBuilder("[build-trace] rows=" + n + " longKeys=" + longKeys);
        traceStart = now;
        traceLast = firstAppend == 0 ? now : firstAppend;
      }
      traceLine.append(String.format(java.util.Locale.ROOT, " %s=%.0f", phase, (now - traceLast) / 1e6));
      traceLast = now;
      if (phase.equals("done")) {
        System.err.println(traceLine.append(String.format(java.util.Locale.ROOT, " build()=%.0f ms",
            (now - traceStart) / 1e6)));
      }
    }
  }

  private long firstAppend;

  private final Options options;
  private final boolean longKeys;
  /** False for long keys without values: nothing is stored per row, the arena is laid out from the keys. */
  private final boolean hasRaw;
  private final boolean storeRows;
  private final int shift;
  private final long mask;
  private final long usable;
  /** Long keys, or key hashes (first seed) for bytes keys, in arrival order. */
  private long[] keys = new long[1024];
  private int n;
  private long minKey = Long.MAX_VALUE;
  private long maxKey = Long.MIN_VALUE;
  /** Dense builds: the stride of the table and the constants of {@link LongIndex#slotOf}. */
  private long denseStride = 1;
  private long denseInverse = 1;
  private int denseShift = 0;
  private int seedIndex;
  private boolean sorted;
  /** Seeds tried by the last build (1 = no reseed); for tests and logs. */
  private int seedsUsed;
  /** Why a dense build that could have had direct records kept the dense table, or null. */
  private String denseDirectNote;

  // ---- the arena in arrival order. A unit is
  //   long keys : [key, when rawKey] [row length, when rawVar] row
  //   bytes keys: [key length << 32 | 1, when rawMeta] key [row length, when rawVar] row   (row part: storeRows)
  // The flags start as the cheapest layout and are raised when a row shows it does not hold (a row or key of
  // another size, a row too short to hold its key); the units written so far are then rewritten once.
  private RawArena raw;
  private int rawCount;
  private boolean rawKey;
  private boolean rawVar;
  private boolean rawMeta;
  private int row0Bytes;
  private int key0Bytes;
  /** A row whose key fields do not give the key it was appended with (see Options.rowKey). */
  private boolean rowKeyBad;
  private long rowKeyFound;
  private long rowKeyExpected;
  /** Set when the arena hit a limit while rows arrived; the rows from there on are in {@link #overflow}. */
  private BuildFallbackException overflowCause;
  private StagingBuffer overflow;
  /** Optional re-encoding of the stored rows, applied by the rewrite pass. */
  private RowTransform transform;

  // the unit read by parse()
  private long[] uChunk;
  private int uKey;
  private int uKeyLength;
  private int uRow;
  private int uRowLength;
  private int uWords;

  public CompactIndexBuilder(boolean longKeys, Options options) {
    if (options.chunkShift < Arena.MIN_CHUNK_SHIFT || options.chunkShift > Arena.MAX_CHUNK_SHIFT) {
      throw new IllegalArgumentException("chunkShift " + options.chunkShift);
    }
    this.longKeys = longKeys;
    this.options = options;
    this.storeRows = options.storeValues;
    this.hasRaw = !longKeys || options.storeValues;
    this.shift = options.chunkShift;
    this.mask = (1L << shift) - 1;
    this.usable = RawArena.usableWords(shift);
    this.rawKey = longKeys && options.rowKey == null;
  }

  public int numRecords() {
    return n;
  }

  public int seedsUsed() {
    return seedsUsed;
  }

  /**
   * After {@link #build}: why a dense build with unique keys and records of one size kept the dense table
   * instead of direct records (for EXPLAIN), or null when it did not (direct records, or not applicable).
   */
  public String denseDirectNote() {
    return denseDirectNote;
  }

  /** Long keys without stored values: the keys in an unspecified order (for a fallback). */
  public long stagedLongKey(int i) {
    return keys[i];
  }

  private void grow() {
    if (TRACE && n == 0) {
      firstAppend = System.nanoTime();
    }
    if (n == keys.length) {
      if (n >= Integer.MAX_VALUE - 16) {
        throw new IllegalStateException("too many rows");
      }
      keys = Alloc.copyOf(keys, (int) Math.min(Integer.MAX_VALUE - 16, (long) n * 2), Alloc.STAGED_KEYS);
    }
  }

  public void appendLong(long key, Object rowBase, long rowOffset, int rowLength) {
    grow();
    keys[n] = key;
    minKey = Math.min(minKey, key);
    maxKey = Math.max(maxKey, key);
    if (hasRaw) {
      if (overflowCause == null) {
        try {
          rawAppendLong(key, rowBase, rowOffset, rowLength);
        } catch (BuildFallbackException e) {
          startOverflow(e);
        }
      }
      if (overflowCause != null) {
        overflow.append(null, 0, 0, rowBase, rowOffset, rowLength);
      }
    }
    n++;
  }

  public void appendBytes(Object keyBase, long keyOffset, int keyLength, Object rowBase, long rowOffset,
      int rowLength) {
    grow();
    keys[n] = hashBytes(keyBase, keyOffset, keyLength);
    int length = storeRows ? rowLength : 0;
    if (overflowCause == null) {
      try {
        rawAppendBytes(keyBase, keyOffset, keyLength, rowBase, rowOffset, length);
      } catch (BuildFallbackException e) {
        startOverflow(e);
      }
    }
    if (overflowCause != null) {
      overflow.append(keyBase, keyOffset, keyLength, rowBase, rowOffset, length);
    }
    n++;
  }

  private void startOverflow(BuildFallbackException cause) {
    overflowCause = cause;
    overflow = new StagingBuffer();
  }

  private long seed() {
    return seedIndex;
  }

  private long weaken(long hash) {
    return seedIndex < options.weakSeeds ? hash & options.weakHashMask : hash;
  }

  private long hashBytes(Object base, long offset, int length) {
    return weaken(Hash64.hashBytes(base, offset, length, seed()));
  }

  private long hashLong(long key) {
    return weaken(Hash64.hashLong(key, seed()));
  }

  /**
   * Re-encodes every stored row in the rewrite pass (the v2 value format). Call it before {@link #build}; it
   * is used only when the rows have the size it asks for ({@link RowTransform#rowBytes}) and the encoded
   * arena is smaller than the plain one, and {@link FormatHeader#valueMode} of
   * the result says whether it was.
   */
  public void transform(RowTransform transform) {
    this.transform = transform;
  }

  public CompactIndex build() throws BuildFallbackException {
    if (!Mem.LITTLE_ENDIAN) {
      throw new BuildFallbackException("bigEndian", "compact relations need a little-endian platform");
    }
    if (overflowCause != null) {
      throw overflowCause;
    }
    if (!hasRaw) {
      return buildLongKeysOnly();
    }
    if (raw == null) {
      raw = new RawArena(shift, options.maxArenaWords, 0, false, null);
    }
    raw.trim();
    trace("append");
    CompactIndex index = longKeys ? buildLong() : buildBytes();
    trace("done");
    return index;
  }

  private BuildFallbackException noPerfectHash() {
    return new BuildFallbackException("perfectHash",
        "no perfect hash after " + options.maxSeeds + " hash seeds");
  }

  // ---------------------------------------------------------------- the arena in arrival order

  private boolean uniform() {
    return !rawVar && !rawMeta;
  }

  /** Words of every unit while {@link #uniform()} holds. */
  private int uniformWords(boolean key) {
    return (key ? 1 : 0) + (longKeys ? 0 : (int) Mem.words(key0Bytes)) + (storeRows ? (int) Mem.words(row0Bytes) : 0);
  }

  private void rawAppendLong(long key, Object rowBase, long rowOffset, int rowLength)
      throws BuildFallbackException {
    boolean shortRow = !rawKey && rowLength < 8L * options.rowKey.minRowWords();
    if (raw == null) {
      row0Bytes = rowLength;
      rawVar = (rowLength & 7) != 0;
      rawKey |= shortRow;
      raw = new RawArena(shift, options.maxArenaWords, uniform() ? uniformWords(rawKey) : 0, false, null);
    } else {
      if (!rawVar && rowLength != row0Bytes) {
        relayout(rawKey, true, false);
      }
      if (shortRow) {
        relayout(true, rawVar, false);
      }
    }
    int rowWords = (int) Mem.words(rowLength);
    long position = raw.place((rawKey ? 1 : 0) + (rawVar ? 1 : 0) + rowWords);
    long[] chunk = raw.chunks[(int) (position >>> shift)];
    int index = (int) (position & mask);
    if (rawKey) {
      chunk[index++] = key;
    }
    if (rawVar) {
      chunk[index++] = rowLength;
    }
    if (rowLength > 0) {
      Mem.copy(rowBase, rowOffset, chunk, Mem.LONG_ARRAY_OFFSET + 8L * index, rowLength);
    }
    if (!rawKey && !rowKeyBad) {
      long found = options.rowKey.read(chunk, index);
      if (found != key) {
        rowKeyBad = true;
        rowKeyFound = found;
        rowKeyExpected = key;
      }
    }
    rawCount++;
  }

  private void rawAppendBytes(Object keyBase, long keyOffset, int keyLength, Object rowBase, long rowOffset,
      int rowLength) throws BuildFallbackException {
    if (raw == null) {
      key0Bytes = keyLength;
      row0Bytes = rowLength;
      rawVar = storeRows && (rowLength & 7) != 0;
      raw = new RawArena(shift, options.maxArenaWords, uniform() ? uniformWords(false) : 0, false, null);
    } else {
      if (!rawMeta && keyLength != key0Bytes) {
        relayout(false, rawVar, true);
      }
      if (storeRows && !rawVar && rowLength != row0Bytes) {
        relayout(false, true, rawMeta);
      }
    }
    int keyWords = (int) Mem.words(keyLength);
    int rowWords = (int) Mem.words(rowLength);
    long position = raw.place((rawMeta ? 1 : 0) + keyWords + (storeRows ? (rawVar ? 1 : 0) + rowWords : 0));
    long[] chunk = raw.chunks[(int) (position >>> shift)];
    int index = (int) (position & mask);
    if (rawMeta) {
      chunk[index++] = ((long) keyLength << 32) | 1;
    }
    if (keyLength > 0) {
      Mem.copy(keyBase, keyOffset, chunk, Mem.LONG_ARRAY_OFFSET + 8L * index, keyLength);
    }
    index += keyWords;
    if (storeRows) {
      if (rawVar) {
        chunk[index++] = rowLength;
      }
      if (rowLength > 0) {
        Mem.copy(rowBase, rowOffset, chunk, Mem.LONG_ARRAY_OFFSET + 8L * index, rowLength);
      }
    }
    rawCount++;
  }

  /** Reads the unit at {@code position} of the arrival-order arena into the {@code u*} fields. */
  private void parse(long position) {
    long[] chunk = raw.chunks[(int) (position >>> shift)];
    int start = (int) (position & mask);
    int index = start;
    uChunk = chunk;
    if (longKeys) {
      uKeyLength = 0;
      uKey = index;
      if (rawKey) {
        index++;
      }
    } else {
      if (rawMeta) {
        uKeyLength = (int) (chunk[index++] >>> 32);
      } else {
        uKeyLength = key0Bytes;
      }
      uKey = index;
      index += (int) Mem.words(uKeyLength);
    }
    if (storeRows) {
      if (rawVar) {
        uRowLength = (int) chunk[index++];
      } else {
        uRowLength = row0Bytes;
      }
      uRow = index;
      index += (int) Mem.words(uRowLength);
    } else {
      uRowLength = 0;
      uRow = index;
    }
    uWords = index - start;
  }

  /** Long keys: the key of the unit read by {@link #parse}. */
  private long parsedKey() {
    return rawKey ? uChunk[uKey] : options.rowKey.read(uChunk, uRow);
  }

  /** The positions of the units of the arrival-order arena, in arrival order; every unit is parsed. */
  private final class Walk {
    private final boolean uniform = uniform();
    private final int unit = uniform ? uniformWords(rawKey) : 0;
    private long cursor = 1;

    long next() {
      long index = cursor & mask;
      if (uniform) {
        if (index + unit > usable) {
          cursor = (cursor | mask) + 1;
        }
        long position = cursor;
        cursor += unit;
        parse(position);
        return position;
      }
      // units have at least one word here: a unit that did not fit starts the next chunk
      if (index == raw.used[(int) (cursor >>> shift)]) {
        cursor = (cursor | mask) + 1;
      }
      long position = cursor;
      parse(position);
      cursor += uWords;
      return position;
    }

    /** Positions only (no memory is read when the units have one size). */
    long nextPosition() {
      if (!uniform) {
        return next();
      }
      if ((cursor & mask) + unit > usable) {
        cursor = (cursor | mask) + 1;
      }
      long position = cursor;
      cursor += unit;
      return position;
    }
  }

  private int[] rawPositions() {
    int[] positions = Alloc.ints(n, Alloc.BUILD_BUFFER);
    Walk walk = new Walk();
    for (int i = 0; i < n; i++) {
      positions[i] = (int) walk.nextPosition();
    }
    return positions;
  }

  /** Drops the chunks of the arrival-order arena below {@code position}: their units are not read again. */
  private int release(int released, long position) {
    int chunk = (int) (position >>> shift);
    while (released < chunk) {
      raw.chunks[released++] = null;
    }
    return released;
  }

  /**
   * Rewrites the units written so far with more words per unit. A dry run first: when the larger arena would
   * break a limit nothing is changed and the caller keeps the rows aside.
   */
  private void relayout(boolean newKey, boolean newVar, boolean newMeta) throws BuildFallbackException {
    relayoutInto(new RawArena(shift, options.maxArenaWords, 0, true, null), newKey, newVar, newMeta);
    boolean uniformAfter = !newVar && !newMeta;
    int unit = uniformAfter ? uniformWords(newKey) : 0;
    RawArena target = new RawArena(shift, options.maxArenaWords, unit, false, null);
    relayoutInto(target, newKey, newVar, newMeta);
    raw = target;
    rawKey = newKey;
    rawVar = newVar;
    rawMeta = newMeta;
  }

  private void relayoutInto(RawArena target, boolean newKey, boolean newVar, boolean newMeta)
      throws BuildFallbackException {
    boolean write = !target.isDry();
    Walk walk = new Walk();
    int released = 0;
    for (int i = 0; i < rawCount; i++) {
      long from = walk.next();
      int keyWords = (int) Mem.words(uKeyLength);
      int rowWords = (int) Mem.words(uRowLength);
      long position = target.place((newKey ? 1 : 0) + (newMeta ? 1 : 0) + keyWords
          + (storeRows ? (newVar ? 1 : 0) + rowWords : 0));
      if (write) {
        long[] chunk = target.chunks[(int) (position >>> shift)];
        int index = (int) (position & mask);
        if (newKey) {
          chunk[index++] = rawKey ? uChunk[uKey] : keys[i];
        }
        if (newMeta) {
          chunk[index++] = ((long) uKeyLength << 32) | 1;
        }
        System.arraycopy(uChunk, uKey + (longKeys && rawKey ? 1 : 0), chunk, index, keyWords);
        index += keyWords;
        if (storeRows) {
          if (newVar) {
            chunk[index++] = uRowLength;
          }
          System.arraycopy(uChunk, uRow, chunk, index, rowWords);
        }
        released = release(released, from);
      }
    }
  }

  // ---------------------------------------------------------------- sorted pairs and groups

  /**
   * The sorted (hash or slot, arrival index) pairs split into runs of equal values = the rows of one key, in
   * arrival order inside a run (the sort is stable).
   */
  private static final class Groups {
    long[] values;
    int[] rows;
    int distinct;
    /** Run r = [runStart[r], runStart[r + 1]); null when every run has one pair. */
    int[] runStart;
    /** One value per run, sorted. */
    long[] distinctValues;

    int start(int run) {
      return runStart == null ? run : runStart[run];
    }

    int end(int run) {
      return runStart == null ? run + 1 : runStart[run + 1];
    }
  }

  /**
   * @param verify equal values do not prove equal keys (bytes keys; long keys under a weakened test hash):
   *     compare the keys, and return null when two different keys share a value
   */
  private Groups groups(RadixPairs pairs, int[] positions, boolean verify) {
    long[] values = pairs.values;
    int[] rows = pairs.payload;
    int count = n;
    int distinct = count == 0 ? 0 : 1;
    if (!verify) {
      for (int i = 1; i < count; i++) {
        if (values[i] != values[i - 1]) {
          distinct++;
        }
      }
    } else {
      // The keys to compare lie anywhere in the arena: read the first word of each ahead of the comparisons
      // of a block, in a short loop whose cache misses overlap (as in writeGroups).
      boolean lookAhead = !uniform() || uniformWords(rawKey) > 0;
      for (int from = 1; from < count; from += 4 * AHEAD) {
        int to = Math.min(count, from + 4 * AHEAD);
        if (lookAhead) {
          long sum = 0;
          for (int i = from; i < to; i++) {
            if (values[i] == values[i - 1]) {
              long p = positions[rows[i]] & 0xFFFFFFFFL;
              long q = positions[rows[i - 1]] & 0xFFFFFFFFL;
              sum += raw.chunks[(int) (p >>> shift)][(int) (p & mask)]
                  + raw.chunks[(int) (q >>> shift)][(int) (q & mask)];
            }
          }
          touched = sum;
        }
        for (int i = from; i < to; i++) {
          if (values[i] != values[i - 1]) {
            distinct++;
          } else if (!sameKey(positions[rows[i - 1]] & 0xFFFFFFFFL, positions[rows[i]] & 0xFFFFFFFFL)) {
            return null;
          }
        }
      }
    }
    Groups g = new Groups();
    g.values = values;
    g.rows = rows;
    g.distinct = distinct;
    if (distinct == count) {
      g.distinctValues = values;
    } else {
      int[] runStart = Alloc.ints(distinct + 1, Alloc.BUILD_BUFFER);
      long[] distinctValues = Alloc.longs(distinct, Alloc.BUILD_BUFFER);
      int run = 0;
      for (int i = 0; i < count; i++) {
        if (i == 0 || values[i] != values[i - 1]) {
          runStart[run] = i;
          distinctValues[run++] = values[i];
        }
      }
      runStart[distinct] = count;
      g.runStart = runStart;
      g.distinctValues = distinctValues;
    }
    return g;
  }

  private boolean sameKey(long a, long b) {
    parse(a);
    if (longKeys) {
      long key = parsedKey();
      parse(b);
      return key == parsedKey();
    }
    long[] chunk = uChunk;
    int key = uKey;
    int length = uKeyLength;
    parse(b);
    return length == uKeyLength && Mem.equalBytes(chunk, Mem.LONG_ARRAY_OFFSET + 8L * key, uChunk,
        Mem.LONG_ARRAY_OFFSET + 8L * uKey, length);
  }

  // ---------------------------------------------------------------- long keys with rows

  private int valueMode() {
    if (!storeRows) {
      return FormatHeader.VALUE_NONE;
    }
    return n > 0 && !rawVar ? FormatHeader.VALUE_FIXED : FormatHeader.VALUE_VAR;
  }

  /** The transform, when the stored rows are what it expects. */
  private RowTransform usableTransform() {
    if (transform == null || !storeRows || n == 0) {
      return null;
    }
    return transform.rowBytes() < 0 || (!rawVar && row0Bytes == transform.rowBytes()) ? transform : null;
  }

  /**
   * Whether the encoded form is smaller: a record (plus the words in front of it) takes fewer words than the
   * row it replaces. Rows of different sizes always shrink (each loses its length word at least).
   */
  private boolean shrinks(RowTransform encode, int headWords, int encodedHeadWords) {
    return rawVar || encodedHeadWords + encode.words() < headWords + (int) Mem.words(row0Bytes);
  }

  /**
   * The greatest common divisor of the distances of the keys to the smallest key: the stride of a strided
   * dense table. 1 when the keys have no common stride, when strided tables are not allowed, when the key range
   * is small (the plain dense table is always used) or overflows a long.
   */
  private long keyStride(long range) {
    if (!options.allowStrided || n == 0 || range < LongIndex.ALWAYS_DENSE_RANGE) {
      // range < 0: max - min overflowed
      return 1;
    }
    long[] keys = this.keys;
    long min = minKey;
    long g = 0;
    for (int i = 0; i < n; i++) {
      // 0 <= d <= range: no overflow
      long d = keys[i] - min;
      if (g == 0 || d % g != 0) {
        g = gcd(g, d);
        if (g == 1) {
          return 1;
        }
      }
    }
    return g == 0 ? 1 : g;
  }

  private static long gcd(long a, long b) {
    while (b != 0) {
      long t = a % b;
      a = b;
      b = t;
    }
    return a;
  }

  private void setDenseStride(long stride) {
    denseStride = stride;
    denseInverse = LongIndex.strideInverse(stride);
    denseShift = LongIndex.strideShift(stride);
  }

  /** The slot of a key of this build in the dense table (after {@link #setDenseStride}). */
  private long slot(long key) {
    return LongIndex.slotOf(key, minKey, denseInverse, denseShift);
  }

  /**
   * The adaptive dense rule for a build with rows ({@link LongIndex#denseWithinGrowth}): the rows of either
   * layout estimated from the arrival-order arena; v2 records (the transform) where they would be used, and the
   * key word the perfect-hash layout stores (always with records, else when it cannot read the key back).
   */
  private boolean withinGrowth(long slots, long distinct, RowTransform candidate) {
    if (options.denseMaxGrowth <= 0) {
      return false;
    }
    long rowBytes = 8 * raw.usedWords() - (rawKey ? 8L * n : 0);
    long records = candidate == null ? rowBytes : 8L * n * candidate.words();
    long denseRows = candidate != null && records < rowBytes ? records : rowBytes;
    long hashRows = candidate != null && records + 8 * distinct < rowBytes + (rawKey ? 8 * distinct : 0)
        ? records + 8 * distinct : rowBytes + (options.rowKey == null ? 8 * distinct : 0);
    return LongIndex.denseWithinGrowth(slots, distinct, denseRows, hashRows, options.denseMaxGrowth);
  }

  private int countDistinctInRange(long slots) {
    long[] bits = Alloc.longs((int) ((slots + 63) >>> 6), Alloc.BUILD_BUFFER);
    int distinct = 0;
    for (int i = 0; i < n; i++) {
      long slot = slot(keys[i]);
      long bit = 1L << slot;
      int word = (int) (slot >>> 6);
      if ((bits[word] & bit) == 0) {
        bits[word] |= bit;
        distinct++;
      }
    }
    return distinct;
  }

  private CompactIndex buildLong() throws BuildFallbackException {
    final int count = n;
    RowTransform candidate = usableTransform();

    long range = maxKey - minKey;
    // the dense table would have lastSlot + 1 slots: every value of [min, max], or every stride-th one
    setDenseStride(count == 0 || range < 0 || !(options.allowDense || options.forceDense) ? 1 : keyStride(range));
    long lastSlot = range < 0 ? -1 : range / denseStride;
    boolean rangeFits = count == 0 || (range >= 0 && lastSlot < LongIndex.MAX_DENSE_SLOTS);
    // the rows are an upper bound of the distinct keys (and the size rule only grows with them)
    boolean denseCandidate = options.forceDense ? rangeFits
        : options.allowDense && (count == 0 || (rangeFits && (lastSlot < LongIndex.ALWAYS_DENSE_RANGE
            || (lastSlot + 1) * options.denseMinDensity < count || withinGrowth(lastSlot + 1, count, candidate))));
    if (denseCandidate) {
      int distinct = count == 0 ? 0 : countDistinctInRange(lastSlot + 1);
      if (options.forceDense || LongIndex.chooseDense(0, lastSlot, distinct, options.denseMinDensity)
          || withinGrowth(lastSlot + 1, distinct, candidate)) {
        seedsUsed = 1;
        RowTransform encode = candidate != null && shrinks(candidate, 0, 0) ? candidate : null;
        int valueMode = encode != null ? FormatHeader.VALUE_ENCODED : valueMode();
        int fixedRowWords = encode != null ? encode.words()
            : valueMode == FormatHeader.VALUE_FIXED ? row0Bytes >>> 3 : 0;
        boolean unique = options.dedupe || distinct == count;
        long min = distinct == 0 ? 0 : minKey;
        long max = distinct == 0 ? -1 : maxKey;
        long stride = distinct == 0 ? 1 : denseStride;
        FormatHeader header = new FormatHeader(FormatHeader.KEY_LONG_DENSE, valueMode, unique, fixedRowWords,
            -1, distinct, options.dedupe ? distinct : count, seed(), min, max, stride, null);
        if (distinct == count && distinct > 0 && stride == 1 && fixedRowWords > 0
            && (valueMode == FormatHeader.VALUE_FIXED || valueMode == FormatHeader.VALUE_ENCODED)
            && (options.denseDirect || options.forceDenseDirect)) {
          CompactIndex direct = buildDirect(encode, valueMode, fixedRowWords, count, lastSlot + 1);
          if (direct != null) {
            return direct;
          }
        }
        int[] table = Alloc.ints(distinct == 0 ? 0 : (int) (lastSlot + 1), Alloc.DENSE_TABLE);
        Arena arena;
        if (distinct == count && !rawKey && encode == null) {
          // the rows are where they belong: point the table at them
          Walk walk = new Walk();
          for (int i = 0; i < count; i++) {
            table[(int) slot(keys[i])] = (int) walk.nextPosition();
          }
          arena = raw.toArena();
        } else if (distinct == count) {
          int[] positions = Alloc.ints(count, Alloc.BUILD_BUFFER);
          arena = rewriteInOrder(header, encode, positions);
          for (int i = 0; i < count; i++) {
            table[(int) slot(keys[i])] = positions[i];
          }
        } else {
          long[] slots = Alloc.longs(count, Alloc.BUILD_BUFFER);
          for (int i = 0; i < count; i++) {
            slots[i] = slot(keys[i]);
          }
          int[] positions = rawPositions();
          Groups g = groups(RadixPairs.sortIndexed(slots, count, options.threads), positions, false);
          slots = null;
          arena = rewriteGroups(header, encode, g, positions);
          for (int run = 0; run < distinct; run++) {
            table[(int) g.distinctValues[run]] = positions[g.rows[g.start(run)]];
          }
        }
        raw = null;
        return new CompactIndex(header, arena, LongIndex.dense(min, max, stride, table), null);
      }
    }

    Mphf mphf;
    Groups g;
    int[] positions = rawPositions();
    for (seedsUsed = 1; ; seedsUsed++) {
      long[] hashes = Alloc.longs(count, Alloc.BUILD_BUFFER);
      for (int i = 0; i < count; i++) {
        hashes[i] = hashLong(keys[i]);
      }
      RadixPairs pairs = RadixPairs.sortIndexed(hashes, count, options.threads);
      hashes = null;
      trace("sort");
      g = groups(pairs, positions, seedIndex < options.weakSeeds);
      trace("groups");
      mphf = g == null ? null
          : MphfBuilder.buildSorted(g.distinctValues, g.distinct, options.lambda, options.alpha, options.threads);
      trace("perfectHash");
      if (mphf != null) {
        break;
      }
      if (seedsUsed >= options.maxSeeds) {
        throw noPerfectHash();
      }
      seedIndex++;
    }
    // from here on a key is read from the arena (its key word, or its row)
    keys = null;
    int distinct = g.distinct;
    boolean unique = options.dedupe || distinct == count;
    // encoded rows do not hold the key, so it is stored in front of the group: one word a v1 relation that
    // reads its key from the row does not have
    RowTransform encode = candidate != null && shrinks(candidate, rawKey ? 1 : 0, 1) ? candidate : null;
    int valueMode = encode != null ? FormatHeader.VALUE_ENCODED : valueMode();
    int fixedRowWords = encode != null ? encode.words()
        : valueMode == FormatHeader.VALUE_FIXED ? row0Bytes >>> 3 : 0;
    // the key is read back from the rows when every row holds its key fields
    RowKey rowKey = encode == null && !rawKey && count > 0 ? options.rowKey : null;
    if (!rawKey && count > 0 && rowKeyBad) {
      // The caller's description of the key does not match its rows: never build a wrong index. (Without a
      // key word in the arrival-order arena the key of a group is read from its rows, also when the rows
      // are then encoded and the key is stored.)
      throw new BuildFallbackException("rowKeyMismatch", "the key read back from a stored row ("
          + rowKeyFound + ") is not the key of the row (" + rowKeyExpected + ")");
    }
    FormatHeader header = new FormatHeader(FormatHeader.KEY_LONG_MPHF, valueMode, unique, fixedRowWords, -1,
        distinct, options.dedupe ? distinct : count, seed(), 0, -1, rowKey);
    boolean storedKey = rowKey == null;
    long[] entries = EntryTable.allocate(mphf.numSlots());
    Arena arena;
    if (distinct == count && storedKey == rawKey && encode == null) {
      arena = raw.toArena();
    } else if (distinct == count) {
      arena = rewriteInOrder(header, encode, positions);
    } else {
      arena = rewriteGroups(header, encode, g, positions);
    }
    trace("arena");
    fillEntries(entries, mphf, g, positions);
    trace("entries");
    raw = null;
    LongIndex index = LongIndex.mphf(seed(), mphf, entries, arena, new ArenaLayout(header));
    return new CompactIndex(header, arena, index, null);
  }

  /**
   * Dense direct records: unique keys, stride 1, records of {@code words} words. The arena holds one record per
   * slot of [min, max] ({@link LongIndex#directPosition}), zero words in the holes, which a presence bitmap
   * tells from the keys. Used when the arena and the bitmap take at most the bytes of the dense table with its
   * arena (per build: {@code density >= 1 - 3.875 / recordBytes} in the limit), or always with
   * {@link Options#forceDenseDirect}; null = keep the dense table ({@link #denseDirectNote} says why).
   * One pass over the arrival-order arena; its chunks are released behind the pass.
   */
  private CompactIndex buildDirect(RowTransform encode, int valueMode, int words, int count, long slots)
      throws BuildFallbackException {
    int slotShift = LongIndex.directSlotShift(words, shift);
    if (slotShift < 0) {
      denseDirectNote = "a record of " + (8L * words) + " bytes does not fit into an arena chunk";
      return null;
    }
    long chunks = LongIndex.directChunks(slots, words, shift);
    long lastPosition = LongIndex.directPosition(slots - 1, words, shift, slotShift) + words;
    if (lastPosition > Math.min(options.maxArenaWords, (1L << 32) - 1)) {
      denseDirectNote = "direct records would exceed the arena's address space";
      return null;
    }
    boolean presence = count < slots;
    long bitmapWords = presence ? (slots + 63) >>> 6 : 0;
    // heap bytes as Arena.sizeInBytes and LongIndex.sizeInBytes count them: a reference and an array header per
    // chunk; the dense table's arena holds the header word and the records, a record never crossing a chunk end
    long directBytes = 16 + 8 * (slots * words) + 32 * chunks + 16 + (presence ? 16 + 8 * bitmapWords : 0);
    long usableWords = Arena.usableWords(shift);
    long inFirst = (usableWords - 1) / words;
    long tableChunks = 1 + (count <= inFirst ? 0 : (count - inFirst + usableWords / words - 1) / (usableWords / words));
    long tableBytes = 16 + 8 * (1 + (long) count * words) + 24 * tableChunks + 16 + 4 * slots;
    if (!options.forceDenseDirect && directBytes > tableBytes) {
      denseDirectNote = String.format(java.util.Locale.ROOT,
          "direct records not used: %.2fx the dense table's size at density %.2f", (double) directBytes / tableBytes,
          (double) count / slots);
      return null;
    }
    if (!options.forceDenseDirect) {
      // The table build peaks near the arrival-order arena + the table: it keeps that arena as it is
      // (rows that hold their key), or rewrites it in arrival order, releasing it behind the pass. The direct pass holds the
      // arrival-order arena until it has passed a chunk and the direct chunks from the first record that lands
      // in them: with keys arriving in key order the two stay near one arena, with scattered keys the peak nears
      // both arenas. Simulated from the arrival order, nothing allocated.
      long peak = directPeakWords(words, slotShift, count, slots);
      long tablePeak = raw.usedWords() + (4 * slots + 7) / 8;
      // allowance: the chunk granularity of both arenas (one chunk each) that key-ordered input pays
      if (peak > tablePeak + 2L * Arena.usableWords(shift)) {
        denseDirectNote = String.format(java.util.Locale.ROOT,
            "direct records not used: the build would peak at %.2fx the dense table's build (scattered key order)",
            (double) peak / tablePeak);
        return null;
      }
    }
    denseDirectNote = null;
    // chunks are allocated when the first record lands in them, so that a build side arriving in key order
    // (a dimension scanned in key order) frees the arrival-order arena about as fast as the direct one grows
    long[][] arenaChunks = new long[(int) chunks][];
    long[] present = presence ? Alloc.longs((int) bitmapWords, Alloc.PRESENCE_BITMAP) : null;
    RowTransform resolved = encode == null ? null : encode.resolve();
    long min = minKey;
    Walk walk = new Walk();
    int released = 0;
    for (int i = 0; i < count; i++) {
      long from = walk.next();
      long slot = keys[i] - min;
      long position = LongIndex.directPosition(slot, words, shift, slotShift);
      int c = (int) (position >>> shift);
      long[] chunk = arenaChunks[c];
      if (chunk == null) {
        chunk = arenaChunks[c] = Alloc.longs((int) LongIndex.directChunkWords(c, slots, words, shift),
            Alloc.ARENA_CHUNK);
      }
      int index = (int) (position & mask);
      if (resolved != null) {
        resolved.apply(uChunk, uRow, chunk, index);
      } else {
        System.arraycopy(uChunk, uRow, chunk, index, words);
      }
      if (present != null) {
        present[(int) (slot >>> 6)] |= 1L << slot;
      }
      released = release(released, from);
    }
    // chunks of holes only
    for (int c = 0; c < chunks; c++) {
      if (arenaChunks[c] == null) {
        arenaChunks[c] = Alloc.longs((int) LongIndex.directChunkWords(c, slots, words, shift), Alloc.ARENA_CHUNK);
      }
    }
    arenaChunks[0][0] = Arena.HEADER_WORD;
    trace("direct");
    FormatHeader header = new FormatHeader(FormatHeader.KEY_LONG_DENSE, valueMode, true, words, -1, count, count,
        seed(), min, maxKey, 1, null, true, presence);
    raw = null;
    return new CompactIndex(header, new Arena(arenaChunks, shift),
        LongIndex.direct(min, maxKey, present, words, shift), null);
  }

  /**
   * The largest number of words the direct pass holds at once (arrival-order chunks not yet released + direct
   * chunks allocated so far), replaying {@link #buildDirect}'s order of allocation and release on positions only.
   */
  private long directPeakWords(int words, int slotShift, int count, long slots) {
    int rawChunks = raw.numChunks;
    long[] releasedBefore = new long[rawChunks + 1];
    for (int c = 0; c < rawChunks; c++) {
      releasedBefore[c + 1] = releasedBefore[c] + raw.used[c];
    }
    long rawWords = releasedBefore[rawChunks];
    boolean[] allocated = new boolean[(int) LongIndex.directChunks(slots, words, shift)];
    long allocatedWords = 0;
    long peak = rawWords;
    int released = 0;
    long min = minKey;
    Walk walk = new Walk();
    for (int i = 0; i < count; i++) {
      long from = walk.nextPosition();
      int c = (int) ((keys[i] - min) >>> slotShift);
      if (!allocated[c]) {
        allocated[c] = true;
        allocatedWords += LongIndex.directChunkWords(c, slots, words, shift);
        peak = Math.max(peak, rawWords - releasedBefore[released] + allocatedWords);
      }
      released = Math.max(released, (int) (from >>> shift));
    }
    return peak;
  }

  // ---------------------------------------------------------------- bytes keys

  private CompactIndex buildBytes() throws BuildFallbackException {
    final int count = n;
    Mphf mphf;
    Groups g;
    int[] positions = rawPositions();
    for (seedsUsed = 1; ; seedsUsed++) {
      RadixPairs pairs = RadixPairs.sortIndexed(keys, count, options.threads);
      // the hashes live on in the sorted pairs; another seed computes them again from the stored keys
      keys = null;
      trace("sort");
      g = groups(pairs, positions, true);
      trace("groups");
      mphf = g == null ? null
          : MphfBuilder.buildSorted(g.distinctValues, g.distinct, options.lambda, options.alpha, options.threads);
      trace("perfectHash");
      if (mphf != null) {
        break;
      }
      if (seedsUsed >= options.maxSeeds) {
        throw noPerfectHash();
      }
      seedIndex++;
      keys = Alloc.longs(Math.max(count, 1), Alloc.BUILD_BUFFER);
      Walk walk = new Walk();
      for (int i = 0; i < count; i++) {
        walk.next();
        keys[i] = hashBytes(uChunk, Mem.LONG_ARRAY_OFFSET + 8L * uKey, uKeyLength);
      }
    }
    int distinct = g.distinct;
    boolean unique = options.dedupe || distinct == count;
    RowTransform candidate = usableTransform();
    RowTransform encode = candidate != null && shrinks(candidate, 0, 0) ? candidate : null;
    int valueMode = encode != null ? FormatHeader.VALUE_ENCODED : valueMode();
    int fixedRowWords = encode != null ? encode.words()
        : valueMode == FormatHeader.VALUE_FIXED ? row0Bytes >>> 3 : 0;
    int fixedKeyBytes = count > 0 && !rawMeta ? key0Bytes : -1;
    FormatHeader header = new FormatHeader(FormatHeader.KEY_BYTES, valueMode, unique, fixedRowWords,
        fixedKeyBytes, distinct, options.dedupe ? distinct : count, seed(), 0, -1);
    long[] entries = EntryTable.allocate(mphf.numSlots());
    Arena arena;
    if (distinct == count && encode == null) {
      // unique keys: the units already have the final layout (a length word exactly when key sizes differ)
      arena = raw.toArena();
    } else if (distinct == count) {
      arena = rewriteInOrder(header, encode, positions);
    } else {
      arena = rewriteGroups(header, encode, g, positions);
    }
    trace("arena");
    fillEntries(entries, mphf, g, positions);
    trace("entries");
    raw = null;
    return new CompactIndex(header, arena, null, new BytesIndex(seed(), mphf, entries));
  }

  // ---------------------------------------------------------------- the rewrite pass

  /**
   * The entries of the perfect hash, in hash order (the slots of a part are next to each other): entry of a
   * key = the position of its group, which is the position of the oldest row of its run in
   * {@code positions}.
   */
  private void fillEntries(long[] entries, Mphf mphf, Groups g, int[] positions) {
    long[] hashes = g.distinctValues;
    int[] rows = g.rows;
    for (int run = 0; run < g.distinct; run++) {
      long hash = hashes[run];
      EntryTable.set(entries, mphf.slot(hash), positions[rows[g.start(run)]], Hash64.fingerprint(hash));
    }
  }

  private int rowUnitWords(FormatHeader header, int rowLength) {
    return header.valueMode == FormatHeader.VALUE_VAR ? 1 + (int) Mem.words(rowLength) : header.fixedRowWords;
  }

  /** Writes the row read by {@link #parse} as a row unit of the final arena. */
  private void writeRow(FormatHeader header, RowTransform encode, long[] chunk, int index) {
    if (chunk == null) {
      // a row of no words has no place of its own (and maybe no chunk)
      return;
    }
    if (encode != null) {
      encode.apply(uChunk, uRow, chunk, index);
    } else if (header.valueMode == FormatHeader.VALUE_VAR) {
      chunk[index] = uRowLength;
      System.arraycopy(uChunk, uRow, chunk, index + 1, (int) Mem.words(uRowLength));
    } else {
      System.arraycopy(uChunk, uRow, chunk, index, header.fixedRowWords);
    }
  }

  /**
   * Unique keys whose units get another layout (a key word added or dropped, rows encoded): one pass in
   * arrival order, unit i of the old arena becomes unit i of the new one. A dry run first: a limit of the
   * final arena is reported before anything is released. {@code positions[i]} receives the new position of
   * row i.
   */
  private Arena rewriteInOrder(FormatHeader header, RowTransform encode, int[] positions)
      throws BuildFallbackException {
    RawArena dry = new RawArena(shift, options.maxArenaWords, 0, true, null);
    writeInOrder(dry, header, null, null);
    trace("dryRun");
    RawArena target = new RawArena(shift, options.maxArenaWords, 0, false, dry.usedPerChunk());
    writeInOrder(target, header, encode == null ? null : encode.resolve(), positions);
    return target.toArena();
  }

  private void writeInOrder(RawArena target, FormatHeader header, RowTransform encode, int[] positions)
      throws BuildFallbackException {
    boolean write = !target.isDry();
    boolean bytes = header.keyMode == FormatHeader.KEY_BYTES;
    boolean storedKey = header.keyMode == FormatHeader.KEY_LONG_MPHF && header.rowKey == null;
    boolean hasMeta = bytes && header.fixedKeyBytes < 0;
    Walk walk = new Walk();
    int released = 0;
    for (int i = 0; i < n; i++) {
      long from = walk.next();
      int keyWords = bytes ? (int) Mem.words(uKeyLength) : 0;
      int headWords = bytes ? (hasMeta ? 1 : 0) + keyWords : storedKey ? 1 : 0;
      int unitWords = headWords + (storeRows ? rowUnitWords(header, uRowLength) : 0);
      long position = target.place(unitWords);
      if (write) {
        positions[i] = (int) position;
        if (unitWords > 0) {
          long[] chunk = target.chunks[(int) (position >>> shift)];
          int index = (int) (position & mask);
          if (bytes) {
            if (hasMeta) {
              chunk[index++] = ((long) uKeyLength << 32) | 1;
            }
            if (keyWords > 0) {
              System.arraycopy(uChunk, uKey, chunk, index, keyWords);
            }
            index += keyWords;
          } else if (storedKey) {
            chunk[index++] = parsedKey();
          }
          if (storeRows && unitWords > headWords) {
            writeRow(header, encode, chunk, index);
          }
        }
        released = release(released, from);
      }
    }
  }

  /**
   * Set by {@link #writeGroups}: the words of the largest group of rows with a length word that does not fit
   * into one chunk of the target arena; 0 = every such group fits.
   */
  private long largestSplitGroup;

  /** Row length of the unit at {@code position} of the arrival-order arena, without touching the {@code u*} fields. */
  private int rowLength(long position) {
    long[] chunk = raw.chunks[(int) (position >>> shift)];
    int index = (int) (position & mask);
    if (!rawVar) {
      return row0Bytes;
    }
    if (longKeys) {
      return (int) chunk[index + (rawKey ? 1 : 0)];
    }
    int keyLength = rawMeta ? (int) (chunk[index++] >>> 32) : key0Bytes;
    return (int) chunk[index + (int) Mem.words(keyLength)];
  }

  /** Groups whose rows are fetched ahead of the group being written, see {@link #writeGroups}. */
  private static final int AHEAD = 64;
  /** Receives what the look-ahead reads, so that the reads are not optimised away. */
  private long touched;

  /**
   * The general rewrite: one group per run of {@code g}, in the order of each group's oldest row (so the
   * chunks of the arrival-order arena can be released behind the pass), the rows of a group newest first.
   * A dry run first: a limit of the final arena is reported before anything is released.
   * {@code positions} holds the old position of every row; the entry of the oldest row of every group
   * receives the position of the group.
   */
  private Arena rewriteGroups(FormatHeader header, RowTransform encode, Groups g, int[] positions)
      throws BuildFallbackException {
    int distinct = g.distinct;
    long[] oldest = Alloc.longs(distinct, Alloc.BUILD_BUFFER);
    for (int run = 0; run < distinct; run++) {
      oldest[run] = g.rows[g.start(run)];
    }
    // the runs ordered by their oldest row
    int[] order = RadixPairs.sortIndexed(oldest, distinct, options.threads).payload;
    oldest = null;
    trace("order");
    // Rows with a length word: every group lies in one chunk (the reader walks it without a chunk test), so
    // when one group is larger than a chunk the whole arena takes chunks large enough for it.
    int targetShift = shift;
    RawArena dry;
    while (true) {
      largestSplitGroup = 0;
      dry = new RawArena(targetShift, options.maxArenaWords, 0, true, null);
      writeGroups(dry, header, null, g, order, positions);
      if (largestSplitGroup == 0) {
        break;
      }
      int maxShift = Math.max(shift, options.maxGroupChunkShift);
      int needed = targetShift;
      while (needed <= maxShift && Arena.usableWords(needed) < largestSplitGroup) {
        needed++;
      }
      if (needed > maxShift) {
        throw new BuildFallbackException("groupTooLarge", "the rows of one key take " + (largestSplitGroup * 8)
            + " bytes, more than the largest arena chunk a relation may take, " + (Arena.usableWords(maxShift) * 8)
            + " bytes");
      }
      targetShift = needed;
    }
    trace("dryRun");
    RawArena target = new RawArena(targetShift, options.maxArenaWords, 0, false, dry.usedPerChunk());
    writeGroups(target, header, encode == null ? null : encode.resolve(), g, order, positions);
    return target.toArena();
  }

  private void writeGroups(RawArena target, FormatHeader header, RowTransform encode, Groups g, int[] order,
      int[] positions) throws BuildFallbackException {
    boolean write = !target.isDry();
    boolean bytes = header.keyMode == FormatHeader.KEY_BYTES;
    boolean storedKey = header.keyMode == FormatHeader.KEY_LONG_MPHF && header.rowKey == null;
    boolean hasMeta = bytes && (!header.unique || header.fixedKeyBytes < 0);
    boolean hasCount = !bytes && !header.unique;
    boolean lengthWords = storeRows && header.valueMode == FormatHeader.VALUE_VAR;
    int[] rows = g.rows;
    // The rows of a group lie anywhere in the old arena. A short loop reads the first word of every row of
    // the next AHEAD groups before they are handled: its cache misses overlap, where the long loop below
    // would take them one at a time. Not needed when a unit is not read at all (the dry run over units of
    // one size).
    boolean lookAhead = uniform() ? write && uniformWords(rawKey) > 0 : true;
    // the dry run over units of one size needs the sizes only
    boolean sized = !write && uniform();
    if (sized) {
      uKeyLength = longKeys ? 0 : key0Bytes;
      uRowLength = storeRows ? row0Bytes : 0;
    }
    int released = 0;
    for (int from = 0; from < g.distinct; from += AHEAD) {
      int to = Math.min(g.distinct, from + AHEAD);
      if (lookAhead) {
        long sum = 0;
        for (int k = from; k < to; k++) {
          int run = order[k];
          for (int r = g.start(run), end = g.end(run); r < end; r++) {
            long p = positions[rows[r]] & 0xFFFFFFFFL;
            sum += raw.chunks[(int) (p >>> shift)][(int) (p & mask)];
          }
        }
        touched = sum;
      }
      for (int k = from; k < to; k++) {
        int run = order[k];
        int start = g.start(run);
        int count = options.dedupe ? 1 : g.end(run) - start;
        // the rows of a run are in arrival order: the last one is the newest and is written first
        int first = start + count - 1;
        long oldestPosition = 0;
        if (!sized) {
          oldestPosition = positions[rows[start]] & 0xFFFFFFFFL;
          parse(positions[rows[first]] & 0xFFFFFFFFL);
        }
        int keyWords = bytes ? (int) Mem.words(uKeyLength) : 0;
        int headWords = bytes ? (hasMeta ? 1 : 0) + keyWords : (storedKey ? 1 : 0) + (hasCount ? 1 : 0);
        int unitWords = headWords + (storeRows ? rowUnitWords(header, uRowLength) : 0);
        if (lengthWords && count > 1) {
          // the group starts the next chunk when it does not fit into the rest of this one
          long groupWords = unitWords;
          for (int r = first - 1; r >= start; r--) {
            groupWords += 1 + Mem.words(rowLength(positions[rows[r]] & 0xFFFFFFFFL));
          }
          if (!target.startGroup(groupWords)) {
            largestSplitGroup = Math.max(largestSplitGroup, groupWords);
          }
        }
        long position = target.place(unitWords);
        if (write && unitWords > 0) {
          long[] chunk = target.chunks[(int) (position >>> target.shift)];
          int index = (int) (position & target.mask);
          if (bytes) {
            if (hasMeta) {
              chunk[index++] = ((long) uKeyLength << 32) | count;
            }
            if (keyWords > 0) {
              System.arraycopy(uChunk, uKey, chunk, index, keyWords);
            }
            index += keyWords;
          } else {
            if (storedKey) {
              chunk[index++] = parsedKey();
            }
            if (hasCount) {
              chunk[index++] = count;
            }
          }
          if (storeRows && unitWords > headWords) {
            writeRow(header, encode, chunk, index);
          }
        }
        if (storeRows) {
          for (int r = first - 1; r >= start; r--) {
            if (!sized) {
              parse(positions[rows[r]] & 0xFFFFFFFFL);
            }
            int rowWords = rowUnitWords(header, uRowLength);
            long rowPosition = target.place(rowWords);
            if (write && rowWords > 0) {
              writeRow(header, encode, target.chunks[(int) (rowPosition >>> target.shift)],
                  (int) (rowPosition & target.mask));
            }
          }
        }
        if (write) {
          // every row of this group is copied; the position of the group replaces that of its oldest row
          positions[rows[start]] = (int) position;
          released = release(released, oldestPosition);
        }
      }
    }
  }

  // ---------------------------------------------------------------- long keys without rows

  /**
   * Key-only and null-aware relations with long keys: nothing was stored per row. The keys are sorted in
   * place and the arena (a key word and / or a row count per distinct key) is laid out from them.
   */
  private CompactIndex buildLongKeysOnly() throws BuildFallbackException {
    if (!sorted) {
      GroupSorter.sort(keys, null, n);
      sorted = true;
    }
    int distinct = GroupSorter.countRuns(keys, n);
    boolean unique = options.dedupe || distinct == n;
    long range = maxKey - minKey;
    setDenseStride(distinct == 0 || range < 0 || !(options.allowDense || options.forceDense) ? 1 : keyStride(range));
    long lastSlot = distinct == 0 ? -1 : range < 0 ? range : range / denseStride;
    boolean dense = options.forceDense
        ? distinct == 0 || (lastSlot >= 0 && lastSlot < LongIndex.MAX_DENSE_SLOTS)
        : options.allowDense && (distinct == 0 || LongIndex.chooseDense(0, lastSlot, distinct, options.denseMinDensity)
            // key-only and null-aware: the perfect hash stores the key word, the dense table nothing
            || (lastSlot >= 0 && LongIndex.denseWithinGrowth(lastSlot + 1, distinct, 0, 8L * distinct,
                options.denseMaxGrowth)));

    Mphf mphf = null;
    if (!dense) {
      long[] hashes = Alloc.longs(distinct, Alloc.BUILD_BUFFER);
      for (seedsUsed = 1; ; seedsUsed++) {
        int d = 0;
        for (int i = 0; i < n; i++) {
          if (i == 0 || keys[i] != keys[i - 1]) {
            hashes[d++] = hashLong(keys[i]);
          }
        }
        mphf = MphfBuilder.build(hashes, distinct, options.lambda, options.alpha, options.threads);
        if (mphf != null) {
          break;
        }
        if (seedsUsed >= options.maxSeeds) {
          throw noPerfectHash();
        }
        seedIndex++;
      }
    } else {
      seedsUsed = 1;
    }
    long min = distinct == 0 ? 0 : minKey;
    long max = distinct == 0 ? -1 : maxKey;
    long stride = dense && distinct > 0 ? denseStride : 1;
    FormatHeader header = new FormatHeader(dense ? FormatHeader.KEY_LONG_DENSE : FormatHeader.KEY_LONG_MPHF,
        FormatHeader.VALUE_NONE, unique, 0, -1, distinct, options.dedupe ? distinct : n, seed(),
        dense ? min : 0, dense ? max : -1, stride, null);

    long directSlots = lastSlot + 1;
    boolean bitmapSmaller = distinct == directSlots
        // LongIndex.sizeInBytes: the bitmap array against the table array; only tiny ranges lose
        || 16 + 8 * ((directSlots + 63) >>> 6) <= 4 * directSlots;
    if (dense && unique && distinct > 0 && stride == 1
        && ((options.denseDirect && bitmapSmaller) || options.forceDenseDirect)) {
      // a presence bitmap (1 bit per slot) instead of the table (32 bits per slot); nothing when the keys fill
      // the range
      long slots = directSlots;
      boolean presence = distinct < slots;
      long[] present = presence ? Alloc.longs((int) ((slots + 63) >>> 6), Alloc.PRESENCE_BITMAP) : null;
      if (present != null) {
        for (int i = 0; i < n; i++) {
          long slot = keys[i] - minKey;
          present[(int) (slot >>> 6)] |= 1L << slot;
        }
      }
      long[] chunk = Alloc.longs(1, Alloc.ARENA_CHUNK);
      chunk[0] = Arena.HEADER_WORD;
      FormatHeader direct = new FormatHeader(FormatHeader.KEY_LONG_DENSE, FormatHeader.VALUE_NONE, true, 0, -1,
          distinct, options.dedupe ? distinct : n, seed(), min, max, 1, null, true, presence);
      return new CompactIndex(direct, new Arena(new long[][] {chunk}, options.chunkShift),
          LongIndex.direct(min, max, present, 0, options.chunkShift), null);
    }
    Arena.Placer placer = new Arena.Placer(options.chunkShift, options.maxArenaWords);
    layoutKeysOnly(header, placer, null, null, null, null);
    Arena arena = placer.allocate();
    int[] table = dense ? Alloc.ints(distinct == 0 ? 0 : (int) (lastSlot + 1), Alloc.DENSE_TABLE) : null;
    long[] entries = dense ? null : EntryTable.allocate(mphf.numSlots());
    placer.reset();
    layoutKeysOnly(header, placer, arena, table, mphf, entries);
    LongIndex index = dense ? LongIndex.dense(min, max, stride, table)
        : LongIndex.mphf(seed(), mphf, entries, arena, new ArenaLayout(header));
    return new CompactIndex(header, arena, index, null);
  }

  /** One pass over the sorted keys; with {@code arena == null} it only sizes the chunks. */
  private void layoutKeysOnly(FormatHeader header, Arena.Placer placer, Arena arena, int[] table, Mphf mphf,
      long[] entries) throws BuildFallbackException {
    boolean dense = header.keyMode == FormatHeader.KEY_LONG_DENSE;
    int headWords = (dense ? 0 : 1) + (header.unique ? 0 : 1);
    long position = placer.place(1);
    if (arena != null) {
      put(arena, position, Arena.HEADER_WORD);
    }
    int i = 0;
    while (i < n) {
      long key = keys[i];
      int end = i + 1;
      while (end < n && keys[end] == key) {
        end++;
      }
      int count = options.dedupe ? 1 : end - i;
      position = placer.place(headWords);
      if (arena != null) {
        long p = position;
        if (!dense) {
          put(arena, p++, key);
        }
        if (!header.unique) {
          put(arena, p++, count);
        }
        if (dense) {
          table[(int) slot(key)] = (int) position;
        } else {
          long hash = hashLong(key);
          EntryTable.set(entries, mphf.slot(hash), position, Hash64.fingerprint(hash));
        }
      }
      i = end;
    }
  }

  private static void put(Arena arena, long position, long value) {
    arena.chunks()[(int) (position >>> arena.shift())][(int) (position & ((1L << arena.shift()) - 1))] = value;
  }

  // ---------------------------------------------------------------- replay

  /**
   * The appended records in arrival order (not for long keys without values, see {@link #stagedLongKey}).
   * Valid before {@link #build} and after a {@link #build} that threw.
   */
  public Replay replay() {
    return new Replay();
  }

  public final class Replay {
    private final Walk walk = raw == null ? null : new Walk();
    private int done;
    private long overflowAddress = -2;
    private Object base;
    private long keyOffset;
    private int keyLength;
    private long rowOffset;
    private int rowLength;

    private Replay() {
      if (!hasRaw) {
        throw new IllegalStateException("no records are kept for long keys without values");
      }
    }

    /** Moves to the next record; false at the end. */
    public boolean next() {
      if (done < rawCount) {
        walk.next();
        done++;
        base = uChunk;
        keyOffset = Mem.LONG_ARRAY_OFFSET + 8L * uKey;
        keyLength = uKeyLength;
        rowOffset = Mem.LONG_ARRAY_OFFSET + 8L * uRow;
        rowLength = uRowLength;
        return true;
      }
      if (overflow == null) {
        return false;
      }
      overflowAddress = overflowAddress == -2 ? overflow.first() : overflow.next(overflowAddress);
      if (overflowAddress < 0) {
        return false;
      }
      base = overflow.base(overflowAddress);
      keyOffset = overflow.keyOffset(overflowAddress);
      keyLength = overflow.keyLength(overflowAddress);
      rowOffset = overflow.rowOffset(overflowAddress);
      rowLength = overflow.rowLength(overflowAddress);
      return true;
    }

    /** The array holding the current record; the offsets are relative to it. */
    public Object base() {
      return base;
    }

    public long keyOffset() {
      return keyOffset;
    }

    public int keyLength() {
      return keyLength;
    }

    public long rowOffset() {
      return rowOffset;
    }

    public int rowLength() {
      return rowLength;
    }
  }
}
