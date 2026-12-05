/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package org.apache.spark.sql.execution.joins

import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, Executors, ThreadFactory, TimeUnit}

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeAndComment, CodeGenerator, GeneratedClass}
import org.apache.spark.sql.enzyme.OutcomeCounters

import io.github.revhaus.enzyme.core.RowTransform

/**
 * The common row of [[V2Stats]] (no null, no variable-length key column) in generated code: straight-line
 * statistics for one [[V2Plan]]. The minimum and maximum of every
 * frame-of-reference column live in fields of the generated class while the rows arrive; [[load]] seeds them
 * from the interpreted statistics when the generated code takes over, [[store]] merges them back.
 */
abstract class V2StatsObserver {
  /**
   * @param keyBase,keySlots the key row (bytes relations): its base object and the offset of its first slot
   * @return false when the row is not a common row: the caller handles it
   */
  def observe(base: AnyRef, off: Long, size: Int, key: Long, keyBase: AnyRef, keySlots: Long): Boolean

  def load(min: Array[Long], max: Array[Long]): Unit

  /** Merges the minimum and maximum seen by this observer into the arrays. */
  def store(min: Array[Long], max: Array[Long]): Unit

  /** A common row that would not decode to its own bytes was seen. */
  def bad: Boolean

  /** The largest variable-length part (key columns behind the slots) of the rows observed. */
  def maxVar: Int
}

/** The base class of the generated encoders: a [[RowTransform]] that is its own final form. */
abstract class V2GeneratedEncoder extends RowTransform {
  final override def resolve(): RowTransform = this
}

/** When the build generates its statistics and encoding code. */
private[joins] final case class V2BuildCodegenSettings(enabled: Boolean, minRows: Long) {
  def off: Boolean = !enabled || minRows < 0
}

private[joins] object V2BuildCodegenSettings {
  val Off: V2BuildCodegenSettings = V2BuildCodegenSettings(enabled = false, minRows = -1)
}

/**
 * Generated statistics ([[V2StatsObserver]]) and encoders ([[RowTransform]]) of the v2 build, the build-side
 * counterpart of [[V2Decoders]]: one class per plan (statistics) or format signature (encoder), compiled by
 * Spark's `CodeGenerator` and cached per JVM.
 *
 * The compile runs on a background thread, so the build does not wait for it: the statistics switch to the
 * generated observer at the first check after it is ready, and the encoder is used when it is ready by the
 * time the records are written (after the sort and the perfect hash); otherwise the interpreted code does the
 * work, which writes the same bytes. A build starts a compile only from `minRows` rows on (cached classes are
 * used from the first row): below that the compile would cost more CPU than it saves.
 */
private[joins] object V2BuildCodegen extends Logging {
  private val MaxCached = 512
  private val classes = new ConcurrentHashMap[String, CompletableFuture[GeneratedClass]]()
  private val P = "org.apache.spark.unsafe.Platform"

  /**
   * Counts for tests and logs: `generated` (compiled), `cached`, `failed`, `late` (not ready when needed),
   * `observer` / `encoder` (the generated code did the work of a build).
   */
  val stats = new OutcomeCounters

  /** Tests only: every compile is waited for, so the generated code is always used. */
  @volatile private[joins] var synchronous = false
  /** Tests only: the generated source is replaced by text that does not compile. */
  @volatile private[joins] var breakCodegenForTests = false

  private lazy val compiler = Executors.newSingleThreadExecutor(new ThreadFactory {
    override def newThread(r: Runnable): Thread = {
      val t = new Thread(r, "enzyme-v2-build-codegen")
      t.setDaemon(true)
      t
    }
  })

  /** Tests only: drops the cached classes. */
  private[joins] def clearCache(): Unit = classes.clear()

  /**
   * The class of `signature`: cached (a completed or running compile), or a compile started now when
   * `start` holds; null when not cached and not started.
   */
  private def lookup(signature: String, start: Boolean, source: => String): CompletableFuture[GeneratedClass] = {
    val cached = classes.get(signature)
    if (cached != null) {
      stats.count("cached")
      return cached
    }
    if (!start) return null
    if (classes.size() >= MaxCached) classes.clear()
    val future = new CompletableFuture[GeneratedClass]()
    val previous = classes.putIfAbsent(signature, future)
    if (previous != null) {
      stats.count("cached")
      return previous
    }
    val code = try {
      if (breakCodegenForTests) "this is not Java" else source
    } catch {
      case NonFatal(e) => future.completeExceptionally(e); null
    }
    if (code != null) {
      val loader = Thread.currentThread().getContextClassLoader
      val task: Runnable = () => {
        val thread = Thread.currentThread()
        val before = thread.getContextClassLoader
        thread.setContextClassLoader(loader)
        try {
          val (compiled, _) = CodeGenerator.compile(new CodeAndComment(code, Map.empty))
          stats.count("generated")
          future.complete(compiled)
        } catch {
          case NonFatal(e) =>
            stats.count("failed")
            logWarning(s"enzyme broadcast: the generated v2 build code could not be compiled; the build uses " +
              s"the interpreted code (${signature.take(200)})", e)
            future.completeExceptionally(e)
        } finally {
          thread.setContextClassLoader(before)
        }
      }
      if (synchronous) task.run() else compiler.execute(task)
    }
    future
  }

  /** The class if its compile has finished well, else null. */
  private[joins] def ready(future: CompletableFuture[GeneratedClass]): GeneratedClass = {
    if (future == null) return null
    if (synchronous && !future.isDone) future.get(1, TimeUnit.MINUTES)
    if (future.isDone && !future.isCompletedExceptionally) future.getNow(null) else null
  }

  // ---------------------------------------------------------------- statistics

  def statsSignature(plan: V2Plan): String = {
    val s = new StringBuilder(s"v2stats;${plan.kinds.length};${plan.keyBitsetBytes}")
    plan.kinds.indices.foreach(f => s.append(';').append(plan.kinds(f)).append(',').append(plan.a(f)).append(',')
      .append(plan.b(f)))
    s.toString
  }

  /** The compile of the observer of `plan`: cached, or started now when `start`; null otherwise. */
  def statsClass(plan: V2Plan, start: Boolean): CompletableFuture[GeneratedClass] =
    lookup(statsSignature(plan), start, statsSource(plan))

  def newObserver(clazz: GeneratedClass): V2StatsObserver =
    clazz.generate(Array.empty[Any]).asInstanceOf[V2StatsObserver]

  private def mask(bits: Int): Long = if (bits >= 64) -1L else (1L << bits) - 1

  private def hex(v: Long): String = "0x" + java.lang.Long.toHexString(v) + "L"

  /** The Java source of the statistics observer of a plan. */
  def statsSource(plan: V2Plan): String = {
    val n = plan.kinds.length
    val bitsetBytes = org.apache.spark.sql.catalyst.expressions.UnsafeRow.calculateBitSetWidthInBytes(n)
    val fixedBytes = bitsetBytes + 8 * n
    val forFields = (0 until n).filter(plan.kinds(_) == V2Kind.For)

    def column(f: Int): String = {
      val slot = s"$P.getLong(base, off + ${bitsetBytes + 8L * f}L)"
      val b = plan.b(f)
      plan.kinds(f).toInt match {
        case V2Kind.For if b >= 64 =>
          s"""    { long v = $slot; if (v < min$f) min$f = v; if (v > max$f) max$f = v; }
             |""".stripMargin
        case V2Kind.For =>
          val sh = 64 - b
          s"""    { long s = $slot; long v = (s << $sh) >> $sh; bad |= (v & ${hex(mask(b))}) ^ s;
             |      if (v < min$f) min$f = v; if (v > max$f) max$f = v; }
             |""".stripMargin
        case V2Kind.Raw4 => s"    bad |= $slot >>> 32;\n"
        case V2Kind.Raw8 => ""
        case V2Kind.KeyLong =>
          val m = if (b >= 64) "" else s" & ${hex(mask(b))}"
          s"    bad |= $slot ^ ((key >>> ${plan.a(f)})$m);\n"
        case V2Kind.KeyFixed =>
          s"    bad |= $slot ^ $P.getLong(keyBase, keySlots + ${8L * plan.a(f)}L);\n"
        case V2Kind.KeyVar =>
          // the bytes of the key column, behind the slots in column order, padded with zeros to 8 bytes; a row
          // that does not hold them is not canonical, and its remaining columns are not read
          s"""    {
             |      long kw = $P.getLong(keyBase, keySlots + ${8L * plan.a(f)}L);
             |      int len = (int) kw;
             |      int pad = (len + 7) & ~7;
             |      boolean ok = $slot == (((long) cur << 32) | (long) len) && cur + pad <= size;
             |      ok = ok && org.apache.spark.unsafe.array.ByteArrayMethods.arrayEquals(keyBase,
             |          keySlots - ${plan.keyBitsetBytes}L + (kw >>> 32), base, off + cur, len);
             |      ok = ok && (pad == len || ($P.getLong(base, off + cur + pad - 8) >>> (8 * (len - pad + 8))) == 0L);
             |      if (!ok) {
             |        stop = true;
             |        return 1L;
             |      }
             |      cur += pad;
             |    }
             |""".stripMargin
      }
    }

    // one method per 64 columns: methods stay small enough for the JIT
    val groups = (0 until n).grouped(64).toSeq
    val hasVar = plan.kinds.contains(V2Kind.KeyVar.toByte)
    val args = "Object base, long off, int size, long key, Object keyBase, long keySlots"
    val parts = groups.zipWithIndex.map { case (g, i) =>
      s"""  private long part$i($args) {
         |    long bad = 0L;
         |${g.map(column).mkString}    return bad;
         |  }
         |""".stripMargin
    }.mkString
    val nullCheck = (0 until bitsetBytes / 8).map(w => s"$P.getLong(base, off + ${8L * w}L)").mkString(" | ")
    val calls = groups.indices.map { i =>
      s"    b |= part$i(base, off, size, key, keyBase, keySlots);\n" +
        (if (hasVar) "    if (stop) { stop = false; badBits |= 1L; return true; }\n" else "")
    }.mkString
    val fields = forFields.map(f => s"  private long min$f = Long.MAX_VALUE;\n  private long max$f = Long.MIN_VALUE;\n")
      .mkString
    val load = forFields.map(f => s"    min$f = min[$f]; max$f = max[$f];\n").mkString
    val store = forFields.map(f =>
      s"    if (min$f < min[$f]) min[$f] = min$f;\n    if (max$f > max[$f]) max[$f] = max$f;\n").mkString
    s"""public java.lang.Object generate(Object[] references) {
       |  return new GeneratedV2Stats();
       |}
       |
       |/* ${statsSignature(plan)} */
       |final class GeneratedV2Stats extends org.apache.spark.sql.execution.joins.V2StatsObserver {
       |$fields  private long badBits = 0L;
       |  private int cur;
       |  private boolean stop;
       |  private int maxVarSeen;
       |
       |$parts
       |  public boolean observe(Object base, long off, int size, long key, Object keyBase, long keySlots) {
       |    if (size ${if (hasVar) "<" else "!="} $fixedBytes) return false;
       |    if ((${if (nullCheck.isEmpty) "0L" else nullCheck}) != 0L) return false;
       |    long b = 0L;
       |    cur = $fixedBytes;
       |$calls    if (cur != size) b |= 1L;
       |    if (cur - $fixedBytes > maxVarSeen) maxVarSeen = cur - $fixedBytes;
       |    badBits |= b;
       |    return true;
       |  }
       |
       |  public int maxVar() {
       |    return maxVarSeen;
       |  }
       |
       |  public void load(long[] min, long[] max) {
       |$load  }
       |
       |  public void store(long[] min, long[] max) {
       |$store  }
       |
       |  public boolean bad() {
       |    return badBits != 0L;
       |  }
       |}
       |""".stripMargin
  }

  // ---------------------------------------------------------------- encoder

  /**
   * The encoder of a format for a build of `rows` rows: the generated one when its class is cached, or will
   * be when the records are written (a compile is started from `minRows` rows on), else the interpreted one.
   */
  def encoder(format: V2Format, settings: V2BuildCodegenSettings, rows: Long): RowTransform = {
    val interpreted = new V2Encoder(format)
    if (settings.off) return interpreted
    val future = lookup("v2enc;" + format.signatureText, rows >= settings.minRows, encoderSource(format))
    if (future == null) interpreted else new PendingV2Encoder(format, interpreted, future)
  }

  def newEncoder(clazz: GeneratedClass, format: V2Format): RowTransform =
    clazz.generate(Array[Any](format.base.clone())).asInstanceOf[RowTransform]

  /** The Java source of the encoder of a format: one statement per stored column, record words in locals. */
  def encoderSource(format: V2Format): String = {
    val n = format.numFields
    val bitsetWords = format.bitsetBytes >>> 3
    val words = format.recordWords
    val stored = (0 until n).filter(format.stored)
    def width(f: Int): Int = format.kinds(f).toInt match {
      case V2Kind.For => format.a(f)
      case V2Kind.Raw4 => 4
      case _ => 8
    }
    val nullWords = stored.filter(format.nullBit(_) >= 0).map(_ >> 6).distinct

    def column(f: Int): String = {
      val w = width(f)
      val bit = format.nullBit(f)
      if (w == 0 && bit < 0) return ""
      val slot = s"src[si + ${bitsetWords + f}]"
      val value = format.kinds(f).toInt match {
        case V2Kind.For =>
          val b = format.b(f)
          val signed = if (b >= 64) "s" else s"((s << ${64 - b}) >> ${64 - b})"
          val m = if (w >= 8) "" else s" & ${hex(mask(8 * w))}"
          s"(($signed - b$f)$m)"
        case V2Kind.Raw4 => s"(s & ${hex(mask(32))})"
        case _ => "s"
      }
      val sb = new StringBuilder("    {\n")
      if (w > 0) sb.append(s"      long s = $slot;\n      long d = $value;\n")
      if (bit >= 0) {
        sb.append(s"      long z = (n${f >> 6} >>> ${f & 63}) & 1L;\n")
        sb.append(s"      r${bit >> 6} |= z << ${bit & 63};\n")
        if (w > 0) sb.append("      d &= z - 1L;\n")
      }
      if (w > 0) {
        val o = format.offset(f)
        val word = o >> 3
        val at = (o & 7) << 3
        sb.append(s"      r$word |= ${if (at == 0) "d" else s"d << $at"};\n")
        if (at + 8 * w > 64) sb.append(s"      r${word + 1} |= d >>> ${64 - at};\n")
      }
      sb.append("    }\n").toString
    }

    // one method per 64 stored columns, each returning nothing: the record words are fields of a scratch
    // array then; for up to 64 stored columns everything stays in locals
    val single = stored.length <= 64
    val fields = stored.filter(f => format.kinds(f) == V2Kind.For && format.a(f) > 0)
      .map(f => s"  private final long b$f;\n").mkString
    val init = stored.filter(f => format.kinds(f) == V2Kind.For && format.a(f) > 0)
      .map(f => s"    this.b$f = base[$f];\n").mkString
    val locals = (0 until words).map(i => s"    long r$i = 0L;\n").mkString
    val nulls = nullWords.map(w => s"    final long n$w = src[si + $w];\n").mkString
    val stores = (0 until words).map(i => s"    dst[di + $i] = r$i;\n").mkString
    val body =
      if (single) {
        s"""  public void apply(long[] src, int si, long[] dst, int di) {
           |$locals$nulls${stored.map(column).mkString}$stores  }
           |""".stripMargin
      } else {
        // wide records: the words accumulate in the destination (zeroed before), one method per 64 columns
        def part(g: Seq[Int], i: Int): String = {
          val used = g.flatMap { f =>
            val o = format.offset(f)
            val bit = format.nullBit(f)
            (if (width(f) > 0) Seq(o >> 3, ((o & 7) * 8 + 8 * width(f) - 1) / 64 + (o >> 3)) else Nil) ++
              (if (bit >= 0) Seq(bit >> 6) else Nil)
          }.distinct.sorted
          val nw = g.filter(format.nullBit(_) >= 0).map(_ >> 6).distinct
          s"""  private void part$i(long[] src, int si, long[] dst, int di) {
             |${used.map(u => s"    long r$u = 0L;\n").mkString}${nw.map(w => s"    final long n$w = src[si + $w];\n").mkString}${g.map(column).mkString}${used.map(u => s"    dst[di + $u] |= r$u;\n").mkString}  }
             |""".stripMargin
        }
        val groups = stored.grouped(64).toSeq
        groups.zipWithIndex.map { case (g, i) => part(g, i) }.mkString +
          s"""  public void apply(long[] src, int si, long[] dst, int di) {
             |${groups.indices.map(i => s"    part$i(src, si, dst, di);\n").mkString}  }
             |""".stripMargin
      }
    s"""public java.lang.Object generate(Object[] references) {
       |  return new GeneratedV2Encoder((long[]) references[0]);
       |}
       |
       |/* v2enc;${format.signatureText} */
       |final class GeneratedV2Encoder extends org.apache.spark.sql.execution.joins.V2GeneratedEncoder {
       |$fields
       |  public GeneratedV2Encoder(long[] base) {
       |$init  }
       |
       |  public int rowBytes() {
       |    return ${if (format.hasVar) -1 else format.fixedBytes};
       |  }
       |
       |  public int words() {
       |    return $words;
       |  }
       |
       |$body}
       |""".stripMargin
  }
}

/**
 * The encoder of a build whose generated encoder may still be compiling: the interpreted one until the core
 * asks for the encoder of the pass that writes the records ([[RowTransform.resolve]]).
 */
private[joins] final class PendingV2Encoder(
    format: V2Format,
    interpreted: V2Encoder,
    val future: CompletableFuture[GeneratedClass]) extends RowTransform with Logging {

  override def rowBytes(): Int = interpreted.rowBytes()

  override def words(): Int = interpreted.words()

  override def apply(src: Array[Long], srcIndex: Int, dst: Array[Long], dstIndex: Int): Unit =
    interpreted.apply(src, srcIndex, dst, dstIndex)

  override def resolve(): RowTransform = {
    val clazz = try V2BuildCodegen.ready(future) catch { case NonFatal(_) => null }
    if (clazz == null) {
      if (!future.isDone) V2BuildCodegen.stats.count("late")
      interpreted
    } else {
      try {
        val generated = V2BuildCodegen.newEncoder(clazz, format)
        V2BuildCodegen.stats.count("encoder")
        generated
      } catch {
        case NonFatal(e) =>
          logWarning("enzyme broadcast: the generated v2 encoder could not be instantiated; using the " +
            "interpreted one", e)
          interpreted
      }
    }
  }
}
