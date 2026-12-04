/*
 * Copyright (c) 2026, NVIDIA CORPORATION.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.nvidia.spark.rapids;

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;

import ai.rapids.cudf.HostMemoryBuffer;
import com.nvidia.spark.rapids.jni.kudo.OpenByteArrayOutputStream;
import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Factory;
import net.jpountz.xxhash.XXHash32;
import net.jpountz.xxhash.XXHashFactory;

/**
 * Zero-copy Kudo output streams extending OpenByteArrayOutputStream(0) so KudoSerializer's
 * OpenByteArrayOutputStreamWriter dispatches HostMemoryBuffer slices directly without
 * DataOutputStreamWriter(1 KiB) or BufferedOutputStream(8 KiB) heap bounces.
 */
public final class DirectKudoOutputStreams {
  private DirectKudoOutputStreams() {}

  private static final LZ4Compressor FAST_LZ4 = LZ4Factory.fastestInstance().fastCompressor();
  private static final XXHash32 FAST_XXHASH32 = XXHashFactory.fastestInstance().hash32();

  private static RuntimeException propagate(Throwable t) {
    if (t instanceof RuntimeException) {
      throw (RuntimeException) t;
    }
    if (t instanceof Error) {
      throw (Error) t;
    }
    throw new RuntimeException(t);
  }

  /**
   * Reflective MethodHandle bridge for zstd-jni 1.5.5+ streaming direct ByteBuffer API
   * (EndDirective + ZstdCompressCtx.compressDirectByteBufferStream). Older Spark versions
   * such as Spark 3.3.x ship zstd-jni 1.5.2-1 without these symbols and safely fall back.
   */
  private static final class ZstdApi {
    static final boolean SUPPORTED;
    static final Object DIRECTIVE_CONTINUE;
    static final Object DIRECTIVE_END;
    private static final MethodHandle NEW_CTX;
    private static final MethodHandle RESET;
    private static final MethodHandle SET_LEVEL;
    private static final MethodHandle COMPRESS_STREAM;

    static {
      boolean ok = false;
      Object cont = null;
      Object end = null;
      MethodHandle newCtx = null;
      MethodHandle reset = null;
      MethodHandle setLevel = null;
      MethodHandle compressStream = null;
      try {
        Class<?> ctxClass = Class.forName("com.github.luben.zstd.ZstdCompressCtx");
        Class<?> directiveClass = Class.forName("com.github.luben.zstd.EndDirective");
        cont = directiveClass.getField("CONTINUE").get(null);
        end = directiveClass.getField("END").get(null);
        MethodHandles.Lookup lookup = MethodHandles.publicLookup();
        newCtx = lookup.findConstructor(ctxClass, MethodType.methodType(void.class))
            .asType(MethodType.methodType(AutoCloseable.class));
        reset = lookup.findVirtual(ctxClass, "reset", MethodType.methodType(void.class))
            .asType(MethodType.methodType(void.class, AutoCloseable.class));
        setLevel = lookup.findVirtual(ctxClass, "setLevel",
                MethodType.methodType(ctxClass, int.class))
            .asType(MethodType.methodType(void.class, AutoCloseable.class, int.class));
        compressStream = lookup.findVirtual(ctxClass, "compressDirectByteBufferStream",
                MethodType.methodType(boolean.class, ByteBuffer.class, ByteBuffer.class,
                    directiveClass))
            .asType(MethodType.methodType(boolean.class, AutoCloseable.class, ByteBuffer.class,
                ByteBuffer.class, Object.class));
        ok = true;
      } catch (Throwable ignored) {
        ok = false;
      }
      SUPPORTED = ok;
      DIRECTIVE_CONTINUE = cont;
      DIRECTIVE_END = end;
      NEW_CTX = newCtx;
      RESET = reset;
      SET_LEVEL = setLevel;
      COMPRESS_STREAM = compressStream;
    }

    static AutoCloseable createCtx() {
      try {
        return (AutoCloseable) NEW_CTX.invokeExact();
      } catch (Throwable t) {
        throw propagate(t);
      }
    }

    static void reset(AutoCloseable ctx) {
      try {
        RESET.invokeExact(ctx);
      } catch (Throwable t) {
        throw propagate(t);
      }
    }

    static void setLevel(AutoCloseable ctx, int level) {
      try {
        SET_LEVEL.invokeExact(ctx, level);
      } catch (Throwable t) {
        throw propagate(t);
      }
    }

    static boolean compressStream(
        AutoCloseable ctx, ByteBuffer dst, ByteBuffer src, Object directive) {
      try {
        return (boolean) COMPRESS_STREAM.invokeExact(ctx, dst, src, directive);
      } catch (Throwable t) {
        throw propagate(t);
      }
    }
  }

  public static boolean isZstdDirectSupported() {
    return ZstdApi.SUPPORTED;
  }

  private static int lz4CompressionLevel(int blockSize) {
    if (blockSize < 64 || blockSize > (1 << 25)) {
      throw new IllegalArgumentException("Invalid LZ4 blockSize: " + blockSize);
    }
    int bits = 32 - Integer.numberOfLeadingZeros(blockSize - 1);
    return Math.max(0, bits - 10);
  }

  static final class Lz4Scratch {
    final int blockSize;
    final ByteBuffer staging;
    final ByteBuffer fallbackDst;

    Lz4Scratch(int blockSize) {
      this.blockSize = blockSize;
      this.staging = ByteBuffer.allocateDirect(blockSize);
      this.fallbackDst = ByteBuffer.allocateDirect(
          SegmentedHostOutputStream.LZ4_HEADER_LENGTH + FAST_LZ4.maxCompressedLength(blockSize));
    }
  }

  static final class ZstdScratch implements AutoCloseable {
    final ByteBuffer staging;
    final ByteBuffer heapOut;
    final AutoCloseable ctx;
    private boolean closed;

    ZstdScratch() {
      // Allocate direct staging buffers before native ZSTD_CCtx so OOM cannot leak ctx.
      this.staging = ByteBuffer.allocateDirect(16 * 1024);
      this.heapOut = ByteBuffer.allocateDirect(16 * 1024);
      this.ctx = ZstdApi.createCtx();
    }

    @Override
    public void close() {
      if (!closed) {
        closed = true;
        try {
          ctx.close();
        } catch (Exception e) {
          throw propagate(e);
        }
      }
    }
  }

  private static void checkByteRange(byte[] b, int off, int len) {
    Objects.requireNonNull(b, "b");
    if (off < 0 || len < 0 || off > b.length - len) {
      throw new IndexOutOfBoundsException();
    }
  }

  private static void checkHostRange(HostMemoryBuffer srcBuf, long offset, int length) {
    Objects.requireNonNull(srcBuf, "srcBuf");
    if (offset < 0 || length < 0 || offset > srcBuf.getLength() - length) {
      throw new IndexOutOfBoundsException();
    }
  }

  /**
   * Task-scoped reusable scratch pool for LZ4 staging buffers and native ZstdCompressCtx
   * contexts. Ensures native ZSTD_CCtx contexts are explicitly closed when the owning shuffle
   * write finishes instead of leaking in static ThreadLocals.
   */
  public static final class ScratchPool implements AutoCloseable {
    private final ConcurrentLinkedQueue<Lz4Scratch> lz4Idle = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<ZstdScratch> zstdIdle = new ConcurrentLinkedQueue<>();
    private volatile boolean closed;

    Lz4Scratch checkoutLz4(int blockSize) {
      if (!closed) {
        Lz4Scratch s = lz4Idle.poll();
        while (s != null) {
          if (s.blockSize == blockSize) {
            return s;
          }
          s = lz4Idle.poll();
        }
      }
      return new Lz4Scratch(blockSize);
    }

    void checkinLz4(Lz4Scratch scratch) {
      if (scratch == null || closed) {
        return;
      }
      lz4Idle.offer(scratch);
      if (closed) {
        lz4Idle.clear();
      }
    }

    ZstdScratch checkoutZstd() {
      if (!closed) {
        ZstdScratch s = zstdIdle.poll();
        if (s != null) {
          return s;
        }
      }
      return new ZstdScratch();
    }

    void checkinZstd(ZstdScratch scratch) {
      if (scratch == null) {
        return;
      }
      if (closed) {
        scratch.close();
        return;
      }
      zstdIdle.offer(scratch);
      if (closed) {
        drainZstd();
      }
    }

    private void drainZstd() {
      Throwable failure = null;
      ZstdScratch s;
      while ((s = zstdIdle.poll()) != null) {
        try {
          s.close();
        } catch (RuntimeException | Error e) {
          if (failure == null) {
            failure = e;
          } else if (failure != e) {
            failure.addSuppressed(e);
          }
        }
      }
      if (failure != null) {
        throw propagate(failure);
      }
    }

    @Override
    public void close() {
      closed = true;
      lz4Idle.clear();
      drainZstd();
    }
  }

  /** Uncompressed zero-copy direct native-to-native Kudo writer. */
  public static final class Uncompressed extends OpenByteArrayOutputStream {
    private final SegmentedHostOutputStream target;
    private boolean closed;

    public Uncompressed(SegmentedHostOutputStream target) {
      super(0);
      this.target = target;
    }

    @Override
    public void reserve(int capacity) {}

    @Override
    public void write(int b) {
      if (closed) {
        throw new IllegalStateException("Stream is closed");
      }
      target.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      if (closed) {
        throw new IllegalStateException("Stream is closed");
      }
      target.write(b, off, len);
    }

    @Override
    public void write(HostMemoryBuffer srcBuf, long offset, int length) {
      if (closed) {
        throw new IllegalStateException("Stream is closed");
      }
      checkHostRange(srcBuf, offset, length);
      if (length > 0) {
        target.writeFromHostBuffer(srcBuf, offset, length);
      }
    }

    @Override
    public void flush() {}

    @Override
    public void close() {
      closed = true;
    }
  }

  /** Direct LZ4Block Kudo writer bit-compatible with Spark's LZ4BlockInputStream. */
  public static final class Lz4 extends OpenByteArrayOutputStream {
    private final SegmentedHostOutputStream target;
    private final int blockSize;
    private final int compressionLevel;
    private final ScratchPool pool;
    private Lz4Scratch scratch;
    private int staged;
    private boolean finished;
    private boolean failed;

    public Lz4(SegmentedHostOutputStream target, int blockSize) {
      this(target, blockSize, null);
    }

    public Lz4(SegmentedHostOutputStream target, int blockSize, ScratchPool pool) {
      super(0);
      this.target = target;
      this.blockSize = blockSize;
      this.compressionLevel = lz4CompressionLevel(blockSize);
      this.pool = pool;
      this.scratch = (pool != null) ? pool.checkoutLz4(blockSize) : new Lz4Scratch(blockSize);
    }

    @Override
    public void reserve(int capacity) {}

    private void writeBlock(Lz4Scratch s, ByteBuffer src, int srcOff, int srcLen) {
      try {
        target.writeLz4Block(
            src, srcOff, srcLen, FAST_LZ4, FAST_XXHASH32, compressionLevel, s.fallbackDst);
      } catch (Throwable t) {
        failed = true;
        throw t;
      }
    }

    private void flushStaged() {
      if (staged > 0) {
        int len = staged;
        staged = 0;
        writeBlock(scratch, scratch.staging, 0, len);
      }
    }

    @Override
    public void write(int b) {
      if (finished) {
        throw new IllegalStateException("Stream is closed");
      }
      if (staged == blockSize) {
        flushStaged();
      }
      scratch.staging.put(staged++, (byte) b);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      if (finished) {
        throw new IllegalStateException("Stream is closed");
      }
      checkByteRange(b, off, len);
      int pos = off;
      int rem = len;
      while (rem > 0) {
        if (staged == blockSize) {
          flushStaged();
        }
        int take = Math.min(rem, blockSize - staged);
        ByteBuffer dst = scratch.staging.duplicate();
        dst.position(staged);
        dst.put(b, pos, take);
        staged += take;
        pos += take;
        rem -= take;
      }
    }

    @Override
    public void write(HostMemoryBuffer srcBuf, long offset, int length) {
      if (finished) {
        throw new IllegalStateException("Stream is closed");
      }
      checkHostRange(srcBuf, offset, length);
      long srcPos = offset;
      int rem = length;
      if (staged > 0 && rem > 0) {
        int take = Math.min(rem, blockSize - staged);
        ByteBuffer srcSlice = srcBuf.asByteBuffer(srcPos, take);
        ByteBuffer dst = scratch.staging.duplicate();
        dst.position(staged);
        dst.put(srcSlice);
        staged += take;
        srcPos += take;
        rem -= take;
        if (staged == blockSize) {
          flushStaged();
        }
      }
      while (rem >= blockSize) {
        ByteBuffer srcSlice = srcBuf.asByteBuffer(srcPos, blockSize);
        writeBlock(scratch, srcSlice, 0, blockSize);
        srcPos += blockSize;
        rem -= blockSize;
      }
      if (rem > 0) {
        ByteBuffer srcSlice = srcBuf.asByteBuffer(srcPos, rem);
        ByteBuffer dst = scratch.staging.duplicate();
        dst.position(0);
        dst.put(srcSlice);
        staged = rem;
      }
    }

    @Override
    public void flush() {}

    @Override
    public void close() throws IOException {
      if (!finished) {
        finished = true;
        Lz4Scratch toRelease = scratch;
        scratch = null;
        try {
          if (!failed) {
            if (staged > 0) {
              int len = staged;
              staged = 0;
              writeBlock(toRelease, toRelease.staging, 0, len);
            }
            target.writeLz4Eof(compressionLevel, toRelease.fallbackDst);
          }
        } catch (Throwable t) {
          failed = true;
          throw t;
        } finally {
          if (pool != null) {
            pool.checkinLz4(toRelease);
          }
        }
      }
    }
  }

  /** Direct Zstd Kudo writer reusing pooled ZstdCompressCtx contexts via MethodHandles. */
  public static final class Zstd extends OpenByteArrayOutputStream {
    private static final int DIRECT_THRESHOLD = 4096;
    private final SegmentedHostOutputStream target;
    private final ScratchPool pool;
    private ZstdScratch scratch;
    private int staged;
    private boolean finished;
    private boolean failed;

    public Zstd(SegmentedHostOutputStream target, int level) {
      this(target, level, null);
    }

    public Zstd(SegmentedHostOutputStream target, int level, ScratchPool pool) {
      super(0);
      if (!ZstdApi.SUPPORTED) {
        throw new UnsupportedOperationException(
            "Direct Zstd streaming requires zstd-jni with EndDirective support");
      }
      this.target = target;
      this.pool = pool;
      ZstdScratch acquired = (pool != null) ? pool.checkoutZstd() : new ZstdScratch();
      try {
        ZstdApi.reset(acquired.ctx);
        ZstdApi.setLevel(acquired.ctx, level);
      } catch (Throwable t) {
        try {
          acquired.close();
        } catch (Throwable closeErr) {
          t.addSuppressed(closeErr);
        }
        throw propagate(t);
      }
      this.scratch = acquired;
    }

    @Override
    public void reserve(int capacity) {}

    private void writeStream(ZstdScratch s, ByteBuffer src, Object directive, boolean endOfStream) {
      try {
        target.writeDirectCompressedStream(
            src, endOfStream, s.heapOut,
            (dst, in) -> ZstdApi.compressStream(s.ctx, dst, in, directive));
      } catch (Throwable t) {
        failed = true;
        throw t;
      }
    }

    private void flushStaged(ZstdScratch s, Object directive, boolean endOfStream) {
      ByteBuffer src = s.staging.duplicate();
      src.position(0);
      src.limit(staged);
      staged = 0;
      writeStream(s, src, directive, endOfStream);
    }

    @Override
    public void write(int b) {
      if (finished) {
        throw new IllegalStateException("Stream is closed");
      }
      if (staged == scratch.staging.capacity()) {
        flushStaged(scratch, ZstdApi.DIRECTIVE_CONTINUE, false);
      }
      scratch.staging.put(staged++, (byte) b);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      if (finished) {
        throw new IllegalStateException("Stream is closed");
      }
      checkByteRange(b, off, len);
      int pos = off;
      int rem = len;
      int cap = scratch.staging.capacity();
      while (rem > 0) {
        if (staged == cap) {
          flushStaged(scratch, ZstdApi.DIRECTIVE_CONTINUE, false);
        }
        int take = Math.min(rem, cap - staged);
        ByteBuffer dst = scratch.staging.duplicate();
        dst.position(staged);
        dst.put(b, pos, take);
        staged += take;
        pos += take;
        rem -= take;
      }
    }

    @Override
    public void write(HostMemoryBuffer srcBuf, long offset, int length) {
      if (finished) {
        throw new IllegalStateException("Stream is closed");
      }
      checkHostRange(srcBuf, offset, length);
      if (length == 0) {
        return;
      }
      if (length >= DIRECT_THRESHOLD) {
        if (staged > 0) {
          flushStaged(scratch, ZstdApi.DIRECTIVE_CONTINUE, false);
        }
        ByteBuffer srcSlice = srcBuf.asByteBuffer(offset, length);
        writeStream(scratch, srcSlice, ZstdApi.DIRECTIVE_CONTINUE, false);
        return;
      }
      long srcPos = offset;
      int rem = length;
      int cap = scratch.staging.capacity();
      while (rem > 0) {
        if (staged == cap) {
          flushStaged(scratch, ZstdApi.DIRECTIVE_CONTINUE, false);
        }
        int take = Math.min(rem, cap - staged);
        ByteBuffer srcSlice = srcBuf.asByteBuffer(srcPos, take);
        ByteBuffer dst = scratch.staging.duplicate();
        dst.position(staged);
        dst.put(srcSlice);
        staged += take;
        srcPos += take;
        rem -= take;
      }
    }

    @Override
    public void flush() {}

    @Override
    public void close() throws IOException {
      if (!finished) {
        finished = true;
        ZstdScratch toRelease = scratch;
        scratch = null;
        Throwable primary = null;
        try {
          if (!failed) {
            flushStaged(toRelease, ZstdApi.DIRECTIVE_END, true);
          }
        } catch (Throwable t) {
          failed = true;
          primary = t;
          throw t;
        } finally {
          try {
            if (pool != null && !failed) {
              pool.checkinZstd(toRelease);
            } else {
              toRelease.close();
            }
          } catch (Throwable releaseErr) {
            if (primary != null) {
              primary.addSuppressed(releaseErr);
            } else {
              throw releaseErr;
            }
          }
        }
      }
    }
  }
}
