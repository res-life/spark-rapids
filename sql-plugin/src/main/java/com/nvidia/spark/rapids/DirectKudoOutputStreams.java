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
import java.nio.ByteBuffer;

import ai.rapids.cudf.HostMemoryBuffer;
import com.github.luben.zstd.EndDirective;
import com.github.luben.zstd.ZstdCompressCtx;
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

  private static int lz4CompressionLevel(int blockSize) {
    if (blockSize < 64 || blockSize > (1 << 25)) {
      throw new IllegalArgumentException("Invalid LZ4 blockSize: " + blockSize);
    }
    int bits = 32 - Integer.numberOfLeadingZeros(blockSize - 1);
    return Math.max(0, bits - 10);
  }

  private static final class Lz4Scratch {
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

  private static final ThreadLocal<Lz4Scratch> LZ4_SCRATCH = new ThreadLocal<>();

  private static Lz4Scratch getLz4Scratch(int blockSize) {
    Lz4Scratch s = LZ4_SCRATCH.get();
    if (s == null || s.blockSize != blockSize) {
      s = new Lz4Scratch(blockSize);
      LZ4_SCRATCH.set(s);
    }
    return s;
  }

  private static final class ZstdScratch {
    final ZstdCompressCtx ctx = new ZstdCompressCtx();
    final ByteBuffer staging = ByteBuffer.allocateDirect(16 * 1024);
    final ByteBuffer heapOut = ByteBuffer.allocateDirect(16 * 1024);
  }

  private static final ThreadLocal<ZstdScratch> ZSTD_SCRATCH =
      ThreadLocal.withInitial(ZstdScratch::new);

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
    private final Lz4Scratch scratch;
    private int staged;
    private boolean finished;

    public Lz4(SegmentedHostOutputStream target, int blockSize) {
      super(0);
      this.target = target;
      this.blockSize = blockSize;
      this.compressionLevel = lz4CompressionLevel(blockSize);
      this.scratch = getLz4Scratch(blockSize);
    }

    @Override
    public void reserve(int capacity) {}

    private void flushStaged() {
      if (staged > 0) {
        target.writeLz4Block(
            scratch.staging, 0, staged,
            FAST_LZ4, FAST_XXHASH32, compressionLevel, scratch.fallbackDst);
        staged = 0;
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
        target.writeLz4Block(
            srcSlice, 0, blockSize,
            FAST_LZ4, FAST_XXHASH32, compressionLevel, scratch.fallbackDst);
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
        flushStaged();
        target.writeLz4Eof(compressionLevel, scratch.fallbackDst);
        finished = true;
      }
    }
  }

  /** Direct Zstd Kudo writer reusing per-thread ZstdCompressCtx. */
  public static final class Zstd extends OpenByteArrayOutputStream {
    private static final int DIRECT_THRESHOLD = 4096;
    private final SegmentedHostOutputStream target;
    private final ZstdScratch scratch;
    private int staged;
    private boolean finished;

    public Zstd(SegmentedHostOutputStream target, int level) {
      super(0);
      this.target = target;
      this.scratch = ZSTD_SCRATCH.get();
      this.scratch.ctx.reset();
      this.scratch.ctx.setLevel(level);
    }

    @Override
    public void reserve(int capacity) {}

    private void flushStaged(EndDirective directive) {
      ByteBuffer src = scratch.staging.duplicate();
      src.position(0);
      src.limit(staged);
      staged = 0;
      target.writeZstdStream(scratch.ctx, src, directive, scratch.heapOut);
    }

    @Override
    public void write(int b) {
      if (finished) {
        throw new IllegalStateException("Stream is closed");
      }
      if (staged == scratch.staging.capacity()) {
        flushStaged(EndDirective.CONTINUE);
      }
      scratch.staging.put(staged++, (byte) b);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      if (finished) {
        throw new IllegalStateException("Stream is closed");
      }
      int pos = off;
      int rem = len;
      int cap = scratch.staging.capacity();
      while (rem > 0) {
        if (staged == cap) {
          flushStaged(EndDirective.CONTINUE);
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
      if (length == 0) {
        return;
      }
      if (length >= DIRECT_THRESHOLD) {
        if (staged > 0) {
          flushStaged(EndDirective.CONTINUE);
        }
        ByteBuffer srcSlice = srcBuf.asByteBuffer(offset, length);
        target.writeZstdStream(scratch.ctx, srcSlice, EndDirective.CONTINUE, scratch.heapOut);
        return;
      }
      long srcPos = offset;
      int rem = length;
      int cap = scratch.staging.capacity();
      while (rem > 0) {
        if (staged == cap) {
          flushStaged(EndDirective.CONTINUE);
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
        flushStaged(EndDirective.END);
        finished = true;
      }
    }
  }
}
