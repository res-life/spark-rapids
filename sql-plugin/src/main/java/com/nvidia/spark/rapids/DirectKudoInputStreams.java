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

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import ai.rapids.cudf.HostMemoryBuffer;
import org.apache.spark.network.buffer.FileSegmentManagedBuffer;
import org.apache.spark.network.buffer.ManagedBuffer;
import org.apache.spark.network.buffer.NettyManagedBuffer;
import org.apache.spark.network.buffer.NioManagedBuffer;

/**
 * Reduce-side zero-copy shuffle read helpers and task-scoped native host slab pooling.
 */
public final class DirectKudoInputStreams {
  private DirectKudoInputStreams() {}

  /** Implemented by streams capable of reading/decompressing directly into a HostMemoryBuffer. */
  public interface HostBufferReadable {
    void readFullyIntoHostBuffer(HostMemoryBuffer dst, long dstOffset, int length)
        throws IOException;
  }

  /**
   * Task-scoped native HostMemoryBuffer slab slicer for KudoSerializedBatchIterator.
   * Slices small/medium Kudo tables out of shared 2 MiB slabs via HostMemoryBuffer.slice()
   * instead of issuing per-table HostAlloc calls.
   */
  public static final class ReaderSlabPool implements AutoCloseable {
    public static final int MAX_SLICE_BYTES = 512 * 1024;
    static final int SLAB_BYTES = 2 * 1024 * 1024;
    private static final int MIN_REUSE = 1024;
    private static final int RETAIN_THRESHOLD = 64 * 1024;
    static final int MAX_IDLE_SLABS = 16;
    private static final int MAX_PROBE = 4;

    private static final class Slab {
      final HostMemoryBuffer buf;
      final int cap;
      int pos;

      Slab(HostMemoryBuffer buf, int cap) {
        this.buf = buf;
        this.cap = cap;
      }
    }

    private final ConcurrentLinkedQueue<Slab> idle = new ConcurrentLinkedQueue<>();
    private final AtomicInteger idleCount = new AtomicInteger(0);
    private final IntFunction<HostMemoryBuffer> slabAllocator;
    private volatile boolean closed;

    public ReaderSlabPool() {
      this(size -> HostMemoryBuffer.allocate(size, false));
    }

    public ReaderSlabPool(IntFunction<HostMemoryBuffer> slabAllocator) {
      if (slabAllocator == null) {
        throw new NullPointerException("slabAllocator is null");
      }
      this.slabAllocator = slabAllocator;
    }

    private Slab pollSlab() {
      Slab slab = idle.poll();
      if (slab != null) {
        idleCount.decrementAndGet();
      }
      return slab;
    }

    private void releaseSkipped(Slab[] skipped, int count, boolean forceClose) {
      if (skipped == null) {
        return;
      }
      for (int i = 0; i < count; i++) {
        Slab s = skipped[i];
        if (s != null) {
          if (forceClose) {
            closeQuietly(s.buf);
          } else {
            checkin(s);
          }
        }
      }
    }

    private static void closeQuietly(HostMemoryBuffer buf) {
      try {
        buf.close();
      } catch (Throwable ignored) {
        // Best effort on pool teardown or fallback
      }
    }

    /** Allocate a slice of `len` bytes if small enough, or return null to use caller retry alloc. */
    public HostMemoryBuffer trySlice(int len) {
      if (closed || len <= 0 || len > MAX_SLICE_BYTES) {
        return null;
      }
      Slab[] skipped = null;
      int skippedCount = 0;
      int probes = 0;
      Slab slab;
      while (probes < MAX_PROBE && (slab = pollSlab()) != null) {
        probes++;
        int rem = slab.cap - slab.pos;
        if (rem >= len) {
          HostMemoryBuffer slice;
          try {
            slice = slab.buf.slice(slab.pos, len);
          } catch (Throwable t) {
            checkin(slab);
            releaseSkipped(skipped, skippedCount, false);
            throw t;
          }
          slab.pos += len;
          checkin(slab);
          releaseSkipped(skipped, skippedCount, false);
          return slice;
        }
        if (rem >= RETAIN_THRESHOLD) {
          if (skipped == null) {
            skipped = new Slab[MAX_PROBE];
          }
          skipped[skippedCount++] = slab;
        } else {
          closeQuietly(slab.buf);
        }
      }

      HostMemoryBuffer fresh;
      try {
        fresh = slabAllocator.apply(SLAB_BYTES);
      } catch (Throwable t) {
        releaseSkipped(skipped, skippedCount, true);
        drain();
        throw t;
      }
      if (fresh == null) {
        // Under host memory pressure, release idle slab refs so caller fallback can allocate/spill.
        releaseSkipped(skipped, skippedCount, true);
        drain();
        return null;
      }
      releaseSkipped(skipped, skippedCount, false);
      int cap = (int) Math.min(fresh.getLength(), Integer.MAX_VALUE);
      if (cap < len) {
        fresh.close();
        return null;
      }
      HostMemoryBuffer slice = null;
      boolean handedToPool = false;
      try {
        slice = fresh.slice(0, len);
        Slab s = new Slab(fresh, cap);
        s.pos = len;
        handedToPool = true;
        checkin(s);
        return slice;
      } catch (Throwable t) {
        if (slice != null) {
          closeQuietly(slice);
        }
        if (!handedToPool) {
          closeQuietly(fresh);
        }
        throw t;
      }
    }

    private void checkin(Slab slab) {
      if (closed || (slab.cap - slab.pos) < MIN_REUSE) {
        closeQuietly(slab.buf);
        return;
      }
      if (idleCount.incrementAndGet() <= MAX_IDLE_SLABS) {
        idle.offer(slab);
        if (closed) {
          drain();
        }
      } else {
        idleCount.decrementAndGet();
        closeQuietly(slab.buf);
      }
    }

    private void drain() {
      Slab s;
      while ((s = pollSlab()) != null) {
        closeQuietly(s.buf);
      }
    }

    @Override
    public void close() {
      closed = true;
      drain();
    }
  }

  // Thread-local heap copy buffer for non-HostBufferReadable streams (replaces 128 KiB per-call alloc).
  private static final ThreadLocal<byte[]> HEAP_COPY_BUF =
      ThreadLocal.withInitial(() -> new byte[64 * 1024]);

  public static void copyFromStreamPooled(
      HostMemoryBuffer dst, long dstOffset, InputStream in, int length) throws IOException {
    if (dst == null) {
      throw new NullPointerException("dst is null");
    }
    if (in == null) {
      throw new NullPointerException("in is null");
    }
    if (length < 0 || dstOffset < 0 || dstOffset > dst.getLength()
        || length > dst.getLength() - dstOffset) {
      throw new IndexOutOfBoundsException(
          "Invalid copy range: dstOffset=" + dstOffset + ", length=" + length +
          ", dstLength=" + dst.getLength());
    }
    byte[] buf = HEAP_COPY_BUF.get();
    long pos = dstOffset;
    int rem = length;
    while (rem > 0) {
      int n = in.read(buf, 0, Math.min(rem, buf.length));
      if (n < 0) {
        throw new EOFException("Unexpected EOF copying to HostMemoryBuffer, remaining=" + rem);
      }
      if (n > 0) {
        dst.setBytes(pos, buf, 0, n);
        pos += n;
        rem -= n;
      }
    }
  }

  /** Check whether ManagedBuffer can be read directly via ZeroCopyLz4InputStream. */
  public static boolean supportsDirectBuffer(ManagedBuffer buf) {
    if (buf instanceof FileSegmentManagedBuffer) {
      return true;
    }
    if (buf instanceof NettyManagedBuffer || buf instanceof NioManagedBuffer) {
      return buf.size() <= Integer.MAX_VALUE;
    }
    return false;
  }
}
