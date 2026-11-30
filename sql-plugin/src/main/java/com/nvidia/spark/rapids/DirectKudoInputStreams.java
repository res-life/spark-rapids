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
    private static final int SLAB_BYTES = 2 * 1024 * 1024;
    private static final int MIN_REUSE = 1024;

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
    private volatile boolean closed;

    /** Allocate a slice of `len` bytes if small enough, or return null to use caller retry alloc. */
    public HostMemoryBuffer trySlice(int len) {
      if (closed || len <= 0 || len > MAX_SLICE_BYTES) {
        return null;
      }
      Slab slab = idle.poll();
      while (slab != null) {
        if (slab.cap - slab.pos >= len) {
          HostMemoryBuffer slice = slab.buf.slice(slab.pos, len);
          slab.pos += len;
          checkin(slab);
          return slice;
        }
        slab.buf.close();
        slab = idle.poll();
      }
      HostMemoryBuffer fresh = HostMemoryBuffer.allocate(SLAB_BYTES, false);
      try {
        HostMemoryBuffer slice = fresh.slice(0, len);
        Slab s = new Slab(fresh, SLAB_BYTES);
        s.pos = len;
        checkin(s);
        return slice;
      } catch (Throwable t) {
        fresh.close();
        throw t;
      }
    }

    private void checkin(Slab slab) {
      if (closed || (slab.cap - slab.pos) < MIN_REUSE) {
        slab.buf.close();
        return;
      }
      idle.offer(slab);
      if (closed) {
        drain();
      }
    }

    private void drain() {
      Slab s;
      while ((s = idle.poll()) != null) {
        try {
          s.buf.close();
        } catch (Throwable ignored) {
          // Best effort on task teardown
        }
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
