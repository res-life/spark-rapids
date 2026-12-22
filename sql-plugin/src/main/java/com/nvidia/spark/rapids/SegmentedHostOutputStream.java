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

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.GatheringByteChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

import ai.rapids.cudf.DefaultHostMemoryAllocator;
import ai.rapids.cudf.HostMemoryAllocator;
import ai.rapids.cudf.HostMemoryBuffer;
import com.nvidia.spark.rapids.spill.SpillablePartialFileHandle;
import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.xxhash.XXHash32;
import scala.Option;

/**
 * Writes a shuffle record directly into native host memory buffers (either per-batch pooled slabs
 * for zero-copy/zero-syscall packing or fixed-size standalone segments), falling back to heap
 * byte arrays when HostAlloc is exhausted.
 */
public final class SegmentedHostOutputStream extends OutputStream {
  static final byte[] LZ4_MAGIC = new byte[] { 'L', 'Z', '4', 'B', 'l', 'o', 'c', 'k' };
  static final int LZ4_HEADER_LENGTH = 21;
  static final int LZ4_METHOD_RAW = 0x10;
  static final int LZ4_METHOD_LZ4 = 0x20;
  static final int LZ4_DEFAULT_SEED = 0x9747b28c;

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
   * Batch-scoped pool of growing native host slabs (64 KiB -> 256 KiB -> 1 MiB -> 4 MiB).
   * Eliminates per-record HostAlloc overhead and packs consecutive records byte-for-byte
   * back-to-back with minimal tail waste and no tail-packing copies.
   */
  public static final class SlabPool implements AutoCloseable {
    private static final int MIN_SLAB_SIZE = 64 * 1024;
    private static final int DEFAULT_MAX_SLAB_SIZE = 4 * 1024 * 1024;
    private static final int MIN_REUSE_REMAINING = 1024;

    static final class ActiveSlab {
      final Object backing; // HostMemoryBuffer or byte[]
      final int capacity;
      int pos;

      ActiveSlab(Object backing, int capacity) {
        this.backing = backing;
        this.capacity = capacity;
      }

      boolean isNative() {
        return backing instanceof HostMemoryBuffer;
      }
    }

    private final int maxSlabSize;
    private final ConcurrentLinkedQueue<ActiveSlab> idle = new ConcurrentLinkedQueue<>();
    private final AtomicLong allocatedBytes = new AtomicLong(0);
    private volatile boolean closed;

    public SlabPool() {
      this(DEFAULT_MAX_SLAB_SIZE);
    }

    public SlabPool(int maxSlabSize) {
      this.maxSlabSize = Math.max(MIN_SLAB_SIZE, Math.min(maxSlabSize, DEFAULT_MAX_SLAB_SIZE));
    }

    private int nextSlabSize(int minSize) {
      long prev = allocatedBytes.get();
      int target;
      if (prev < 256 * 1024L) {
        target = MIN_SLAB_SIZE;
      } else if (prev < 2 * 1024 * 1024L) {
        target = 256 * 1024;
      } else if (prev < 16 * 1024 * 1024L) {
        target = 1024 * 1024;
      } else {
        target = DEFAULT_MAX_SLAB_SIZE;
      }
      target = Math.min(target, maxSlabSize);
      int size = Math.max(target, minSize);
      allocatedBytes.addAndGet(size);
      return size;
    }

    private static Object allocateBacking(int size) {
      HostMemoryAllocator current = DefaultHostMemoryAllocator.get();
      if (current instanceof HostAlloc) {
        Option<HostMemoryBuffer> opt = HostAlloc$.MODULE$.tryAllocNoSpill(size, false, null);
        if (opt.isDefined()) {
          return opt.get();
        }
        return new byte[size];
      }
      return HostMemoryBuffer.allocate(size, false);
    }

    static void releaseBacking(Object backing) {
      if (backing instanceof HostMemoryBuffer) {
        ((HostMemoryBuffer) backing).close();
      }
    }

    ActiveSlab checkout(int minBytes) {
      if (!closed) {
        ActiveSlab slab = idle.poll();
        while (slab != null) {
          if (slab.capacity - slab.pos >= minBytes) {
            return slab;
          }
          releaseBacking(slab.backing);
          slab = idle.poll();
        }
      }
      int size = nextSlabSize(minBytes);
      return new ActiveSlab(allocateBacking(size), size);
    }

    void checkin(ActiveSlab slab) {
      if (slab == null) {
        return;
      }
      // Never recycle heap-fallback slabs into idle so transient HostAlloc pressure does not
      // poison subsequent records with hasHeapSegments=true after native memory frees up.
      if (closed || !slab.isNative() || (slab.capacity - slab.pos) < MIN_REUSE_REMAINING) {
        releaseBacking(slab.backing);
        return;
      }
      idle.offer(slab);
      if (closed) {
        drainIdle();
      }
    }

    void retire(ActiveSlab slab) {
      if (slab != null) {
        releaseBacking(slab.backing);
      }
    }

    private void drainIdle() {
      Throwable failure = null;
      ActiveSlab slab;
      while ((slab = idle.poll()) != null) {
        try {
          releaseBacking(slab.backing);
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
      drainIdle();
    }
  }

  /** Immutable slice inside either a shared native HostMemoryBuffer slab or a heap byte[]. */
  public static final class Slice {
    public final Object backing; // HostMemoryBuffer or byte[]
    public final int offset;
    public final int length;

    Slice(Object backing, int offset, int length) {
      this.backing = backing;
      this.offset = offset;
      this.length = length;
    }

    public boolean isNative() {
      return backing instanceof HostMemoryBuffer;
    }

    public HostMemoryBuffer hostBuffer() {
      return (HostMemoryBuffer) backing;
    }

    public byte[] heapBytes() {
      return (byte[]) backing;
    }

    ByteBuffer asByteBuffer() {
      if (backing instanceof HostMemoryBuffer) {
        return ((HostMemoryBuffer) backing).asByteBuffer(offset, length);
      }
      return ByteBuffer.wrap((byte[]) backing, offset, length);
    }
  }

  private final SlabPool slabPool; // null in standalone fixed-segment mode
  private final int fixedSegmentSize;

  private List<Slice> slices = new ArrayList<>();
  private SlabPool.ActiveSlab currentSlab;
  private int currentSliceStart;
  private boolean hasHeapSlices;
  private long count;

  public SegmentedHostOutputStream(int segmentSize) {
    if (segmentSize <= 0 || segmentSize > Integer.MAX_VALUE - 8) {
      throw new IllegalArgumentException(
          "segmentSize must be between 1 and Integer.MAX_VALUE - 8");
    }
    this.slabPool = null;
    this.fixedSegmentSize = segmentSize;
  }

  public SegmentedHostOutputStream(SlabPool slabPool) {
    this.slabPool = Objects.requireNonNull(slabPool, "slabPool");
    this.fixedSegmentSize = 0;
  }

  private void requireOpen() {
    if (slices == null) {
      throw new IllegalStateException("Record stream is closed or ownership was transferred");
    }
  }

  private void sealCurrentSlice(boolean returnToPool) {
    SlabPool.ActiveSlab slab = currentSlab;
    if (slab == null) {
      return;
    }
    int start = currentSliceStart;
    int sliceLen = slab.pos - start;
    if (sliceLen > 0) {
      boolean incremented = false;
      if (slab.isNative()) {
        HostMemoryBuffer hmb = (HostMemoryBuffer) slab.backing;
        if (slabPool != null) {
          hmb.incRefCount();
          incremented = true;
        }
      } else {
        hasHeapSlices = true;
      }
      try {
        slices.add(new Slice(slab.backing, start, sliceLen));
      } catch (Throwable t) {
        if (incremented) {
          ((HostMemoryBuffer) slab.backing).close();
        }
        throw t;
      }
      // Clear active slab fields before releasing/checking in so a pool failure cannot cause
      // close() to roll back pos and re-checkin an already-committed slice.
      currentSlab = null;
      currentSliceStart = 0;
      if (slabPool != null) {
        if (returnToPool) {
          slabPool.checkin(slab);
        } else {
          slabPool.retire(slab);
        }
      }
    } else {
      currentSlab = null;
      currentSliceStart = 0;
      if (slabPool != null) {
        if (returnToPool) {
          slabPool.checkin(slab);
        } else {
          slabPool.retire(slab);
        }
      } else {
        SlabPool.releaseBacking(slab.backing);
      }
    }
  }

  private SlabPool.ActiveSlab writableSlab(int minBytes) {
    if (currentSlab != null && (currentSlab.capacity - currentSlab.pos) >= minBytes) {
      return currentSlab;
    }
    if (currentSlab != null) {
      if (currentSlab.capacity == currentSlab.pos) {
        sealCurrentSlice(false);
      } else {
        sealCurrentSlice(slabPool != null);
      }
    }
    if (slabPool != null) {
      currentSlab = slabPool.checkout(minBytes);
    } else {
      int allocSize = Math.max(fixedSegmentSize, minBytes);
      Object backing = SlabPool.allocateBacking(allocSize);
      currentSlab = new SlabPool.ActiveSlab(backing, allocSize);
    }
    if (!currentSlab.isNative()) {
      hasHeapSlices = true;
    }
    currentSliceStart = currentSlab.pos;
    return currentSlab;
  }

  @Override
  public void write(int value) {
    requireOpen();
    SlabPool.ActiveSlab slab = writableSlab(1);
    if (slab.isNative()) {
      ((HostMemoryBuffer) slab.backing).setByte(slab.pos, (byte) value);
    } else {
      ((byte[]) slab.backing)[slab.pos] = (byte) value;
    }
    slab.pos++;
    count++;
  }

  @Override
  public void write(byte[] bytes, int offset, int length) {
    requireOpen();
    Objects.requireNonNull(bytes, "bytes");
    if (offset < 0 || length < 0 || offset > bytes.length - length) {
      throw new IndexOutOfBoundsException();
    }
    while (length > 0) {
      SlabPool.ActiveSlab slab = writableSlab(1);
      int amount = Math.min(length, slab.capacity - slab.pos);
      if (slab.isNative()) {
        ((HostMemoryBuffer) slab.backing).setBytes(slab.pos, bytes, offset, amount);
      } else {
        System.arraycopy(bytes, offset, (byte[]) slab.backing, slab.pos, amount);
      }
      slab.pos += amount;
      count += amount;
      offset += amount;
      length -= amount;
    }
  }

  public void writeFromHostBuffer(HostMemoryBuffer src, long srcOffset, int length) {
    requireOpen();
    Objects.requireNonNull(src, "src");
    if (srcOffset < 0 || length < 0 || srcOffset > src.getLength() - length) {
      throw new IndexOutOfBoundsException();
    }
    while (length > 0) {
      SlabPool.ActiveSlab slab = writableSlab(1);
      int amount = Math.min(length, slab.capacity - slab.pos);
      if (slab.isNative()) {
        ((HostMemoryBuffer) slab.backing).copyFromHostBuffer(slab.pos, src, srcOffset, amount);
      } else {
        src.getBytes((byte[]) slab.backing, slab.pos, srcOffset, amount);
      }
      slab.pos += amount;
      count += amount;
      srcOffset += amount;
      length -= amount;
    }
  }

  void writeDirectBuffer(ByteBuffer src, int srcOffset, int length) {
    requireOpen();
    int off = srcOffset;
    int rem = length;
    while (rem > 0) {
      SlabPool.ActiveSlab slab = writableSlab(1);
      int amount = Math.min(rem, slab.capacity - slab.pos);
      ByteBuffer slice = src.duplicate();
      slice.position(off);
      slice.limit(off + amount);
      if (slab.isNative()) {
        ByteBuffer dst = ((HostMemoryBuffer) slab.backing).asByteBuffer(slab.pos, amount);
        dst.put(slice);
      } else {
        slice.get((byte[]) slab.backing, slab.pos, amount);
      }
      slab.pos += amount;
      count += amount;
      off += amount;
      rem -= amount;
    }
  }

  private static void writeLz4Header(
      ByteBuffer dst, int dstOff, int method, int compressionLevel,
      int compressedLen, int originalLen, int checksum) {
    for (int i = 0; i < LZ4_MAGIC.length; i++) {
      dst.put(dstOff + i, LZ4_MAGIC[i]);
    }
    dst.put(dstOff + 8, (byte) (method | compressionLevel));
    putIntLE(dst, dstOff + 9, compressedLen);
    putIntLE(dst, dstOff + 13, originalLen);
    putIntLE(dst, dstOff + 17, checksum);
  }

  private static void putIntLE(ByteBuffer dst, int off, int value) {
    dst.put(off, (byte) value);
    dst.put(off + 1, (byte) (value >>> 8));
    dst.put(off + 2, (byte) (value >>> 16));
    dst.put(off + 3, (byte) (value >>> 24));
  }

  void writeLz4Block(
      ByteBuffer src, int srcOff, int srcLen,
      LZ4Compressor compressor, XXHash32 xxHash32,
      int compressionLevel, ByteBuffer fallbackDst) {
    requireOpen();
    if (srcLen == 0) {
      return;
    }
    int checksum = xxHash32.hash(src, srcOff, srcLen, LZ4_DEFAULT_SEED) & 0x0FFFFFFF;
    int maxCompLen = compressor.maxCompressedLength(srcLen);
    int needed = LZ4_HEADER_LENGTH + maxCompLen;

    SlabPool.ActiveSlab slab = writableSlab(1);
    if (slab.isNative() && (slab.capacity - slab.pos) >= needed) {
      HostMemoryBuffer hmb = (HostMemoryBuffer) slab.backing;
      ByteBuffer dst = hmb.asByteBuffer(slab.pos, needed);
      int compLen = compressor.compress(
          src, srcOff, srcLen, dst, LZ4_HEADER_LENGTH, maxCompLen);
      int outLen;
      int method;
      if (compLen >= srcLen) {
        method = LZ4_METHOD_RAW;
        outLen = srcLen;
        ByteBuffer srcSlice = src.duplicate();
        srcSlice.position(srcOff);
        srcSlice.limit(srcOff + srcLen);
        dst.position(LZ4_HEADER_LENGTH);
        dst.put(srcSlice);
      } else {
        method = LZ4_METHOD_LZ4;
        outLen = compLen;
      }
      writeLz4Header(dst, 0, method, compressionLevel, outLen, srcLen, checksum);
      int total = LZ4_HEADER_LENGTH + outLen;
      slab.pos += total;
      count += total;
      return;
    }

    ByteBuffer fallback = fallbackDst.duplicate();
    fallback.clear();
    int compLen = compressor.compress(
        src, srcOff, srcLen, fallback, LZ4_HEADER_LENGTH, maxCompLen);
    int outLen;
    int method;
    if (compLen >= srcLen) {
      method = LZ4_METHOD_RAW;
      outLen = srcLen;
      ByteBuffer srcSlice = src.duplicate();
      srcSlice.position(srcOff);
      srcSlice.limit(srcOff + srcLen);
      fallback.position(LZ4_HEADER_LENGTH);
      fallback.limit(LZ4_HEADER_LENGTH + srcLen);
      fallback.put(srcSlice);
      fallback.clear();
    } else {
      method = LZ4_METHOD_LZ4;
      outLen = compLen;
    }
    writeLz4Header(fallback, 0, method, compressionLevel, outLen, srcLen, checksum);
    writeDirectBuffer(fallback, 0, LZ4_HEADER_LENGTH + outLen);
  }

  void writeLz4Eof(int compressionLevel, ByteBuffer headerBuf) {
    requireOpen();
    ByteBuffer header = headerBuf.duplicate();
    header.clear();
    writeLz4Header(header, 0, LZ4_METHOD_RAW, compressionLevel, 0, 0, 0);
    writeDirectBuffer(header, 0, LZ4_HEADER_LENGTH);
  }

  @FunctionalInterface
  interface DirectCompressorStep {
    boolean compress(ByteBuffer dst, ByteBuffer src);
  }

  void writeDirectCompressedStream(
      ByteBuffer src,
      boolean endOfStream,
      ByteBuffer heapScratch,
      DirectCompressorStep step) {
    requireOpen();
    boolean finished = false;
    while (!finished) {
      SlabPool.ActiveSlab slab = writableSlab(1);
      int avail = slab.capacity - slab.pos;
      int srcRemBefore = src.remaining();
      int written;
      if (slab.isNative()) {
        ByteBuffer dst = ((HostMemoryBuffer) slab.backing).asByteBuffer(slab.pos, avail);
        finished = step.compress(dst, src);
        written = dst.position();
        slab.pos += written;
        count += written;
      } else {
        ByteBuffer scratch = heapScratch.duplicate();
        scratch.clear();
        int cap = Math.min(avail, scratch.capacity());
        scratch.limit(cap);
        finished = step.compress(scratch, src);
        written = scratch.position();
        if (written > 0) {
          scratch.flip();
          scratch.get((byte[]) slab.backing, slab.pos, written);
          slab.pos += written;
          count += written;
        }
      }
      if (!endOfStream && !src.hasRemaining()) {
        finished = true;
      }
      if (!finished && written == 0 && src.remaining() == srcRemBefore) {
        if (slab.pos > 0) {
          // Current slab tail is too small for the compressor to make progress; retire it and
          // retry on a fresh slab.
          sealCurrentSlice(false);
        } else {
          throw new IllegalStateException(
              "Direct compressor made no progress into a fresh slab of " + avail + " bytes");
        }
      }
    }
  }

  public OutputStream nonClosingView() {
    requireOpen();
    return new OutputStream() {
      private boolean closed;

      private void requireViewOpen() throws IOException {
        if (closed) {
          throw new IOException("Stream is closed");
        }
      }

      @Override
      public void write(int value) throws IOException {
        requireViewOpen();
        SegmentedHostOutputStream.this.write(value);
      }

      @Override
      public void write(byte[] bytes, int offset, int length) throws IOException {
        requireViewOpen();
        SegmentedHostOutputStream.this.write(bytes, offset, length);
      }

      @Override
      public void flush() throws IOException {
        if (!closed) {
          SegmentedHostOutputStream.this.flush();
        }
      }

      @Override
      public void close() {
        closed = true;
      }
    };
  }

  public interface Sink {
    void writeRecord(OwnedBuffer record) throws IOException;
  }

  public interface TransferSink {
    void transferFrom(SpillablePartialFileHandle handle, long offset, long length)
        throws IOException;
  }

  public OwnedBuffer takeBuffer() {
    requireOpen();
    sealCurrentSlice(true);
    long cap = (slabPool != null) ? count : (long) slices.size() * fixedSegmentSize;
    OwnedBuffer result = new OwnedBuffer(slices, count, cap, hasHeapSlices);
    slices = null;
    return result;
  }

  private static void closeSlices(List<Slice> toClose) {
    Throwable failure = null;
    for (Slice slice : toClose) {
      if (slice.isNative()) {
        try {
          slice.hostBuffer().close();
        } catch (RuntimeException | Error e) {
          if (failure == null) {
            failure = e;
          } else if (failure != e) {
            failure.addSuppressed(e);
          }
        }
      }
    }
    if (failure != null) {
      throw propagate(failure);
    }
  }

  @Override
  public void close() {
    Throwable failure = null;
    SlabPool.ActiveSlab slab = currentSlab;
    int sliceStart = currentSliceStart;
    currentSlab = null;
    currentSliceStart = 0;
    if (slab != null) {
      try {
        if (slabPool != null) {
          slab.pos = sliceStart;
          slabPool.checkin(slab);
        } else {
          SlabPool.releaseBacking(slab.backing);
        }
      } catch (RuntimeException | Error e) {
        failure = e;
      }
    }
    if (slices != null) {
      List<Slice> toClose = slices;
      slices = null;
      try {
        closeSlices(toClose);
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

  public static final class OwnedBuffer implements AutoCloseable {
    private static final int MAX_GATHER_BUFFERS = 64;
    private List<Slice> slices;
    private final long count;
    private final long capacity;
    private final boolean hasHeapSegments;

    private OwnedBuffer(
        List<Slice> slices, long count, long capacity, boolean hasHeapSegments) {
      this.slices = slices;
      this.count = count;
      this.capacity = capacity;
      this.hasHeapSegments = hasHeapSegments;
    }

    public static OwnedBuffer fromNativeSlice(HostMemoryBuffer buf, int offset, int length) {
      buf.incRefCount();
      List<Slice> list = new ArrayList<>(1);
      list.add(new Slice(buf, offset, length));
      return new OwnedBuffer(list, length, length, false);
    }

    private void requireOpen() {
      if (slices == null) {
        throw new IllegalStateException("Record buffer is closed or ownership was transferred");
      }
    }

    public synchronized OwnedBuffer takeBuffer() {
      requireOpen();
      OwnedBuffer result = new OwnedBuffer(slices, count, capacity, hasHeapSegments);
      slices = null;
      return result;
    }

    public boolean hasHeapSegments() {
      return hasHeapSegments;
    }

    public long getCount() {
      return count;
    }

    public synchronized long getCapacity() {
      requireOpen();
      return capacity;
    }

    public synchronized List<Slice> detachSlices() {
      requireOpen();
      List<Slice> result = slices;
      slices = null;
      return result;
    }

    public synchronized List<Slice> peekSlices() {
      requireOpen();
      return slices;
    }

    public synchronized void writeTo(OutputStream out) throws IOException {
      requireOpen();
      if (out instanceof FileOutputStream) {
        writeToChannel(((FileOutputStream) out).getChannel());
        return;
      }
      byte[] scratch = null;
      for (Slice s : slices) {
        if (!s.isNative()) {
          out.write(s.heapBytes(), s.offset, s.length);
        } else {
          HostMemoryBuffer hmb = s.hostBuffer();
          if (scratch == null) {
            scratch = new byte[(int) Math.min(count, 8192L)];
          }
          int pos = 0;
          while (pos < s.length) {
            int chunk = Math.min(s.length - pos, scratch.length);
            hmb.getBytes(scratch, 0, s.offset + pos, chunk);
            out.write(scratch, 0, chunk);
            pos += chunk;
          }
        }
      }
    }

    /** Write all slices to a blocking GatheringByteChannel (e.g. FileChannel). */
    public synchronized void writeToChannel(GatheringByteChannel channel) throws IOException {
      requireOpen();
      if (slices.isEmpty()) {
        return;
      }
      ByteBuffer[] batch = new ByteBuffer[Math.min(slices.size(), MAX_GATHER_BUFFERS)];
      int used = 0;
      for (Slice s : slices) {
        batch[used++] = s.asByteBuffer();
        if (used == batch.length) {
          writeBatch(channel, batch, used);
          used = 0;
        }
      }
      writeBatch(channel, batch, used);
    }

    /** Drain `batch[0..used)` to a blocking GatheringByteChannel (e.g. FileChannel). */
    public static void writeBatch(GatheringByteChannel channel, ByteBuffer[] batch, int used)
        throws IOException {
      int first = 0;
      while (first < used) {
        long written = channel.write(batch, first, used - first);
        if (written < 0) {
          throw new IOException("Target channel closed during write");
        }
        while (first < used && !batch[first].hasRemaining()) {
          batch[first++] = null;
        }
      }
    }

    @Override
    public synchronized void close() {
      if (slices != null) {
        List<Slice> toClose = slices;
        slices = null;
        closeSlices(toClose);
      }
    }
  }
}
