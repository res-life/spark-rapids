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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import ai.rapids.cudf.HostMemoryBuffer;
import io.netty.buffer.ByteBuf;
import net.jpountz.lz4.LZ4Exception;
import net.jpountz.lz4.LZ4Factory;
import net.jpountz.lz4.LZ4FastDecompressor;
import net.jpountz.xxhash.XXHash32;
import net.jpountz.xxhash.XXHashFactory;
import org.apache.spark.network.buffer.FileSegmentManagedBuffer;
import org.apache.spark.network.buffer.ManagedBuffer;
import org.apache.spark.network.buffer.NettyManagedBuffer;

/**
 * Zero-copy LZ4 block InputStream for shuffle reads into HostMemoryBuffer:
 * - For NettyManagedBuffer (including multi-slice CompositeByteBuf), reads directly
 *   from Netty's off-heap ByteBuffer[] slices without copying the block to heap.
 * - For FileSegmentManagedBuffer, defers FileChannel.open() to the reader worker thread
 *   and reads 256 KiB sequential chunks into a pooled direct ByteBuffer.
 * - Decompresses full LZ4 blocks straight into the destination HostMemoryBuffer with
 *   full XXHash32 and concatenated-stream verification.
 */
public final class ZeroCopyLz4InputStream extends InputStream
    implements DirectKudoInputStreams.HostBufferReadable {

  private static final LZ4FastDecompressor FAST_DECOMP =
      LZ4Factory.fastestInstance().fastDecompressor();
  private static final XXHash32 FAST_XXHASH32 =
      XXHashFactory.fastestInstance().hash32();

  private static final int HEADER_LEN = 21;
  private static final byte[] MAGIC = new byte[]{'L', 'Z', '4', 'B', 'l', 'o', 'c', 'k'};
  private static final int METHOD_RAW = 0x10;
  private static final int METHOD_LZ4 = 0x20;
  private static final int DEFAULT_SEED = 0x9747b28c;

  private static final int STAGE_POOL_MAX = 64;
  private static final int DEFAULT_STAGE_CAP = 64 * 1024;
  private static final ConcurrentLinkedQueue<ByteBuffer> STAGE_POOL = new ConcurrentLinkedQueue<>();
  private static final AtomicInteger STAGE_POOL_SIZE = new AtomicInteger(0);

  private static final int FILE_BUF_POOL_MAX = 64;
  private static final int FILE_BUF_CAP = 256 * 1024;
  private static final ConcurrentLinkedQueue<ByteBuffer> FILE_BUF_POOL =
      new ConcurrentLinkedQueue<>();
  private static final AtomicInteger FILE_BUF_POOL_SIZE = new AtomicInteger(0);

  private static final ThreadLocal<ByteBuffer> COMP_SCRATCH = new ThreadLocal<>();
  private static final ThreadLocal<byte[]> HEAP_COPY_BUF =
      ThreadLocal.withInitial(() -> new byte[64 * 1024]);

  private static ByteBuffer getCompScratch(int needed) {
    ByteBuffer bb = COMP_SCRATCH.get();
    if (bb == null || bb.capacity() < needed) {
      int cap = Math.max(64 * 1024, Integer.highestOneBit(needed - 1) << 1);
      bb = ByteBuffer.allocateDirect(cap);
      COMP_SCRATCH.set(bb);
    }
    return bb;
  }

  private static ByteBuffer borrowStage(int needed) {
    ByteBuffer bb;
    while ((bb = STAGE_POOL.poll()) != null) {
      STAGE_POOL_SIZE.decrementAndGet();
      if (bb.capacity() >= needed) {
        bb.clear();
        return bb;
      }
    }
    return ByteBuffer.allocateDirect(Math.max(DEFAULT_STAGE_CAP, needed));
  }

  private static void returnStage(ByteBuffer bb) {
    if (bb != null && bb.capacity() <= 256 * 1024) {
      if (STAGE_POOL_SIZE.incrementAndGet() <= STAGE_POOL_MAX) {
        STAGE_POOL.offer(bb);
      } else {
        STAGE_POOL_SIZE.decrementAndGet();
      }
    }
  }

  private static ByteBuffer borrowFileBuf() {
    ByteBuffer bb = FILE_BUF_POOL.poll();
    if (bb != null) {
      FILE_BUF_POOL_SIZE.decrementAndGet();
      bb.clear();
      return bb;
    }
    return ByteBuffer.allocateDirect(FILE_BUF_CAP);
  }

  private static void returnFileBuf(ByteBuffer bb) {
    if (bb != null) {
      if (FILE_BUF_POOL_SIZE.incrementAndGet() <= FILE_BUF_POOL_MAX) {
        FILE_BUF_POOL.offer(bb);
      } else {
        FILE_BUF_POOL_SIZE.decrementAndGet();
      }
    }
  }

  // Direct slice array source (Netty single/composite direct ByteBuf or NioManagedBuffer)
  private ByteBuf nettyBuf;
  private ByteBuffer[] slices;
  private int sliceIdx;
  private ByteBuffer curSlice;
  private int curPos;
  private int curLimit;

  // Lazily opened buffered local FileChannel source
  private final boolean isFileBacked;
  private FileSegmentManagedBuffer pendingFileSeg;
  private FileChannel fileChannel;
  private long filePos;
  private long fileEnd;
  private ByteBuffer fileBuf;
  private int fileBufPos;
  private int fileBufLimit;

  // Fallback InputStream (heap buffers)
  private InputStream fallbackIn;

  // Decompressed stage for partial blocks / small reads
  private ByteBuffer stage;
  private int stagePos;
  private int stageLimit;

  private boolean eof;
  private boolean closed;
  private final byte[] hdrBytes = new byte[HEADER_LEN];
  private int blkMethod;
  private int blkCompLen;
  private int blkOrigLen;
  private int blkCheck;

  public ZeroCopyLz4InputStream(ManagedBuffer buf) throws IOException {
    if (buf instanceof FileSegmentManagedBuffer) {
      FileSegmentManagedBuffer fsb = (FileSegmentManagedBuffer) buf;
      // Defer FileChannel.open() and read-ahead to the reader worker thread.
      this.isFileBacked = true;
      this.pendingFileSeg = fsb;
      this.filePos = fsb.getOffset();
      this.fileEnd = fsb.getOffset() + fsb.getLength();
      this.fileBufPos = 0;
      this.fileBufLimit = 0;
    } else if (buf instanceof NettyManagedBuffer) {
      this.isFileBacked = false;
      ByteBuf nb = (ByteBuf) buf.convertToNetty();
      boolean accepted = false;
      try {
        int nioCount = nb.nioBufferCount();
        if (nioCount == 1) {
          ByteBuffer bb = nb.nioBuffer();
          if (bb.isDirect()) {
            this.nettyBuf = nb;
            initSlices(new ByteBuffer[]{bb});
            accepted = true;
          }
        } else if (nioCount > 1) {
          ByteBuffer[] arr = nb.nioBuffers();
          boolean allDirect = arr.length > 0;
          for (int i = 0; i < arr.length; i++) {
            if (!arr[i].isDirect()) {
              allDirect = false;
              break;
            }
          }
          if (allDirect) {
            this.nettyBuf = nb;
            initSlices(arr);
            accepted = true;
          }
        }
      } finally {
        if (!accepted) {
          nb.release();
        }
      }
      if (!accepted) {
        this.fallbackIn = buf.createInputStream();
      }
    } else {
      this.isFileBacked = false;
      ByteBuffer bb = buf.nioByteBuffer();
      if (bb.isDirect()) {
        initSlices(new ByteBuffer[]{bb});
      } else {
        this.fallbackIn = buf.createInputStream();
      }
    }
  }

  private void initSlices(ByteBuffer[] arr) {
    this.slices = arr;
    this.sliceIdx = 0;
    this.curSlice = null;
    this.curPos = 0;
    this.curLimit = 0;
    advanceSlice();
  }

  private void advanceSlice() {
    while (curPos >= curLimit) {
      if (sliceIdx >= slices.length) {
        curSlice = null;
        curPos = 0;
        curLimit = 0;
        return;
      }
      ByteBuffer next = slices[sliceIdx++];
      int p = next.position();
      int l = next.limit();
      if (p < l) {
        curSlice = next;
        curPos = p;
        curLimit = l;
        return;
      }
    }
  }

  private void ensureFileOpened() throws IOException {
    if (pendingFileSeg != null) {
      FileSegmentManagedBuffer fsb = pendingFileSeg;
      pendingFileSeg = null;
      this.fileChannel = FileChannel.open(fsb.getFile().toPath(), StandardOpenOption.READ);
      this.fileBuf = borrowFileBuf();
    }
  }

  private int ensureFileBuf(int needed) throws IOException {
    ensureFileOpened();
    int avail = fileBufLimit - fileBufPos;
    if (avail >= needed) {
      return avail;
    }
    if (filePos >= fileEnd || fileChannel == null) {
      return avail;
    }
    if (avail > 0 && fileBufPos > 0) {
      fileBuf.limit(fileBufLimit);
      fileBuf.position(fileBufPos);
      fileBuf.compact();
      fileBuf.clear();
      fileBufPos = 0;
      fileBufLimit = avail;
    } else if (avail == 0) {
      fileBufPos = 0;
      fileBufLimit = 0;
    }
    long fileRem = fileEnd - filePos;
    int space = fileBuf.capacity() - fileBufLimit;
    int toRead = (int) Math.min(space, fileRem);
    if (toRead > 0) {
      ByteBuffer dst = fileBuf.duplicate();
      dst.position(fileBufLimit);
      dst.limit(fileBufLimit + toRead);
      while (dst.hasRemaining() && filePos < fileEnd) {
        int n = fileChannel.read(dst, filePos);
        if (n < 0) {
          break;
        }
        filePos += n;
        fileBufLimit += n;
      }
    }
    if (filePos >= fileEnd && fileChannel != null) {
      FileChannel ch = fileChannel;
      fileChannel = null;
      ch.close();
    }
    return fileBufLimit - fileBufPos;
  }

  private static int readIntLE(ByteBuffer bb, int pos) {
    return (bb.get(pos) & 0xFF)
        | ((bb.get(pos + 1) & 0xFF) << 8)
        | ((bb.get(pos + 2) & 0xFF) << 16)
        | ((bb.get(pos + 3) & 0xFF) << 24);
  }

  private static int readIntLE(byte[] b, int off) {
    return (b[off] & 0xFF)
        | ((b[off + 1] & 0xFF) << 8)
        | ((b[off + 2] & 0xFF) << 16)
        | ((b[off + 3] & 0xFF) << 24);
  }

  private static final int HDR_OK = 1;
  private static final int HDR_EMPTY_CONTINUE = 2;

  private int parseHeaderFromDirect(ByteBuffer bb, int pos) throws IOException {
    for (int i = 0; i < 8; i++) {
      if (bb.get(pos + i) != MAGIC[i]) {
        throw new IOException("Stream is corrupted");
      }
    }
    return parseHeaderFields(
        bb.get(pos + 8) & 0xFF,
        readIntLE(bb, pos + 9),
        readIntLE(bb, pos + 13),
        readIntLE(bb, pos + 17));
  }

  private int parseHeaderFromBytes() throws IOException {
    for (int i = 0; i < 8; i++) {
      if (hdrBytes[i] != MAGIC[i]) {
        throw new IOException("Stream is corrupted");
      }
    }
    return parseHeaderFields(
        hdrBytes[8] & 0xFF,
        readIntLE(hdrBytes, 9),
        readIntLE(hdrBytes, 13),
        readIntLE(hdrBytes, 17));
  }

  private int parseHeaderFields(int token, int compLen, int origLen, int check) throws IOException {
    int method = token & 0xF0;
    int compressionLevel = 10 + (token & 0x0F);
    if ((method != METHOD_RAW && method != METHOD_LZ4)
        || compLen < 0 || origLen < 0
        || (origLen == 0 && compLen != 0)
        || (origLen != 0 && compLen == 0)
        || (method == METHOD_RAW && origLen != compLen)) {
      throw new IOException("Stream is corrupted");
    }
    if (origLen == 0) {
      if (check != 0) {
        throw new IOException("Stream is corrupted");
      }
      // Spark shuffle blocks concatenate multiple LZ4 streams (stopOnEmptyBlock=false);
      // keep reading the next header until the underlying ManagedBuffer reaches EOF.
      return HDR_EMPTY_CONTINUE;
    }
    if (origLen > (1 << compressionLevel)) {
      throw new IOException("Stream is corrupted");
    }
    this.blkMethod = method;
    this.blkCompLen = compLen;
    this.blkOrigLen = origLen;
    this.blkCheck = check;
    return HDR_OK;
  }

  private boolean readNextBlockHeader() throws IOException {
    while (true) {
      int status;
      if (slices != null) {
        advanceSlice();
        if (curSlice == null) {
          eof = true;
          return false;
        }
        int avail = curLimit - curPos;
        if (avail >= HEADER_LEN) {
          int p = curPos;
          curPos += HEADER_LEN;
          status = parseHeaderFromDirect(curSlice, p);
        } else {
          // Header spans slice boundary
          int copied = 0;
          while (copied < HEADER_LEN) {
            advanceSlice();
            if (curSlice == null) {
              throw new EOFException("Stream ended prematurely");
            }
            int take = Math.min(HEADER_LEN - copied, curLimit - curPos);
            for (int i = 0; i < take; i++) {
              hdrBytes[copied + i] = curSlice.get(curPos + i);
            }
            curPos += take;
            copied += take;
          }
          status = parseHeaderFromBytes();
        }
      } else if (isFileBacked) {
        int avail = ensureFileBuf(HEADER_LEN);
        if (avail == 0) {
          eof = true;
          return false;
        }
        if (avail < HEADER_LEN) {
          throw new EOFException("Stream ended prematurely");
        }
        int p = fileBufPos;
        fileBufPos += HEADER_LEN;
        status = parseHeaderFromDirect(fileBuf, p);
      } else {
        int got = 0;
        while (got < HEADER_LEN) {
          int n = fallbackIn.read(hdrBytes, got, HEADER_LEN - got);
          if (n < 0) {
            if (got == 0) {
              eof = true;
              return false;
            }
            throw new EOFException("Stream ended prematurely");
          }
          got += n;
        }
        status = parseHeaderFromBytes();
      }
      if (status == HDR_OK) {
        return true;
      }
    }
  }

  private void readRawIntoDirect(ByteBuffer dst, int dstOffset, int len) throws IOException {
    if (slices != null) {
      int dPos = dstOffset;
      int rem = len;
      while (rem > 0) {
        advanceSlice();
        if (curSlice == null) {
          throw new EOFException("Stream ended prematurely");
        }
        int take = Math.min(rem, curLimit - curPos);
        ByteBuffer srcDup = curSlice.duplicate();
        srcDup.position(curPos);
        srcDup.limit(curPos + take);
        ByteBuffer dstDup = dst.duplicate();
        dstDup.position(dPos);
        dstDup.limit(dPos + take);
        dstDup.put(srcDup);
        curPos += take;
        dPos += take;
        rem -= take;
      }
    } else if (isFileBacked) {
      ensureFileOpened();
      int dPos = dstOffset;
      int rem = len;
      int avail = fileBufLimit - fileBufPos;
      if (avail > 0) {
        int take = Math.min(rem, avail);
        ByteBuffer srcDup = fileBuf.duplicate();
        srcDup.position(fileBufPos);
        srcDup.limit(fileBufPos + take);
        ByteBuffer dstDup = dst.duplicate();
        dstDup.position(dPos);
        dstDup.limit(dPos + take);
        dstDup.put(srcDup);
        fileBufPos += take;
        dPos += take;
        rem -= take;
      }
      if (rem > 0) {
        if (rem <= fileBuf.capacity() / 2) {
          int got = ensureFileBuf(rem);
          if (got < rem) {
            throw new EOFException("Stream ended prematurely");
          }
          ByteBuffer srcDup = fileBuf.duplicate();
          srcDup.position(fileBufPos);
          srcDup.limit(fileBufPos + rem);
          ByteBuffer dstDup = dst.duplicate();
          dstDup.position(dPos);
          dstDup.limit(dPos + rem);
          dstDup.put(srcDup);
          fileBufPos += rem;
        } else {
          // Large block: read directly from FileChannel into destination direct buffer
          if (fileChannel == null || fileEnd - filePos < rem) {
            throw new EOFException("Stream ended prematurely");
          }
          ByteBuffer dstDup = dst.duplicate();
          dstDup.position(dPos);
          dstDup.limit(dPos + rem);
          while (dstDup.hasRemaining()) {
            int n = fileChannel.read(dstDup, filePos);
            if (n < 0) {
              throw new EOFException("Stream ended prematurely");
            }
            filePos += n;
          }
          if (filePos >= fileEnd) {
            FileChannel ch = fileChannel;
            fileChannel = null;
            ch.close();
          }
        }
      }
    } else {
      byte[] tmp = HEAP_COPY_BUF.get();
      int dPos = dstOffset;
      int rem = len;
      while (rem > 0) {
        int n = fallbackIn.read(tmp, 0, Math.min(rem, tmp.length));
        if (n < 0) {
          throw new EOFException("Stream ended prematurely");
        }
        ByteBuffer dstDup = dst.duplicate();
        dstDup.position(dPos);
        dstDup.put(tmp, 0, n);
        dPos += n;
        rem -= n;
      }
    }
  }

  private void decodeBlockDirect(ByteBuffer dst, int dstOffset) throws IOException {
    if (blkMethod == METHOD_RAW) {
      readRawIntoDirect(dst, dstOffset, blkOrigLen);
    } else {
      ByteBuffer src;
      int srcOff;
      if (slices != null) {
        advanceSlice();
        if (curSlice != null && (curLimit - curPos) >= blkCompLen) {
          // Fast zero-copy path: compressed block fits inside current direct Netty slice
          src = curSlice;
          srcOff = curPos;
          curPos += blkCompLen;
        } else {
          ByteBuffer scratch = getCompScratch(blkCompLen);
          readRawIntoDirect(scratch, 0, blkCompLen);
          src = scratch;
          srcOff = 0;
        }
      } else if (isFileBacked && blkCompLen <= FILE_BUF_CAP) {
        int avail = ensureFileBuf(blkCompLen);
        if (avail < blkCompLen) {
          throw new EOFException("Stream ended prematurely");
        }
        src = fileBuf;
        srcOff = fileBufPos;
        fileBufPos += blkCompLen;
      } else {
        ByteBuffer scratch = getCompScratch(blkCompLen);
        readRawIntoDirect(scratch, 0, blkCompLen);
        src = scratch;
        srcOff = 0;
      }
      try {
        int consumed = FAST_DECOMP.decompress(src, srcOff, dst, dstOffset, blkOrigLen);
        if (consumed != blkCompLen) {
          throw new IOException("Stream is corrupted");
        }
      } catch (LZ4Exception e) {
        throw new IOException("Stream is corrupted", e);
      }
    }

    int actualCheck = FAST_XXHASH32.hash(dst, dstOffset, blkOrigLen, DEFAULT_SEED) & 0x0FFFFFFF;
    if (actualCheck != blkCheck) {
      throw new IOException("Stream is corrupted");
    }
  }

  private boolean refillStage() throws IOException {
    if (eof || !readNextBlockHeader()) {
      return false;
    }
    if (stage == null || stage.capacity() < blkOrigLen) {
      returnStage(stage);
      stage = borrowStage(blkOrigLen);
    }
    decodeBlockDirect(stage, 0);
    stagePos = 0;
    stageLimit = blkOrigLen;
    return true;
  }

  @Override
  public void readFullyIntoHostBuffer(HostMemoryBuffer dst, long dstOffset, int len)
      throws IOException {
    if (closed) {
      throw new IOException("Stream is closed");
    }
    if (len == 0) {
      return;
    }
    ByteBuffer dstFull = dst.asByteBuffer(dstOffset, len);
    int outPos = 0;
    int remaining = len;

    if (stagePos < stageLimit && remaining > 0) {
      int n = Math.min(remaining, stageLimit - stagePos);
      ByteBuffer srcDup = stage.duplicate();
      srcDup.position(stagePos);
      srcDup.limit(stagePos + n);
      dstFull.position(outPos);
      dstFull.put(srcDup);
      stagePos += n;
      outPos += n;
      remaining -= n;
    }

    while (remaining > 0) {
      if (!readNextBlockHeader()) {
        throw new EOFException(
            "Unexpected EOF decompressing into HostMemoryBuffer, remaining=" + remaining);
      }
      if (remaining >= blkOrigLen) {
        decodeBlockDirect(dstFull, outPos);
        outPos += blkOrigLen;
        remaining -= blkOrigLen;
      } else {
        if (stage == null || stage.capacity() < blkOrigLen) {
          returnStage(stage);
          stage = borrowStage(blkOrigLen);
        }
        decodeBlockDirect(stage, 0);
        ByteBuffer srcDup = stage.duplicate();
        srcDup.position(0);
        srcDup.limit(remaining);
        dstFull.position(outPos);
        dstFull.put(srcDup);
        stagePos = remaining;
        stageLimit = blkOrigLen;
        outPos += remaining;
        remaining = 0;
      }
    }
  }

  @Override
  public int read() throws IOException {
    if (closed) {
      throw new IOException("Stream is closed");
    }
    if (stagePos >= stageLimit && !refillStage()) {
      return -1;
    }
    return stage.get(stagePos++) & 0xFF;
  }

  @Override
  public int read(byte[] b, int off, int len) throws IOException {
    if (closed) {
      throw new IOException("Stream is closed");
    }
    if (len == 0) {
      return 0;
    }
    if (stagePos >= stageLimit && !refillStage()) {
      return -1;
    }
    int n = Math.min(len, stageLimit - stagePos);
    ByteBuffer dup = stage.duplicate();
    dup.position(stagePos);
    dup.limit(stagePos + n);
    dup.get(b, off, n);
    stagePos += n;
    return n;
  }

  @Override
  public void close() throws IOException {
    if (!closed) {
      closed = true;
      pendingFileSeg = null;
      returnStage(stage);
      stage = null;
      returnFileBuf(fileBuf);
      fileBuf = null;
      slices = null;
      curSlice = null;
      if (nettyBuf != null) {
        ByteBuf nb = nettyBuf;
        nettyBuf = null;
        nb.release();
      }
      if (fileChannel != null) {
        FileChannel fc = fileChannel;
        fileChannel = null;
        fc.close();
      }
      if (fallbackIn != null) {
        InputStream in = fallbackIn;
        fallbackIn = null;
        in.close();
      }
    }
  }
}
