/*
 * Copyright (c) 2025-2026, NVIDIA CORPORATION.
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

package com.nvidia.spark.rapids.fileio.hadoop;

import ai.rapids.cudf.HostMemoryBuffer;
import com.nvidia.spark.rapids.jni.fileio.RapidsInputFile;
import com.nvidia.spark.rapids.jni.fileio.SeekableInputStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ByteBufferReadable;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;

import java.io.EOFException;
import java.io.IOException;
import java.lang.ref.SoftReference;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.LongFunction;

public class HadoopInputFile implements RapidsInputFile {
  private static final String PARQUET_READ_ALLOCATION_SIZE = "parquet.read.allocation.size";
  private static final int REUSABLE_COPY_BUF_SIZE = 256 * 1024;
  private static final int FOOTER_TAIL_PREFETCH_BYTES = 64 * 1024;

  private static final ThreadLocal<SoftReference<byte[]>> TL_COPY_BUF = new ThreadLocal<>();
  private static final ThreadLocal<SoftReference<byte[]>> TL_FOOTER_BUF = new ThreadLocal<>();

  private final Path filePath;
  private final FileSystem fs;
  private final int copyBufferSize;
  private final long knownLength;
  public interface PosixRangeReader {
    int readTail(String path, long offset, int len, byte[] dst);
    int readRangesToAddr(
        String path, long[] inOffs, long[] lens, long[] outOffs, int count, long baseAddr);
  }

  private static volatile PosixRangeReader posixReader;

  public static void registerPosixReader(PosixRangeReader reader) {
    posixReader = reader;
  }

  private final boolean isLocalFile;
  private java.nio.file.Path localNioPath;
  private final String localPathStr;
  private volatile FileStatus cachedStatus;

  private static byte[] getReusableCopyBuffer(int needed) {
    int cap = Math.min(Math.max(needed, 4096), REUSABLE_COPY_BUF_SIZE);
    SoftReference<byte[]> ref = TL_COPY_BUF.get();
    byte[] buf = ref != null ? ref.get() : null;
    if (buf == null || buf.length < cap) {
      buf = new byte[cap];
      TL_COPY_BUF.set(new SoftReference<>(buf));
    }
    return buf;
  }

  private static byte[] getReusableFooterBuffer() {
    SoftReference<byte[]> ref = TL_FOOTER_BUF.get();
    byte[] buf = ref != null ? ref.get() : null;
    if (buf == null || buf.length < FOOTER_TAIL_PREFETCH_BYTES) {
      buf = new byte[FOOTER_TAIL_PREFETCH_BYTES];
      TL_FOOTER_BUF.set(new SoftReference<>(buf));
    }
    return buf;
  }

  public static HadoopInputFile create(Path filePath, Configuration conf) throws IOException {
    Objects.requireNonNull(filePath, "filePath can't be null!");
    Objects.requireNonNull(conf, "Hadoop conf can't be null");
    FileSystem fs = filePath.getFileSystem(conf);
    int copyBufferSize = conf.getInt(PARQUET_READ_ALLOCATION_SIZE,
        RapidsInputFile.DEFAULT_READ_VECTORED_COPY_BUFFER_SIZE);
    return new HadoopInputFile(filePath, fs, copyBufferSize, -1L);
  }

  public static HadoopInputFile createWithFs(
      Path filePath, FileSystem fs, int copyBufferSize, long knownLength) {
    return new HadoopInputFile(filePath, fs, copyBufferSize, knownLength);
  }

  private HadoopInputFile(Path filePath, FileSystem fs, int copyBufferSize, long knownLength) {
    Objects.requireNonNull(filePath, "filePath can't be null!");
    Objects.requireNonNull(fs, "FileSystem can't be null");
    if (copyBufferSize <= 0) {
      throw new IllegalArgumentException(PARQUET_READ_ALLOCATION_SIZE + " must be positive");
    }
    this.filePath = filePath;
    this.fs = fs;
    this.copyBufferSize = copyBufferSize;
    this.knownLength = knownLength;
    this.isLocalFile = isDirectLocalFs(filePath, fs);
    this.localPathStr = this.isLocalFile ? filePath.toUri().getPath() : null;
    this.localNioPath = null;
  }

  private static boolean isDirectLocalFs(Path p, FileSystem fs) {
    if (!(fs instanceof LocalFileSystem || fs instanceof RawLocalFileSystem)) {
      return false;
    }
    URI uri = p.toUri();
    String scheme = uri.getScheme();
    return scheme == null || "file".equalsIgnoreCase(scheme);
  }

  private java.nio.file.Path toLocalNioPath() {
    java.nio.file.Path p = this.localNioPath;
    if (p == null && this.localPathStr != null) {
      p = Paths.get(this.localPathStr);
      this.localNioPath = p;
    }
    return p;
  }

  private FileStatus getStatus() throws IOException {
    FileStatus st = cachedStatus;
    if (st == null) {
      st = fs.getFileStatus(this.filePath);
      cachedStatus = st;
    }
    return st;
  }

  @Override
  public String path() {
    return filePath.toString();
  }

  @Override
  public long getLength() throws IOException {
    if (knownLength >= 0L) {
      return knownLength;
    }
    return getStatus().getLen();
  }

  @Override
  public OptionalLong getLastModificationTime() throws IOException {
    return OptionalLong.of(getStatus().getModificationTime());
  }

  @Override
  public SeekableInputStream open() throws IOException {
    return new HadoopInputStream(fs.open(filePath));
  }

  private static void readChannelFully(FileChannel ch, ByteBuffer dst, long pos)
      throws IOException {
    long curPos = pos;
    while (dst.hasRemaining()) {
      int n = ch.read(dst, curPos);
      if (n < 0) {
        throw new EOFException("Unexpected EOF at offset " + curPos);
      }
      curPos += n;
    }
  }

  private static void readStreamFully(FSDataInputStream in, byte[] buf, int off, int len)
      throws IOException {
    int read = 0;
    while (read < len) {
      int n = in.read(buf, off + read, len - read);
      if (n < 0) {
        throw new EOFException("Unexpected EOF after " + read + " of " + len + " bytes");
      }
      read += n;
    }
  }

  /**
   * Read a Parquet file footer in a single file open by prefetching up to 64 KiB from EOF.
   * Output layout matches GpuParquetScan: [MAGIC(4)] + [file[footerIndex .. fileLen)].
   */
  public HostMemoryBuffer readParquetFooterSingleOpen(
      byte[] expectedMagic,
      LongFunction<HostMemoryBuffer> allocator) throws IOException {
    final long fileLen = getLength();
    final int magicLen = expectedMagic.length;
    final int trailerLen = Integer.BYTES + magicLen;
    if (fileLen < (long) magicLen + trailerLen) {
      throw new RuntimeException(
          filePath + " is not a Parquet file (too small length: " + fileLen + " )");
    }
    final int tailReadLen = (int) Math.min(fileLen, FOOTER_TAIL_PREFETCH_BYTES);
    final long tailStart = fileLen - tailReadLen;
    final byte[] tailBytes = getReusableFooterBuffer();

    if (isLocalFile) {
      PosixRangeReader pr = posixReader;
      if (pr != null && pr.readTail(localPathStr, tailStart, tailReadLen, tailBytes) == 0) {
        int footerLength = validateAndParseFooterLen(tailBytes, tailReadLen, expectedMagic);
        long footerLengthIndex = fileLen - trailerLen;
        long footerIndex = footerLengthIndex - footerLength;
        if (footerIndex < magicLen || footerIndex >= footerLengthIndex) {
          throw new RuntimeException(
              "corrupted file: the footer index is not within the file: " + footerIndex);
        }
        int hmbLength = (int) (fileLen - footerIndex);
        HostMemoryBuffer outBuffer = allocator.apply(hmbLength + magicLen);
        try {
          outBuffer.setBytes(0, expectedMagic, 0, magicLen);
          if (hmbLength <= tailReadLen) {
            outBuffer.setBytes(magicLen, tailBytes, tailReadLen - hmbLength, hmbLength);
            return outBuffer;
          } else {
            int prefixLen = hmbLength - tailReadLen;
            long[] inArr = new long[] { footerIndex };
            long[] lenArr = new long[] { prefixLen };
            long[] outArr = new long[] { magicLen };
            if (pr.readRangesToAddr(localPathStr, inArr, lenArr, outArr, 1,
                outBuffer.getAddress()) == 0) {
              outBuffer.setBytes(magicLen + prefixLen, tailBytes, 0, tailReadLen);
              return outBuffer;
            }
          }
          outBuffer.close();
        } catch (Throwable t) {
          outBuffer.close();
          throw t;
        }
      }
      try (FileChannel ch = FileChannel.open(toLocalNioPath(), StandardOpenOption.READ)) {
        readChannelFully(ch, ByteBuffer.wrap(tailBytes, 0, tailReadLen), tailStart);
        int footerLength = validateAndParseFooterLen(tailBytes, tailReadLen, expectedMagic);
        long footerLengthIndex = fileLen - trailerLen;
        long footerIndex = footerLengthIndex - footerLength;
        if (footerIndex < magicLen || footerIndex >= footerLengthIndex) {
          throw new RuntimeException(
              "corrupted file: the footer index is not within the file: " + footerIndex);
        }
        int hmbLength = (int) (fileLen - footerIndex);
        HostMemoryBuffer outBuffer = allocator.apply(hmbLength + magicLen);
        try {
          outBuffer.setBytes(0, expectedMagic, 0, magicLen);
          if (hmbLength <= tailReadLen) {
            outBuffer.setBytes(magicLen, tailBytes, tailReadLen - hmbLength, hmbLength);
          } else {
            int prefixLen = hmbLength - tailReadLen;
            readChannelFully(ch, outBuffer.asByteBuffer(magicLen, prefixLen), footerIndex);
            outBuffer.setBytes(magicLen + prefixLen, tailBytes, 0, tailReadLen);
          }
          return outBuffer;
        } catch (Throwable t) {
          outBuffer.close();
          throw t;
        }
      }
    }

    try (FSDataInputStream in = fs.open(filePath)) {
      in.seek(tailStart);
      readStreamFully(in, tailBytes, 0, tailReadLen);
      int footerLength = validateAndParseFooterLen(tailBytes, tailReadLen, expectedMagic);
      long footerLengthIndex = fileLen - trailerLen;
      long footerIndex = footerLengthIndex - footerLength;
      if (footerIndex < magicLen || footerIndex >= footerLengthIndex) {
        throw new RuntimeException(
            "corrupted file: the footer index is not within the file: " + footerIndex);
      }
      int hmbLength = (int) (fileLen - footerIndex);
      HostMemoryBuffer outBuffer = allocator.apply(hmbLength + magicLen);
      try {
        outBuffer.setBytes(0, expectedMagic, 0, magicLen);
        if (hmbLength <= tailReadLen) {
          outBuffer.setBytes(magicLen, tailBytes, tailReadLen - hmbLength, hmbLength);
        } else {
          int prefixLen = hmbLength - tailReadLen;
          in.seek(footerIndex);
          byte[] copyBuf = getReusableCopyBuffer(prefixLen);
          long outOff = magicLen;
          int rem = prefixLen;
          while (rem > 0) {
            int toRead = Math.min(rem, copyBuf.length);
            readStreamFully(in, copyBuf, 0, toRead);
            outBuffer.setBytes(outOff, copyBuf, 0, toRead);
            outOff += toRead;
            rem -= toRead;
          }
          outBuffer.setBytes(magicLen + prefixLen, tailBytes, 0, tailReadLen);
        }
        return outBuffer;
      } catch (Throwable t) {
        outBuffer.close();
        throw t;
      }
    }
  }

  private int validateAndParseFooterLen(
      byte[] tailBytes, int tailReadLen, byte[] expectedMagic) {
    int magicLen = expectedMagic.length;
    int trailerOff = tailReadLen - Integer.BYTES - magicLen;
    for (int i = 0; i < magicLen; i++) {
      if (tailBytes[trailerOff + Integer.BYTES + i] != expectedMagic[i]) {
        throw new RuntimeException(filePath + " is not a Parquet file. expected magic number " +
            "at tail but found invalid bytes");
      }
    }
    return ByteBuffer.wrap(tailBytes, trailerOff, Integer.BYTES)
        .order(ByteOrder.LITTLE_ENDIAN).getInt();
  }

  @Override
  public void readVectored(HostMemoryBuffer output, List<RapidsInputFile.CopyRange> copyRanges)
      throws IOException {
    if (copyRanges.isEmpty()) {
      return;
    }
    if (isLocalFile) {
      PosixRangeReader pr = posixReader;
      if (pr != null) {
        int n = copyRanges.size();
        long[] inOffs = new long[n];
        long[] lens = new long[n];
        long[] outOffs = new long[n];
        for (int i = 0; i < n; i++) {
          RapidsInputFile.CopyRange r = copyRanges.get(i);
          inOffs[i] = r.getInputOffset();
          lens[i] = r.getLength();
          outOffs[i] = r.getOutputOffset();
        }
        if (pr.readRangesToAddr(localPathStr, inOffs, lens, outOffs, n,
            output.getAddress()) == 0) {
          return;
        }
      }
      try (FileChannel ch = FileChannel.open(toLocalNioPath(), StandardOpenOption.READ)) {
        for (RapidsInputFile.CopyRange range : copyRanges) {
          long inOff = range.getInputOffset();
          long outOff = range.getOutputOffset();
          long left = range.getLength();
          while (left > 0) {
            int chunk = (int) Math.min(left, Integer.MAX_VALUE);
            ByteBuffer dst = output.asByteBuffer(outOff, chunk);
            readChannelFully(ch, dst, inOff);
            inOff += chunk;
            outOff += chunk;
            left -= chunk;
          }
        }
        return;
      }
    }

    try (FSDataInputStream in = fs.open(filePath)) {
      if (in.getWrappedStream() instanceof ByteBufferReadable) {
        try {
          for (RapidsInputFile.CopyRange range : copyRanges) {
            long inOff = range.getInputOffset();
            if (in.getPos() != inOff) {
              in.seek(inOff);
            }
            long outOff = range.getOutputOffset();
            long left = range.getLength();
            while (left > 0) {
              int chunk = (int) Math.min(left, Integer.MAX_VALUE);
              ByteBuffer dst = output.asByteBuffer(outOff, chunk);
              while (dst.hasRemaining()) {
                int n = in.read(dst);
                if (n < 0) {
                  throw new EOFException("Unexpected EOF during ByteBufferReadable read");
                }
              }
              outOff += chunk;
              left -= chunk;
            }
          }
          return;
        } catch (UnsupportedOperationException ignored) {
          // Fall through to reusable byte[] copy buffer on same open stream
        }
      }

      int needed = getCopyBufferAllocationSize(copyRanges, Math.min(copyBufferSize, REUSABLE_COPY_BUF_SIZE));
      byte[] copyBuffer = getReusableCopyBuffer(needed);
      for (RapidsInputFile.CopyRange range : copyRanges) {
        long inOff = range.getInputOffset();
        if (in.getPos() != inOff) {
          in.seek(inOff);
        }
        long outOff = range.getOutputOffset();
        long left = range.getLength();
        while (left > 0) {
          int toRead = (int) Math.min(left, copyBuffer.length);
          readStreamFully(in, copyBuffer, 0, toRead);
          output.setBytes(outOff, copyBuffer, 0, toRead);
          outOff += toRead;
          left -= toRead;
        }
      }
    }
  }

  static int getCopyBufferAllocationSize(
      List<RapidsInputFile.CopyRange> copyRanges, int copyBufferSize) {
    long maxRangeLength = 0;
    for (RapidsInputFile.CopyRange copyRange : copyRanges) {
      maxRangeLength = Math.max(maxRangeLength, copyRange.getLength());
      if (maxRangeLength >= copyBufferSize) {
        return copyBufferSize;
      }
    }
    return (int) maxRangeLength;
  }
}
