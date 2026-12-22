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

import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;

/**
 * JNI bridge for Partition-Aware Batched GPU shuffle compression / decompression (GCP1 wire format).
 * Loads libgpucomp_shuffle_jni.so from classpath resource `aarch64/Linux/libgpucomp_shuffle_jni.so`
 * or `java.library.path`.
 */
public final class GpuCompShuffleJni {
  public static final int MAGIC = 0x47435031; // "GCP1"
  public static final int PART_HEADER_BYTES = 24;
  public static final int COL_DESC_BYTES = 32;

  public static final int TYPE_FIXED8  = 0;
  public static final int TYPE_FIXED16 = 1;
  public static final int TYPE_FIXED32 = 2;
  public static final int TYPE_FIXED64 = 3;
  public static final int TYPE_FLOAT32 = 4;
  public static final int TYPE_FLOAT64 = 5;
  public static final int TYPE_DEC128  = 6;
  public static final int TYPE_STRING  = 7;

  public static final int VALID_ALL_VALID = 0;
  public static final int VALID_ALL_NULL  = 1;
  public static final int VALID_RAW_BITS  = 2;

  private static final boolean LOADED;

  static {
    boolean ok = false;
    try {
      String arch = System.getProperty("os.arch", "x86_64");
      String dirArch = ("amd64".equals(arch) || "x86_64".equals(arch)) ? "x86_64" : arch;
      String resPath = "/" + dirArch + "/Linux/libgpucomp_shuffle_jni.so";
      try (InputStream in = GpuCompShuffleJni.class.getResourceAsStream(resPath)) {
        if (in != null) {
          File tmp = File.createTempFile("libgpucomp_shuffle_jni_", ".so");
          tmp.deleteOnExit();
          try (FileOutputStream fos = new FileOutputStream(tmp)) {
            byte[] buf = new byte[65536];
            int n;
            while ((n = in.read(buf)) > 0) {
              fos.write(buf, 0, n);
            }
          }
          System.load(tmp.getAbsolutePath());
          ok = true;
        }
      }
      if (!ok) {
        System.loadLibrary("gpucomp_shuffle_jni");
        ok = true;
      }
    } catch (Throwable t) {
      ok = false;
    }
    LOADED = ok;
    if (ok) {
      com.nvidia.spark.rapids.fileio.hadoop.HadoopInputFile.registerPosixReader(
          new com.nvidia.spark.rapids.fileio.hadoop.HadoopInputFile.PosixRangeReader() {
            @Override
            public int readTail(String path, long offset, int len, byte[] dst) {
              return posixReadTail(path, offset, len, dst);
            }
            @Override
            public int readRangesToAddr(
                String path, long[] inOffs, long[] lens, long[] outOffs, int count, long baseAddr) {
              return posixReadRangesToAddr(path, inOffs, lens, outOffs, count, baseAddr);
            }
          });
    }
  }

  private GpuCompShuffleJni() {}

  public static boolean isAvailable() {
    return LOADED;
  }

  public static native long maxCompressedBatchBytes(
      int[] colTypes,
      byte[] colHasValid,
      int[] partRowCounts,
      long[] colTotalCharBytes);

  public static native int compressPartitionedBatch(
      int[] colTypes,
      byte[] colHasValid,
      long[] colDataPtrs,
      long[] colValidPtrs,
      long[] colOffsetsPtrs,
      int[] partStartRows,
      int[] partRowCounts,
      long dOutPtr,
      long outCapacity,
      long[] outPartByteOffsets,
      long cudaStreamHandle);

  public static native int fusedPartitionAndCompressBatch(
      int[] colTypes,
      byte[] colHasValid,
      long[] colDataPtrs,
      long[] colValidPtrs,
      long[] colOffsetsPtrs,
      long[] colTotalCharBytes,
      int numRows,
      int numParts,
      long dPartIdsPtr,
      int[] outMeta,
      int[] outPartIds,
      int[] outPartRowCounts,
      long[] outPartByteOffsets,
      long cudaStreamHandle);

  public static native int copyPackedToHost(
      long hDstPtr,
      long nbytes,
      long cudaStreamHandle);

  public static native int posixReadToAddr(
      String path,
      long offset,
      int len,
      long dstAddr);

  public static native int posixReadToDirectBuf(
      String path,
      long offset,
      int len,
      java.nio.ByteBuffer dstDirectBuf,
      int dstPos);

  public static native int posixReadTail(
      String path,
      long offset,
      int len,
      byte[] dst);

  public static native int posixReadRangesToAddr(
      String path,
      long[] inOffs,
      long[] lens,
      long[] outOffs,
      int count,
      long hmbBaseAddr);

  public static native int copyHostBlocksToDevice(
      long dDstPtr,
      long[] srcAddrs,
      long[] dstOffs,
      long[] lens,
      int numBlocks,
      long cudaStreamHandle);

  public static native int decompressCoalescedBatch(
      int[] colTypes,
      byte[] colHasValid,
      long[] outDataPtrs,
      long[] outValidPtrs,
      long[] outOffsetsPtrs,
      int numBlocks,
      int totalRows,
      long dInPtr,
      long[] blockByteOffsets,
      long[] blockRowOffsets,
      long[] strCharOffsets,
      long cudaStreamHandle);
}
