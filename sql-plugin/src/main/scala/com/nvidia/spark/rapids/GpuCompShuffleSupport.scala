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
package com.nvidia.spark.rapids

import java.io.{DataInputStream, EOFException, InputStream, IOException}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.Optional

import scala.collection.mutable.ArrayBuffer

import ai.rapids.cudf.{ColumnVector => CudfColumnVector, Cuda,
  DeviceMemoryBuffer, HostMemoryBuffer}
import com.nvidia.spark.rapids.Arm.{closeOnExcept, withResource}
import com.nvidia.spark.rapids.RapidsPluginImplicits._
import com.nvidia.spark.rapids.RmmRapidsRetryIterator.withRetryNoSplit

import org.apache.spark.TaskContext
import org.apache.spark.sql.rapids.GpuTaskMetrics
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}

final class GpuCompOomFallbackException(val rc: Int) extends RuntimeException

trait DataSizeRecorder {
  def recordDataSize(bytes: Long): Unit
}

/** Implemented by zero-copy shuffle read streams that can detect & passthrough raw GCP1 blocks. */
trait GpuCompBlockDetectable extends DirectKudoInputStreams.HostBufferReadable {
  @throws(classOf[IOException])
  def isGpuCompBlock(): Boolean

  def supportsMixedGpuCompRecords(): Boolean = false

  @throws(classOf[IOException])
  def probeNextRecord(): Int = if (isGpuCompBlock()) 1 else -1
}

/** Map-side slice of the single GPU-compressed D2H HostMemoryBuffer for one partition. */
final class GpuCompSerializedColumnVector(
    val hostBuf: HostMemoryBuffer,
    val startOffset: Int,
    val endOffset: Int,
    val uncompressedBytes: Long) extends ColumnVector(NullType) {
  def length: Int = endOffset - startOffset
  override def close(): Unit = hostBuf.close()
  override def hasNull: Boolean = false
  override def numNulls(): Int = 0
  override def isNullAt(rowId: Int): Boolean = false
  override def getBoolean(rowId: Int): Boolean = throw new UnsupportedOperationException
  override def getByte(rowId: Int): Byte = throw new UnsupportedOperationException
  override def getShort(rowId: Int): Short = throw new UnsupportedOperationException
  override def getInt(rowId: Int): Int = throw new UnsupportedOperationException
  override def getLong(rowId: Int): Long = throw new UnsupportedOperationException
  override def getFloat(rowId: Int): Float = throw new UnsupportedOperationException
  override def getDouble(rowId: Int): Double = throw new UnsupportedOperationException
  override def getArray(rowId: Int): org.apache.spark.sql.vectorized.ColumnarArray =
    throw new UnsupportedOperationException
  override def getMap(rowId: Int): org.apache.spark.sql.vectorized.ColumnarMap =
    throw new UnsupportedOperationException
  override def getDecimal(rowId: Int, precision: Int, scale: Int): Decimal =
    throw new UnsupportedOperationException
  override def getUTF8String(rowId: Int): org.apache.spark.unsafe.types.UTF8String =
    throw new UnsupportedOperationException
  override def getBinary(rowId: Int): Array[Byte] = throw new UnsupportedOperationException
  override def getChild(ordinal: Int): ColumnVector = throw new UnsupportedOperationException
}

object GpuCompSerializedColumnVector {
  def incRefCount(batch: ColumnarBatch): ColumnarBatch = {
    val v = batch.column(0).asInstanceOf[GpuCompSerializedColumnVector]
    v.hostBuf.incRefCount()
    batch
  }
  def getTotalHostMemoryUsed(batch: ColumnarBatch): Long = {
    batch.column(0).asInstanceOf[GpuCompSerializedColumnVector].length.toLong
  }
}

/** Reduce-side container for one GPU-compressed GCP1 partition record held in HostMemoryBuffer. */
final class GpuCompTableColumn(
    val buffer: HostMemoryBuffer,
    val numRows: Int,
    val numCols: Int,
    val compBytes: Int,
    val estUncompressedBytes: Long) extends ColumnVector(NullType) {
  override def close(): Unit = buffer.close()
  override def hasNull: Boolean = false
  override def numNulls(): Int = 0
  override def isNullAt(rowId: Int): Boolean = false
  override def getBoolean(rowId: Int): Boolean = throw new UnsupportedOperationException
  override def getByte(rowId: Int): Byte = throw new UnsupportedOperationException
  override def getShort(rowId: Int): Short = throw new UnsupportedOperationException
  override def getInt(rowId: Int): Int = throw new UnsupportedOperationException
  override def getLong(rowId: Int): Long = throw new UnsupportedOperationException
  override def getFloat(rowId: Int): Float = throw new UnsupportedOperationException
  override def getDouble(rowId: Int): Double = throw new UnsupportedOperationException
  override def getArray(rowId: Int): org.apache.spark.sql.vectorized.ColumnarArray =
    throw new UnsupportedOperationException
  override def getMap(rowId: Int): org.apache.spark.sql.vectorized.ColumnarMap =
    throw new UnsupportedOperationException
  override def getDecimal(rowId: Int, precision: Int, scale: Int): Decimal =
    throw new UnsupportedOperationException
  override def getUTF8String(rowId: Int): org.apache.spark.unsafe.types.UTF8String =
    throw new UnsupportedOperationException
  override def getBinary(rowId: Int): Array[Byte] = throw new UnsupportedOperationException
  override def getChild(ordinal: Int): ColumnVector = throw new UnsupportedOperationException
}

/** Reduce-side iterator reading GCP1 records into HostMemoryBuffer (0 CPU decomp). */
final class GpuCompSerializedBatchIterator(
    in: InputStream,
    directReadable: DirectKudoInputStreams.HostBufferReadable,
    taskSlabPool: DirectKudoInputStreams.ReaderSlabPool,
    deserTime: GpuMetric,
    closeOnEof: Boolean = true) extends BaseSerializedTableIterator {
  private val hdrBytes = new Array[Byte](GpuCompShuffleJni.PART_HEADER_BYTES)
  private var hasPendingHdr = false
  private var nextNumRows = 0
  private var nextNumCols = 0
  private var nextTotalBytes = 0
  private var nextDecodedBytes = 0L
  private var streamClosed = false

  private def readFully(buf: Array[Byte], off: Int, len: Int): Int = {
    var got = 0
    while (got < len) {
      val n = in.read(buf, off + got, len - got)
      if (n < 0) return got
      got += n
    }
    got
  }

  private def readIntLE(b: Array[Byte], off: Int): Int =
    (b(off) & 0xFF) | ((b(off + 1) & 0xFF) << 8) |
      ((b(off + 2) & 0xFF) << 16) | ((b(off + 3) & 0xFF) << 24)

  override def peekNextBatchSize(): Option[Long] = deserTime.ns {
    if (streamClosed) {
      None
    } else if (hasPendingHdr) {
      Some(nextTotalBytes.toLong)
    } else {
      val got = readFully(hdrBytes, 0, GpuCompShuffleJni.PART_HEADER_BYTES)
      if (got == 0) {
        streamClosed = true
        if (closeOnEof) {
          in.close()
        }
        None
      } else if (got < GpuCompShuffleJni.PART_HEADER_BYTES) {
        throw new EOFException(s"Truncated GCP1 header: got $got bytes")
      } else {
        val magic = readIntLE(hdrBytes, 0)
        if (magic != GpuCompShuffleJni.MAGIC) {
          throw new IOException(f"Corrupt GCP1 stream magic: 0x$magic%08x")
        }
        nextNumRows = readIntLE(hdrBytes, 4)
        nextNumCols = readIntLE(hdrBytes, 8)
        nextTotalBytes = readIntLE(hdrBytes, 12)
        nextDecodedBytes = Integer.toUnsignedLong(readIntLE(hdrBytes, 16))
        if (nextTotalBytes < GpuCompShuffleJni.PART_HEADER_BYTES) {
          throw new IOException(s"Invalid GCP1 totalBytes: $nextTotalBytes")
        }
        hasPendingHdr = true
        Some(nextTotalBytes.toLong)
      }
    }
  }

  override def hasNext: Boolean = {
    peekNextBatchSize()
    hasPendingHdr
  }

  override def next(): (Int, ColumnarBatch) = deserTime.ns {
    if (!hasNext) {
      throw new NoSuchElementException("End of GCP1 stream")
    }
    val totalBytes = nextTotalBytes
    val numRows = nextNumRows
    val numCols = nextNumCols
    val decodedBytes = nextDecodedBytes
    hasPendingHdr = false

    val buffer = {
      val sliced = if (taskSlabPool != null) {
        withRetryNoSplit[HostMemoryBuffer] { taskSlabPool.trySlice(totalBytes) }
      } else null
      if (sliced != null) sliced
      else withRetryNoSplit[HostMemoryBuffer] { HostMemoryBuffer.allocate(totalBytes, false) }
    }
    closeOnExcept(buffer) { _ =>
      buffer.setBytes(0L, hdrBytes, 0, GpuCompShuffleJni.PART_HEADER_BYTES)
      val bodyLen = totalBytes - GpuCompShuffleJni.PART_HEADER_BYTES
      if (bodyLen > 0) {
        directReadable.readFullyIntoHostBuffer(buffer, GpuCompShuffleJni.PART_HEADER_BYTES, bodyLen)
      }
      val estUncomp = if (decodedBytes > 0L) {
        decodedBytes
      } else {
        math.max(totalBytes.toLong * 3L, numRows.toLong * math.max(1, numCols) * 8L)
      }
      val col = new GpuCompTableColumn(buffer, numRows, numCols, totalBytes, estUncomp)
      (0, new ColumnarBatch(Array(col), numRows))
    }
  }
}

final class MixedGpuCompOrKudoBatchIterator(
    in: InputStream,
    dIn: DataInputStream,
    detectable: GpuCompBlockDetectable,
    directReadable: Option[DirectKudoInputStreams.HostBufferReadable],
    taskSlabPool: DirectKudoInputStreams.ReaderSlabPool,
    deserTime: GpuMetric) extends BaseSerializedTableIterator {
  private var activeKind = 0
  private var streamClosed = false
  private var gpuCompIter: GpuCompSerializedBatchIterator = _
  private var kudoIter: KudoSerializedBatchIterator = _

  private def getGpuCompIter(): GpuCompSerializedBatchIterator = {
    if (gpuCompIter == null) {
      val reader = directReadable.getOrElse(detectable)
      gpuCompIter = new GpuCompSerializedBatchIterator(
        in, reader, taskSlabPool, deserTime, closeOnEof = false)
    }
    gpuCompIter
  }

  private def getKudoIter(): KudoSerializedBatchIterator = {
    if (kudoIter == null) {
      kudoIter = new KudoSerializedBatchIterator(
        dIn, deserTime, directReadable, taskSlabPool, closeOnEof = false)
    }
    kudoIter
  }

  private def closeStream(): Unit = {
    if (!streamClosed) {
      streamClosed = true
      activeKind = 0
      try {
        if (kudoIter != null) {
          kudoIter.closeResources()
        }
      } finally {
        dIn.close()
      }
    }
  }

  override def peekNextBatchSize(): Option[Long] = {
    if (streamClosed) {
      None
    } else if (activeKind == 1) {
      getGpuCompIter().peekNextBatchSize()
    } else if (activeKind == -1) {
      getKudoIter().peekNextBatchSize()
    } else {
      val kind = detectable.probeNextRecord()
      if (kind == 1) {
        activeKind = 1
        getGpuCompIter().peekNextBatchSize()
      } else if (kind == -1) {
        activeKind = -1
        val sz = getKudoIter().peekNextBatchSize()
        if (sz.isEmpty) {
          closeStream()
        }
        sz
      } else {
        closeStream()
        None
      }
    }
  }

  override def hasNext: Boolean = peekNextBatchSize().isDefined

  override def next(): (Int, ColumnarBatch) = {
    if (!hasNext) {
      throw new NoSuchElementException("End of shuffle stream")
    }
    val kind = activeKind
    try {
      if (kind == 1) {
        getGpuCompIter().next()
      } else {
        getKudoIter().next()
      }
    } finally {
      activeKind = 0
    }
  }
}

/** Pre-staged compressed host batch on Reduce side (assembled OUTSIDE GpuSemaphore). */
final class GpuCompStagedBatch(
    val hostCompBuf: HostMemoryBuffer,
    val totalCompBytes: Long,
    val numBlocks: Int,
    val totalRows: Int,
    val numCols: Int,
    val blockByteOffsets: Array[Long],
    val blockRowOffsets: Array[Long],
    val strCharOffsets: Array[Long],
    val colNullCounts: Array[Long],
    val colHasValid: Array[Byte],
    val colTypes: Array[Int],
    val srcBufs: Array[HostMemoryBuffer] = null,
    val srcAddrs: Array[Long] = null,
    val srcLens: Array[Long] = null) extends AutoCloseable {
  override def close(): Unit = {
    if (hostCompBuf != null) {
      hostCompBuf.close()
    }
    if (srcBufs != null) {
      var i = 0
      val n = srcBufs.length
      while (i < n) {
        val sb = srcBufs(i)
        if (sb != null) {
          sb.close()
        }
        i += 1
      }
    }
  }
}

object GpuCompShuffleSupport {
  val isEnabled: Boolean =
    GpuCompShuffleJni.isAvailable() &&
      !java.lang.Boolean.getBoolean("rapids.shuffle.gpuComp.disabled")

  def sparkTypeToGcsType(dt: DataType): Int = dt match {
    case BooleanType | ByteType => GpuCompShuffleJni.TYPE_FIXED8
    case ShortType => GpuCompShuffleJni.TYPE_FIXED16
    case IntegerType | DateType => GpuCompShuffleJni.TYPE_FIXED32
    case LongType | TimestampType => GpuCompShuffleJni.TYPE_FIXED64
    case FloatType => GpuCompShuffleJni.TYPE_FLOAT32
    case DoubleType => GpuCompShuffleJni.TYPE_FLOAT64
    case d: DecimalType =>
      if (d.precision <= 9) GpuCompShuffleJni.TYPE_FIXED32
      else if (d.precision <= 18) GpuCompShuffleJni.TYPE_FIXED64
      else GpuCompShuffleJni.TYPE_DEC128
    case StringType => GpuCompShuffleJni.TYPE_STRING
    case _ => -1
  }

  def canCompressBatch(batch: ColumnarBatch): Boolean = {
    val nCols = batch.numCols()
    if (nCols <= 0 || batch.numRows() <= 0) {
      false
    } else {
      var i = 0
      var ok = true
      while (i < nCols && ok) {
        batch.column(i) match {
          case gcv: GpuColumnVector =>
            if (sparkTypeToGcsType(gcv.dataType()) < 0) {
              ok = false
            }
          case _ =>
            ok = false
        }
        i += 1
      }
      ok
    }
  }

  def fusedPartitionAndCompressOnGpu(
      batch: ColumnarBatch,
      partIds: CudfColumnVector,
      numPartitions: Int,
      d2hCopyTime: GpuMetric): Array[(ColumnarBatch, Int)] = {
    val numRows = batch.numRows()
    val numCols = batch.numCols()
    if (numRows <= 0 || numCols <= 0) {
      withResource(partIds) { _ =>
        withResource(batch) { _ =>
          GpuSemaphore.releaseIfNecessary(TaskContext.get())
          return Array.empty
        }
      }
    }
    val outMeta = new Array[Int](1)
    val outPartIds = new Array[Int](numPartitions)
    val outPartRowCounts = new Array[Int](numPartitions)
    val outPartByteOffsets = new Array[Long](numPartitions + 1)
    var fixedBytesPerRow = 0L
    var totalStrBytesAll = 0L

    val hostBuf: HostMemoryBuffer = withResource(partIds) { pids =>
      withResource(batch) { cb =>
        val colTypes = new Array[Int](numCols)
        val colHasValid = new Array[Byte](numCols)
        val colDataPtrs = new Array[Long](numCols)
        val colValidPtrs = new Array[Long](numCols)
        val colOffsetsPtrs = new Array[Long](numCols)
        val colTotalCharBytes = new Array[Long](numCols)

        var c = 0
        while (c < numCols) {
          val gcv = cb.column(c).asInstanceOf[GpuColumnVector]
          val cv = gcv.getBase
          val gcsType = sparkTypeToGcsType(gcv.dataType())
          colTypes(c) = gcsType
          gcsType match {
            case GpuCompShuffleJni.TYPE_FIXED8 => fixedBytesPerRow += 1L
            case GpuCompShuffleJni.TYPE_FIXED16 => fixedBytesPerRow += 2L
            case GpuCompShuffleJni.TYPE_FIXED32 | GpuCompShuffleJni.TYPE_FLOAT32 =>
              fixedBytesPerRow += 4L
            case GpuCompShuffleJni.TYPE_FIXED64 | GpuCompShuffleJni.TYPE_FLOAT64 =>
              fixedBytesPerRow += 8L
            case GpuCompShuffleJni.TYPE_DEC128 => fixedBytesPerRow += 16L
            case GpuCompShuffleJni.TYPE_STRING => fixedBytesPerRow += 4L
          }
          val nc = cv.getNullCount
          val validBuf = cv.getValid
          if (nc > 0 && validBuf != null) {
            colHasValid(c) = 1.toByte
            colValidPtrs(c) = validBuf.getAddress
          } else {
            colHasValid(c) = 0.toByte
            colValidPtrs(c) = 0L
          }
          val dataBuf = cv.getData
          colDataPtrs(c) = if (dataBuf != null) dataBuf.getAddress else 0L
          if (gcsType == GpuCompShuffleJni.TYPE_STRING) {
            val offBuf = cv.getOffsets
            colOffsetsPtrs(c) = if (offBuf != null) offBuf.getAddress else 0L
            val cbytes = if (dataBuf != null) dataBuf.getLength else 0L
            colTotalCharBytes(c) = cbytes
            totalStrBytesAll += cbytes
          } else {
            colOffsetsPtrs(c) = 0L
            colTotalCharBytes(c) = 0L
          }
          c += 1
        }

        val pidData = pids.getData
        val rc = GpuCompShuffleJni.fusedPartitionAndCompressBatch(
          colTypes, colHasValid, colDataPtrs, colValidPtrs, colOffsetsPtrs, colTotalCharBytes,
          numRows, numPartitions, pidData.getAddress,
          outMeta, outPartIds, outPartRowCounts, outPartByteOffsets,
          Cuda.DEFAULT_STREAM.getStream)
        if (rc != 0) {
          if (rc == 2 || rc == 10) {
            throw new GpuCompOomFallbackException(rc)
          }
          throw new RuntimeException(
            s"GpuCompShuffleJni.fusedPartitionAndCompressBatch failed rc=$rc")
        }
        val numNonEmpty = outMeta(0)
        if (numNonEmpty == 0) {
          null
        } else {
          val totalCompBytes = outPartByteOffsets(numNonEmpty)
          require(totalCompBytes <= Int.MaxValue,
            s"GPU-compressed shuffle batch ($totalCompBytes B) exceeds 2 GiB")
          NvtxIdWithMetrics(NvtxRegistry.PARTITION_D2H, d2hCopyTime) {
            val taskMetrics = GpuTaskMetrics.getRegisteredOrNull
            closeOnExcept(HostAlloc.alloc(totalCompBytes, true, taskMetrics)) { hBuf =>
              val crc = GpuCompShuffleJni.copyPackedToHost(
                hBuf.getAddress, totalCompBytes, Cuda.DEFAULT_STREAM.getStream)
              if (crc != 0) {
                throw new RuntimeException(s"GpuCompShuffleJni.copyPackedToHost failed rc=$crc")
              }
              hBuf
            }
          }
        }
      }
    }

    GpuSemaphore.releaseIfNecessary(TaskContext.get())
    val numNonEmpty = outMeta(0)
    if (hostBuf == null || numNonEmpty == 0) {
      return Array.empty
    }

    val avgStrBytesPerRow = if (numRows > 0) totalStrBytesAll.toDouble / numRows.toDouble else 0.0
    withResource(hostBuf) { _ =>
      val out = new Array[(ColumnarBatch, Int)](numNonEmpty)
      var m = 0
      try {
        while (m < numNonEmpty) {
          hostBuf.incRefCount()
          val sOff = outPartByteOffsets(m).toInt
          val eOff = outPartByteOffsets(m + 1).toInt
          val rowsM = outPartRowCounts(m)
          val estUncomp = math.max(
            (eOff - sOff).toLong,
            rowsM.toLong * fixedBytesPerRow + math.ceil(rowsM * avgStrBytesPerRow).toLong)
          val v = new GpuCompSerializedColumnVector(hostBuf, sOff, eOff, estUncomp)
          val cb = new ColumnarBatch(Array(v), rowsM)
          out(m) = (cb, outPartIds(m))
          m += 1
        }
        out
      } catch {
        case t: Throwable =>
          var k = 0
          while (k < m) {
            if (out(k) != null && out(k)._1 != null) out(k)._1.close()
            k += 1
          }
          throw t
      }
    }
  }

  def canCompress(partitionColumns: Array[GpuColumnVector]): Boolean = {
    if (partitionColumns == null || partitionColumns.isEmpty) return false
    var i = 0
    while (i < partitionColumns.length) {
      if (sparkTypeToGcsType(partitionColumns(i).dataType()) < 0) return false
      i += 1
    }
    true
  }

  /**
   * Map-side: Compress all non-empty partitions of partitioned GPU columns on GPU,
   * perform ONE compressed async D2H, release GpuSemaphore, and return ref-counted slices.
   */
  def sliceAndCompressOnGpu(
      numRows: Int,
      numPartitions: Int,
      partitionIndexes: Array[Int],
      partitionColumns: Array[GpuColumnVector],
      d2hCopyTime: GpuMetric): Array[(ColumnarBatch, Int)] = {
    val numCols = partitionColumns.length
    // Identify non-empty partitions
    val nonEmptyPartIds = new ArrayBuffer[Int](numPartitions)
    val startRowsBuf = new ArrayBuffer[Int](numPartitions)
    val rowCountsBuf = new ArrayBuffer[Int](numPartitions)
    var p = 0
    while (p < numPartitions) {
      val s = partitionIndexes(p)
      val e = if (p + 1 < numPartitions) partitionIndexes(p + 1) else numRows
      val cnt = e - s
      if (cnt > 0) {
        nonEmptyPartIds += p
        startRowsBuf += s
        rowCountsBuf += cnt
      }
      p += 1
    }
    val numNonEmpty = nonEmptyPartIds.length
    if (numNonEmpty == 0) {
      partitionColumns.safeClose()
      GpuSemaphore.releaseIfNecessary(TaskContext.get())
      return Array.empty
    }

    val partStartRows = startRowsBuf.toArray
    val partRowCounts = rowCountsBuf.toArray
    val partByteOffsets = new Array[Long](numNonEmpty + 1)
    var fixedBytesPerRow = 0L
    var totalStrBytesAll = 0L

    val hostBuf: HostMemoryBuffer = withResource(partitionColumns) { cols =>
      val colTypes = new Array[Int](numCols)
      val colHasValid = new Array[Byte](numCols)
      val colDataPtrs = new Array[Long](numCols)
      val colValidPtrs = new Array[Long](numCols)
      val colOffsetsPtrs = new Array[Long](numCols)
      val colTotalCharBytes = new Array[Long](numCols)

      var c = 0
      while (c < numCols) {
        val gcv = cols(c)
        val cv = gcv.getBase
        val gcsType = sparkTypeToGcsType(gcv.dataType())
        colTypes(c) = gcsType
        gcsType match {
          case GpuCompShuffleJni.TYPE_FIXED8 => fixedBytesPerRow += 1L
          case GpuCompShuffleJni.TYPE_FIXED16 => fixedBytesPerRow += 2L
          case GpuCompShuffleJni.TYPE_FIXED32 | GpuCompShuffleJni.TYPE_FLOAT32 =>
            fixedBytesPerRow += 4L
          case GpuCompShuffleJni.TYPE_FIXED64 | GpuCompShuffleJni.TYPE_FLOAT64 =>
            fixedBytesPerRow += 8L
          case GpuCompShuffleJni.TYPE_DEC128 => fixedBytesPerRow += 16L
          case GpuCompShuffleJni.TYPE_STRING => fixedBytesPerRow += 4L
        }
        val nc = cv.getNullCount
        val validBuf = cv.getValid
        if (nc > 0 && validBuf != null) {
          colHasValid(c) = 1.toByte
          colValidPtrs(c) = validBuf.getAddress
        } else {
          colHasValid(c) = 0.toByte
          colValidPtrs(c) = 0L
        }
        val dataBuf = cv.getData
        colDataPtrs(c) = if (dataBuf != null) dataBuf.getAddress else 0L
        if (gcsType == GpuCompShuffleJni.TYPE_STRING) {
          val offBuf = cv.getOffsets
          colOffsetsPtrs(c) = if (offBuf != null) offBuf.getAddress else 0L
          val cb = if (dataBuf != null) dataBuf.getLength else 0L
          colTotalCharBytes(c) = cb
          totalStrBytesAll += cb
        } else {
          colOffsetsPtrs(c) = 0L
          colTotalCharBytes(c) = 0L
        }
        c += 1
      }

      val maxBytes = GpuCompShuffleJni.maxCompressedBatchBytes(
        colTypes, colHasValid, partRowCounts, colTotalCharBytes)

      // Zero-RMM Map output: pass dOutPtr=0L so C++ packs into reusable thread-local tl_packed!
      val rc = GpuCompShuffleJni.compressPartitionedBatch(
        colTypes, colHasValid, colDataPtrs, colValidPtrs, colOffsetsPtrs,
        partStartRows, partRowCounts,
        0L, maxBytes, partByteOffsets, Cuda.DEFAULT_STREAM.getStream)
      if (rc != 0) {
        if (rc == 2 || rc == 10) {
            throw new GpuCompOomFallbackException(rc)
          }
          throw new RuntimeException(s"GpuCompShuffleJni.compressPartitionedBatch failed rc=$rc")
      }
      val totalCompBytes = partByteOffsets(numNonEmpty)
      require(totalCompBytes <= Int.MaxValue,
        s"GPU-compressed shuffle batch ($totalCompBytes B) exceeds 2 GiB")

      NvtxIdWithMetrics(NvtxRegistry.PARTITION_D2H, d2hCopyTime) {
        val taskMetrics = GpuTaskMetrics.getRegisteredOrNull
        closeOnExcept(HostAlloc.alloc(totalCompBytes, true, taskMetrics)) { hBuf =>
          val crc = GpuCompShuffleJni.copyPackedToHost(
            hBuf.getAddress, totalCompBytes, Cuda.DEFAULT_STREAM.getStream)
          if (crc != 0) {
            throw new RuntimeException(s"GpuCompShuffleJni.copyPackedToHost failed rc=$crc")
          }
          hBuf
        }
      }
    }

    GpuSemaphore.releaseIfNecessary(TaskContext.get())

    // Wrap each non-empty partition as a zero-copy ref-counted slice of hostBuf
    val avgStrBytesPerRow = if (numRows > 0) totalStrBytesAll.toDouble / numRows.toDouble else 0.0
    withResource(hostBuf) { _ =>
      val out = new Array[(ColumnarBatch, Int)](numNonEmpty)
      var m = 0
      try {
        while (m < numNonEmpty) {
          hostBuf.incRefCount()
          val sOff = partByteOffsets(m).toInt
          val eOff = partByteOffsets(m + 1).toInt
          val rowsM = partRowCounts(m)
          val estUncomp = math.max(
            (eOff - sOff).toLong,
            rowsM.toLong * fixedBytesPerRow + math.ceil(rowsM * avgStrBytesPerRow).toLong)
          val v = new GpuCompSerializedColumnVector(hostBuf, sOff, eOff, estUncomp)
          val cb = new ColumnarBatch(Array(v), rowsM)
          out(m) = (cb, nonEmptyPartIds(m))
          m += 1
        }
        out
      } catch {
        case t: Throwable =>
          var k = 0
          while (k < m) {
            try out(k)._1.close() catch { case _: Throwable => }
            k += 1
          }
          throw t
      }
    }
  }

  /**
   * Reduce-side (OUTSIDE GpuSemaphore): pack B compressed GCP1 blocks into one 8-byte-aligned
   * pinned HostMemoryBuffer and extract exact row/null/string-char offsets from block headers.
   */
  def stageCompressedToHost(
      cols: Array[GpuCompTableColumn],
      dataTypes: Array[DataType]): GpuCompStagedBatch = {
    val numBlocks = cols.length
    val numCols = dataTypes.length
    val colTypes = new Array[Int](numCols)
    var c = 0
    while (c < numCols) {
      colTypes(c) = sparkTypeToGcsType(dataTypes(c))
      c += 1
    }
    val blockByteOffsets = new Array[Long](numBlocks + 1)
    val blockRowOffsets = new Array[Long](numBlocks + 1)
    val strCharOffsets = new Array[Long](numCols * (numBlocks + 1))
    val colNullCounts = new Array[Long](numCols)
    val colHasValid = new Array[Byte](numCols)

    var totalBytes = 0L
    var totalRows = 0L
    var b = 0
    while (b < numBlocks) {
      val col = cols(b)
      blockByteOffsets(b) = totalBytes
      blockRowOffsets(b) = totalRows
      val padded = (col.compBytes.toLong + 7L) & ~7L
      totalBytes += padded
      totalRows += col.numRows.toLong
      b += 1
    }
    blockByteOffsets(numBlocks) = totalBytes
    blockRowOffsets(numBlocks) = totalRows
    require(totalRows <= Int.MaxValue, s"Coalesced batch rows $totalRows exceeds Int.MaxValue")

    val descRegionLen = GpuCompShuffleJni.PART_HEADER_BYTES +
      numCols * GpuCompShuffleJni.COL_DESC_BYTES
    val hdrScratch = new Array[Byte](descRegionLen)
    val bb = ByteBuffer.wrap(hdrScratch).order(ByteOrder.LITTLE_ENDIAN)

    if (numBlocks > 0 && (numBlocks <= 64 || totalBytes >= numBlocks.toLong * 65536L)) {
      // Zero-copy staging: retain ref-counted source HostMemoryBuffers & DMA directly to dCompIn!
      val srcBufs = new Array[HostMemoryBuffer](numBlocks)
      val srcAddrs = new Array[Long](numBlocks)
      val srcLens = new Array[Long](numBlocks)
      var retained = 0
      try {
        b = 0
        while (b < numBlocks) {
          val col = cols(b)
          val buf = col.buffer
          buf.incRefCount()
          srcBufs(b) = buf
          srcAddrs(b) = buf.getAddress
          srcLens(b) = col.compBytes.toLong
          retained = b + 1
          buf.getBytes(hdrScratch, 0, 0L, descRegionLen)
          var ci = 0
          while (ci < numCols) {
            val dBase = GpuCompShuffleJni.PART_HEADER_BYTES + ci * GpuCompShuffleJni.COL_DESC_BYTES
            val validMode = hdrScratch(dBase + 1) & 0xFF
            val nullCnt = bb.getInt(dBase + 4).toLong & 0xFFFFFFFFL
            val extraBytes = bb.getInt(dBase + 28).toLong & 0xFFFFFFFFL
            if (validMode != GpuCompShuffleJni.VALID_ALL_VALID) {
              colHasValid(ci) = 1.toByte
            }
            colNullCounts(ci) += nullCnt
            if (colTypes(ci) == GpuCompShuffleJni.TYPE_STRING) {
              val rowBase = ci * (numBlocks + 1)
              strCharOffsets(rowBase + b + 1) = strCharOffsets(rowBase + b) + extraBytes
            }
            ci += 1
          }
          b += 1
        }
        new GpuCompStagedBatch(
          null, totalBytes, numBlocks, totalRows.toInt, numCols,
          blockByteOffsets, blockRowOffsets, strCharOffsets, colNullCounts, colHasValid, colTypes,
          srcBufs, srcAddrs, srcLens)
      } catch {
        case t: Throwable =>
          var k = 0
          while (k < retained) {
            try srcBufs(k).close() catch { case _: Throwable => }
            k += 1
          }
          throw t
      }
    } else {
      val hostCompBuf = withRetryNoSplit[HostMemoryBuffer] {
        HostMemoryBuffer.allocate(math.max(8L, totalBytes))
      }
      closeOnExcept(hostCompBuf) { _ =>
        b = 0
        while (b < numBlocks) {
          val col = cols(b)
          val dstOff = blockByteOffsets(b)
          hostCompBuf.copyFromHostBuffer(dstOff, col.buffer, 0L, col.compBytes.toLong)
          col.buffer.getBytes(hdrScratch, 0, 0L, descRegionLen)
          var ci = 0
          while (ci < numCols) {
            val dBase = GpuCompShuffleJni.PART_HEADER_BYTES + ci * GpuCompShuffleJni.COL_DESC_BYTES
            val validMode = hdrScratch(dBase + 1) & 0xFF
            val nullCnt = bb.getInt(dBase + 4).toLong & 0xFFFFFFFFL
            val extraBytes = bb.getInt(dBase + 28).toLong & 0xFFFFFFFFL
            if (validMode != GpuCompShuffleJni.VALID_ALL_VALID) {
              colHasValid(ci) = 1.toByte
            }
            colNullCounts(ci) += nullCnt
            if (colTypes(ci) == GpuCompShuffleJni.TYPE_STRING) {
              val rowBase = ci * (numBlocks + 1)
              strCharOffsets(rowBase + b + 1) = strCharOffsets(rowBase + b) + extraBytes
            }
            ci += 1
          }
          b += 1
        }
        new GpuCompStagedBatch(
          hostCompBuf, totalBytes, numBlocks, totalRows.toInt, numCols,
          blockByteOffsets, blockRowOffsets, strCharOffsets, colNullCounts, colHasValid, colTypes)
      }
    }
  }

  /**
   * Reduce-side (INSIDE GpuSemaphore): 1 compressed async H2D + 1 batched GPU decompress
   * directly into cuDF ColumnVectors (zero KudoGpuSerializer, zero CPU decompression!).
   */
  def decompressStagedOnGpu(
      staged: GpuCompStagedBatch,
      dataTypes: Array[DataType]): ColumnarBatch = {
    val numCols = staged.numCols
    val totalRows = staged.totalRows
    val numBlocks = staged.numBlocks

    val outDataBufs = new Array[DeviceMemoryBuffer](numCols)
    val outValidBufs = new Array[DeviceMemoryBuffer](numCols)
    val outOffBufs = new Array[DeviceMemoryBuffer](numCols)
    val outDataPtrs = new Array[Long](numCols)
    val outValidPtrs = new Array[Long](numCols)
    val outOffPtrs = new Array[Long](numCols)

    def closeAllOutBufs(): Unit = {
      var i = 0
      while (i < numCols) {
        if (outDataBufs(i) != null) try outDataBufs(i).close() catch { case _: Throwable => }
        if (outValidBufs(i) != null) try outValidBufs(i).close() catch { case _: Throwable => }
        if (outOffBufs(i) != null) try outOffBufs(i).close() catch { case _: Throwable => }
        i += 1
      }
    }

    try {
      // 1. Allocate exact output cuDF DeviceMemoryBuffers for every column
      var c = 0
      while (c < numCols) {
        val gcsType = staged.colTypes(c)
        gcsType match {
          case GpuCompShuffleJni.TYPE_FIXED8 =>
            outDataBufs(c) = DeviceMemoryBuffer.allocate(totalRows.toLong)
          case GpuCompShuffleJni.TYPE_FIXED16 =>
            outDataBufs(c) = DeviceMemoryBuffer.allocate(totalRows.toLong * 2L)
          case GpuCompShuffleJni.TYPE_FIXED32 | GpuCompShuffleJni.TYPE_FLOAT32 =>
            outDataBufs(c) = DeviceMemoryBuffer.allocate(totalRows.toLong * 4L)
          case GpuCompShuffleJni.TYPE_FIXED64 | GpuCompShuffleJni.TYPE_FLOAT64 =>
            outDataBufs(c) = DeviceMemoryBuffer.allocate(totalRows.toLong * 8L)
          case GpuCompShuffleJni.TYPE_DEC128 =>
            outDataBufs(c) = DeviceMemoryBuffer.allocate(totalRows.toLong * 16L)
          case GpuCompShuffleJni.TYPE_STRING =>
            val totalChars = staged.strCharOffsets(c * (numBlocks + 1) + numBlocks)
            if (totalChars > 0L) {
              outDataBufs(c) = DeviceMemoryBuffer.allocate(totalChars)
            }
            outOffBufs(c) = DeviceMemoryBuffer.allocate((totalRows.toLong + 1L) * 4L)
        }
        if (staged.colHasValid(c) != 0) {
          val vBytes = ((totalRows.toLong + 511L) / 512L) * 64L
          outValidBufs(c) = DeviceMemoryBuffer.allocate(vBytes)
        }
        outDataPtrs(c) = if (outDataBufs(c) != null) outDataBufs(c).getAddress else 0L
        outValidPtrs(c) = if (outValidBufs(c) != null) outValidBufs(c).getAddress else 0L
        outOffPtrs(c) = if (outOffBufs(c) != null) outOffBufs(c).getAddress else 0L
        c += 1
      }

      // 2. Single compressed async H2D + batched GPU decompress
      withResource(DeviceMemoryBuffer.allocate(staged.totalCompBytes)) { dCompIn =>
        if (staged.srcBufs != null) {
          val copyRc = GpuCompShuffleJni.copyHostBlocksToDevice(
            dCompIn.getAddress, staged.srcAddrs, staged.blockByteOffsets, staged.srcLens,
            numBlocks, Cuda.DEFAULT_STREAM.getStream)
          if (copyRc != 0) {
            throw new RuntimeException(s"copyHostBlocksToDevice failed rc=$copyRc")
          }
        } else {
          dCompIn.copyFromHostBufferAsync(staged.hostCompBuf, Cuda.DEFAULT_STREAM)
        }
        val rc = GpuCompShuffleJni.decompressCoalescedBatch(
          staged.colTypes, staged.colHasValid, outDataPtrs, outValidPtrs, outOffPtrs,
          numBlocks, totalRows, dCompIn.getAddress,
          staged.blockByteOffsets, staged.blockRowOffsets, staged.strCharOffsets,
          Cuda.DEFAULT_STREAM.getStream)
        if (rc != 0) {
          throw new RuntimeException(s"GpuCompShuffleJni.decompressCoalescedBatch failed rc=$rc")
        }
        Cuda.DEFAULT_STREAM.sync()
      }

      // 3. Construct cuDF ColumnVectors transferring ownership of output DeviceMemoryBuffers
      val sparkCols = new Array[ColumnVector](numCols)
      var built = 0
      try {
        while (built < numCols) {
          val dt = dataTypes(built)
          val cudfType = GpuColumnVector.getNonNestedRapidsType(dt)
          val dataBuf = outDataBufs(built)
          val validBuf = outValidBufs(built)
          val offBuf = outOffBufs(built)
          // Clear array slots before transferring ownership to ColumnVector
          outDataBufs(built) = null
          outValidBufs(built) = null
          outOffBufs(built) = null
          val cv = new CudfColumnVector(
            cudfType, totalRows.toLong,
            Optional.of(java.lang.Long.valueOf(staged.colNullCounts(built))),
            dataBuf, validBuf, offBuf)
          sparkCols(built) = GpuColumnVector.from(cv, dt)
          built += 1
        }
        new ColumnarBatch(sparkCols, totalRows)
      } catch {
        case t: Throwable =>
          var k = 0
          while (k < built) {
            try sparkCols(k).close() catch { case _: Throwable => }
            k += 1
          }
          closeAllOutBufs()
          throw t
      }
    } catch {
      case t: Throwable =>
        closeAllOutBufs()
        throw t
    }
  }
}
