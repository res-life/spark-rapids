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

package com.nvidia.spark.rapids.parquet

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, IOException, OutputStream}
import java.util.{Collections, LinkedHashSet}

import scala.collection.JavaConverters._

import com.nvidia.spark.rapids.GpuMetric
import com.nvidia.spark.rapids.jni.fileio.RapidsFileIO
import org.apache.hadoop.conf.Configuration
import org.apache.parquet.column.{Encoding, EncodingStats}
import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.metadata.{
  BlockMetaData, ColumnChunkMetaData, ColumnPath, CompressionCodecName, FileMetaData,
  ParquetMetadata
}
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{MessageType, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.scalatest.funsuite.AnyFunSuite

private class TestParquetFooterReader extends ParquetPartitionReaderBase {
  override def compressCfg: CpuCompressionConfig = null
  override def conf: Configuration = new Configuration(false)
  override def execMetrics: Map[String, GpuMetric] = Map.empty
  override def fileIO: RapidsFileIO = null
  override def isSchemaCaseSensitive: Boolean = false

  def runCompute(bs: Seq[BlockMetaData], start: Long): Seq[BlockMetaData] =
    computeBlockMetaData(bs, start)
  def runWrite(out: OutputStream, bs: Seq[BlockMetaData], s: MessageType): Unit =
    writeFooter(out, bs, s)
}

class GpuParquetFooterWriteSuite extends AnyFunSuite {

  private def buildFooter(
      numBlocks: Int,
      numCols: Int,
      binaryStatLen: Int = 0): (MessageType, Seq[BlockMetaData]) = {
    val builder = Types.buildMessage()
    for (i <- 0 until numCols) {
      if (binaryStatLen > 0) {
        builder.optional(PrimitiveTypeName.BINARY).named(s"c$i")
      } else {
        builder.optional(PrimitiveTypeName.INT32).named(s"c$i")
      }
    }
    val schema = builder.named("root")

    val dictEncStats = new EncodingStats.Builder()
      .addDictEncoding(Encoding.PLAIN)
      .addDataEncoding(Encoding.RLE_DICTIONARY)
      .build()
    val plainEncStats = new EncodingStats.Builder()
      .addDataEncoding(Encoding.PLAIN)
      .build()
    val dictEncodings = new LinkedHashSet[Encoding]()
    dictEncodings.add(Encoding.PLAIN)
    dictEncodings.add(Encoding.RLE_DICTIONARY)
    dictEncodings.add(Encoding.RLE)
    val plainEncodings = Collections.singleton(Encoding.PLAIN)

    val minBin = if (binaryStatLen > 0) Binary.fromString("a" * binaryStatLen) else null
    val maxBin = if (binaryStatLen > 0) Binary.fromString("z" * binaryStatLen) else null

    var pos = 4L
    val blocks = (0 until numBlocks).map { b =>
      val bm = new BlockMetaData()
      bm.setRowCount(1000L + b)
      for (c <- 0 until numCols) {
        val prim = schema.getType(c).asPrimitiveType()
        val stats: Statistics[_] = Statistics.createStats(prim)
        if (binaryStatLen > 0) {
          stats.updateStats(minBin)
          stats.updateStats(maxBin)
        } else {
          stats.updateStats(1 + c)
          stats.updateStats(100 + c)
        }
        val hasDict = c % 2 == 0
        val dictOff = if (hasDict) pos else 0L
        val dataOff = if (hasDict) pos + 64L else pos
        val totalSize = 512L + c * 16L
        val col = ColumnChunkMetaData.get(
          ColumnPath.get(s"c$c"),
          prim,
          CompressionCodecName.SNAPPY,
          if (hasDict) dictEncStats else plainEncStats,
          if (hasDict) dictEncodings else plainEncodings,
          stats,
          dataOff,
          dictOff,
          1000L + b,
          totalSize,
          1024L + c * 32L)
        bm.addColumn(col)
        pos += totalSize
      }
      bm
    }
    (schema, blocks)
  }

  private def unbufferedFooterBytes(footer: ParquetMetadata): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    val meta = new ParquetMetadataConverter().toParquetMetadata(1, footer)
    org.apache.parquet.format.Util.writeFileMetaData(meta, out)
    out.toByteArray
  }

  private def buildParquetMetadata(
      numBlocks: Int,
      numCols: Int,
      binaryStatLen: Int = 0): ParquetMetadata = {
    val (schema, blocks) = buildFooter(numBlocks, numCols, binaryStatLen)
    val fileMeta = new FileMetaData(schema, Collections.emptyMap[String, String], "rapids-test")
    new ParquetMetadata(fileMeta, blocks.asJava)
  }

  test("writeBufferedFooter matches unbuffered ParquetMetadataConverter across reuse") {
    GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    try {
      val cases = Seq((3, 8), (1, 2), (5, 4), (1, 1))
      cases.foreach { case (numBlocks, numCols) =>
        val footer = buildParquetMetadata(numBlocks, numCols)
        val expected = unbufferedFooterBytes(footer)

        val actualOut = new ByteArrayOutputStream()
        GpuParquetScanFooterBuf.writeBufferedFooter(1, footer, actualOut)

        assert(actualOut.toByteArray.sameElements(expected))
        val retained = GpuParquetScanFooterBuf.currentThreadRetainedCapacity
        assert(retained >= GpuParquetScanFooterBuf.INITIAL_CAPACITY)
        assert(retained <= GpuParquetScanFooterBuf.MAX_RETAINED_BYTES)
      }
    } finally {
      GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    }
  }

  test("writeBufferedFooter evicts oversized thread-local buffer exceeding MAX_RETAINED_BYTES") {
    GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    try {
      // Keep each binary stat below ParquetMetadataConverter.MAX_STATS_SIZE (4096) so it is
      // serialized: 20 blocks x 30 cols x ~2 KiB min/max stats => > 1.2 MiB footer.
      val largeFooter = buildParquetMetadata(numBlocks = 20, numCols = 30, binaryStatLen = 1024)
      val expectedLarge = unbufferedFooterBytes(largeFooter)
      assert(expectedLarge.length > GpuParquetScanFooterBuf.MAX_RETAINED_BYTES)

      val actualLarge = new ByteArrayOutputStream()
      GpuParquetScanFooterBuf.writeBufferedFooter(1, largeFooter, actualLarge)
      assert(actualLarge.toByteArray.sameElements(expectedLarge))
      assert(GpuParquetScanFooterBuf.currentThreadRetainedCapacity == 0)

      val smallFooter = buildParquetMetadata(numBlocks = 1, numCols = 2)
      val expectedSmall = unbufferedFooterBytes(smallFooter)
      val actualSmall = new ByteArrayOutputStream()
      GpuParquetScanFooterBuf.writeBufferedFooter(1, smallFooter, actualSmall)
      assert(actualSmall.toByteArray.sameElements(expectedSmall))
      assert(GpuParquetScanFooterBuf.currentThreadRetainedCapacity ==
        GpuParquetScanFooterBuf.INITIAL_CAPACITY)
    } finally {
      GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    }
  }

  test("measureFooterSize matches writeBufferedFooter without touching thread-local buffer") {
    GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    try {
      val smallFooter = buildParquetMetadata(numBlocks = 2, numCols = 4)
      val largeFooter = buildParquetMetadata(numBlocks = 20, numCols = 30, binaryStatLen = 1024)
      val expectedSmall = unbufferedFooterBytes(smallFooter)
      val expectedLarge = unbufferedFooterBytes(largeFooter)
      assert(expectedLarge.length > GpuParquetScanFooterBuf.MAX_RETAINED_BYTES)

      // Measuring before any writeBufferedFooter allocates no thread-local buffer.
      assert(GpuParquetScanFooterBuf.measureFooterSize(1, smallFooter) == expectedSmall.length)
      assert(GpuParquetScanFooterBuf.measureFooterSize(1, largeFooter) == expectedLarge.length)
      assert(GpuParquetScanFooterBuf.currentThreadRetainedCapacity == 0)

      // Populate an INITIAL_CAPACITY thread-local buffer, then measure an oversized footer:
      // sizing must not inflate or evict the pooled buffer.
      val out = new ByteArrayOutputStream()
      GpuParquetScanFooterBuf.writeBufferedFooter(1, smallFooter, out)
      assert(GpuParquetScanFooterBuf.currentThreadRetainedCapacity ==
        GpuParquetScanFooterBuf.INITIAL_CAPACITY)
      assert(GpuParquetScanFooterBuf.measureFooterSize(1, largeFooter) == expectedLarge.length)
      assert(GpuParquetScanFooterBuf.currentThreadRetainedCapacity ==
        GpuParquetScanFooterBuf.INITIAL_CAPACITY)
    } finally {
      GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    }
  }

  test("writeBufferedFooter handles reentrant invocation without corrupting outer buffer") {
    GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    try {
      val outerFooter = buildParquetMetadata(numBlocks = 3, numCols = 4)
      val innerFooter = buildParquetMetadata(numBlocks = 1, numCols = 2)
      val expectedOuter = unbufferedFooterBytes(outerFooter)
      val expectedInner = unbufferedFooterBytes(innerFooter)

      val outerOut = new ByteArrayOutputStream()
      val innerOut = new ByteArrayOutputStream()
      var nestedInvoked = false
      val reentrantOut = new OutputStream {
        override def write(b: Int): Unit = outerOut.write(b)
        override def write(b: Array[Byte], off: Int, len: Int): Unit = {
          if (!nestedInvoked) {
            nestedInvoked = true
            GpuParquetScanFooterBuf.writeBufferedFooter(1, innerFooter, innerOut)
          }
          outerOut.write(b, off, len)
        }
      }

      GpuParquetScanFooterBuf.writeBufferedFooter(1, outerFooter, reentrantOut)
      assert(nestedInvoked)
      assert(innerOut.toByteArray.sameElements(expectedInner))
      assert(outerOut.toByteArray.sameElements(expectedOuter))
    } finally {
      GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    }
  }

  test("writeBufferedFooter resets thread-local buffer after output failure") {
    GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    try {
      val failingFooter = buildParquetMetadata(numBlocks = 2, numCols = 4)
      val failingOut = new OutputStream {
        override def write(b: Int): Unit = throw new IOException("injected failure")
        override def write(b: Array[Byte], off: Int, len: Int): Unit =
          throw new IOException("injected failure")
      }
      intercept[IOException] {
        GpuParquetScanFooterBuf.writeBufferedFooter(1, failingFooter, failingOut)
      }

      val nextFooter = buildParquetMetadata(numBlocks = 1, numCols = 2)
      val expected = unbufferedFooterBytes(nextFooter)
      val actualOut = new ByteArrayOutputStream()
      GpuParquetScanFooterBuf.writeBufferedFooter(1, nextFooter, actualOut)
      assert(actualOut.toByteArray.sameElements(expected))
    } finally {
      GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    }
  }

  test("writeBufferedFooter evicts oversized thread-local buffer after output failure") {
    GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    try {
      val largeFooter = buildParquetMetadata(numBlocks = 20, numCols = 30, binaryStatLen = 1024)
      assert(unbufferedFooterBytes(largeFooter).length > GpuParquetScanFooterBuf.MAX_RETAINED_BYTES)
      val failingOut = new OutputStream {
        override def write(b: Int): Unit = throw new IOException("injected failure")
        override def write(b: Array[Byte], off: Int, len: Int): Unit =
          throw new IOException("injected failure")
      }
      intercept[IOException] {
        GpuParquetScanFooterBuf.writeBufferedFooter(1, largeFooter, failingOut)
      }
      assert(GpuParquetScanFooterBuf.currentThreadRetainedCapacity == 0)
    } finally {
      GpuParquetScanFooterBuf.clearThreadLocalBuffer()
    }
  }

  @scala.annotation.nowarn("msg=method getPath in class ColumnChunkMetaData is deprecated")
  private def columnPath(col: ColumnChunkMetaData): ColumnPath = col.getPath

  test("computeBlockMetaData adjusts offsets, omits stats, and preserves dictionary offsets") {
    val (schema, blocks) = buildFooter(numBlocks = 2, numCols = 3)
    val reader = new TestParquetFooterReader()

    assert(reader.runCompute(Seq.empty, 4096L).isEmpty)

    // Use a non-4L start offset so offsetAdjustment is non-zero for every column chunk.
    val realStart = 4096L
    val computed = reader.runCompute(blocks, realStart)
    assert(computed.length == 2)

    val expectedStarts = scala.collection.mutable.ArrayBuffer[Long]()
    var expectedStart = realStart
    computed.zip(blocks).foreach { case (outBlock, origBlock) =>
      assert(outBlock.getRowCount == origBlock.getRowCount)
      val outCols = outBlock.getColumns.asScala
      val origCols = origBlock.getColumns.asScala
      assert(outCols.length == origCols.length)
      outCols.zip(origCols).foreach { case (oc, ic) =>
        expectedStarts += expectedStart
        assert(columnPath(oc) == columnPath(ic))
        assert(oc.getPrimitiveType == ic.getPrimitiveType)
        assert(oc.getCodec == ic.getCodec)
        assert(oc.getEncodings == ic.getEncodings)
        assert(oc.getEncodingStats == ic.getEncodingStats)
        assert(oc.getValueCount == ic.getValueCount)
        assert(oc.getStartingPos == expectedStart)
        if (ic.getDictionaryPageOffset > 0) {
          assert(oc.getDictionaryPageOffset == expectedStart)
        } else {
          assert(oc.getDictionaryPageOffset == 0L)
        }
        assert(oc.getTotalSize == ic.getTotalSize)
        assert(oc.getTotalUncompressedSize == ic.getTotalUncompressedSize)
        assert(oc.getStatistics == null)
        expectedStart += ic.getTotalSize
      }
    }

    val footerBytes = new ByteArrayOutputStream()
    reader.runWrite(footerBytes, computed, schema)
    val thriftMeta = org.apache.parquet.format.Util.readFileMetaData(
      new ByteArrayInputStream(footerBytes.toByteArray))
    assert(thriftMeta.getRow_groupsSize == 2)
    var flatIdx = 0
    thriftMeta.getRow_groups.asScala.zip(blocks).foreach { case (rg, origBlock) =>
      rg.getColumns.asScala.zip(origBlock.getColumns.asScala).foreach { case (cc, ic) =>
        val md = cc.getMeta_data
        assert(!md.isSetStatistics)
        assert(md.isSetEncoding_stats)
        if (ic.getDictionaryPageOffset > 0) {
          assert(md.isSetDictionary_page_offset)
          assert(md.getDictionary_page_offset == expectedStarts(flatIdx))
        } else {
          assert(!md.isSetDictionary_page_offset)
        }
        flatIdx += 1
      }
    }

    val parsed = new ParquetMetadataConverter().readParquetMetadata(
      new ByteArrayInputStream(footerBytes.toByteArray),
      ParquetMetadataConverter.NO_FILTER)
    assert(parsed.getBlocks.size() == 2)
    flatIdx = 0
    parsed.getBlocks.asScala.zip(blocks).foreach { case (pb, origBlock) =>
      pb.getColumns.asScala.zip(origBlock.getColumns.asScala).foreach { case (pc, ic) =>
        assert(pc.getStartingPos == expectedStarts(flatIdx))
        if (ic.getDictionaryPageOffset > 0) {
          assert(pc.getDictionaryPageOffset == expectedStarts(flatIdx))
        } else {
          assert(pc.getDictionaryPageOffset == 0L)
        }
        flatIdx += 1
      }
    }

    // Verify offsets beyond Int.MaxValue are preserved without 32-bit truncation.
    val largeStart = 3L << 30
    val largeComputed = reader.runCompute(blocks.take(1), largeStart)
    val firstCol = largeComputed.head.getColumns.get(0)
    assert(firstCol.getStartingPos == largeStart)
    assert(firstCol.getDictionaryPageOffset == largeStart)
  }
}
