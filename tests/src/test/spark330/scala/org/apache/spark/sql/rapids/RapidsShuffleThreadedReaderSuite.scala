/*
 * Copyright (c) 2022-2026, NVIDIA CORPORATION.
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

/*** spark-rapids-shim-json-lines
{"spark": "330"}
{"spark": "331"}
{"spark": "332"}
{"spark": "333"}
{"spark": "334"}
{"spark": "340"}
{"spark": "341"}
{"spark": "342"}
{"spark": "343"}
{"spark": "344"}
{"spark": "350"}
{"spark": "351"}
{"spark": "352"}
{"spark": "353"}
{"spark": "354"}
{"spark": "355"}
{"spark": "356"}
{"spark": "357"}
{"spark": "358"}
{"spark": "359"}
spark-rapids-shim-json-lines ***/
package org.apache.spark.sql.rapids

import java.io.{ByteArrayOutputStream, InputStream, IOException}
import java.nio.ByteBuffer
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import ai.rapids.cudf.{BufferType, HostColumnVector, HostMemoryBuffer}
import com.nvidia.spark.rapids.{DirectKudoInputStreams, GpuColumnarBatchSerializer,
  GpuColumnVector, GpuMetric, KudoSerializedTableColumn, LocalGpuMetric, NoopMetric,
  PoolAwareSerializerInstance, RapidsConf, RapidsHostColumnVector, SlicedSerializedColumnVector,
  SparkSessionHolder, ZeroCopyLz4InputStream}
import com.nvidia.spark.rapids.Arm.withResource
import io.netty.buffer.Unpooled
import net.jpountz.lz4.LZ4BlockOutputStream
import org.mockito.ArgumentMatchers.{any, eq => meq}
import org.mockito.Mockito.{mock, never, verify, when}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark._
import org.apache.spark.internal.config
import org.apache.spark.network.buffer.{FileSegmentManagedBuffer, ManagedBuffer,
  NettyManagedBuffer, NioManagedBuffer}
import org.apache.spark.serializer.SerializerManager
import org.apache.spark.shuffle.FetchFailedException
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.rapids.execution.GpuShuffleExchangeExecBase
import org.apache.spark.sql.rapids.shims.RapidsShuffleThreadedReader
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.storage.{BlockManager, BlockManagerId,
  RapidsShuffleBlockFetcherIterator, ShuffleBlockId}

class InjectedShuffleErrorInTests extends Exception {
}

class ErrorInputStream(wrapped: InputStream) extends InputStream {
  override def read(): Int = {
    throw new InjectedShuffleErrorInTests
  }
}

/**
 *
 * Code ported over from `BlockStoreShuffleReaderSuite` in Apache Spark.
 *
 * Wrapper for a managed buffer that keeps track of how many times retain and release are called.
 *
 * We need to define this class ourselves instead of using a spy because the NioManagedBuffer class
 * is final (final classes cannot be spied on).
 */
class RecordingManagedBuffer(
    underlyingBuffer: NioManagedBuffer,
    injectError: Boolean) extends ManagedBuffer {
  var callsToRetain = 0
  var callsToRelease = 0

  override def size(): Long = underlyingBuffer.size()
  override def nioByteBuffer(): ByteBuffer = underlyingBuffer.nioByteBuffer()
  override def createInputStream(): InputStream = {
    val is = underlyingBuffer.createInputStream()
    if (injectError) {
      new ErrorInputStream(is)
    } else {
      is
    }
  }
  override def convertToNetty(): AnyRef = underlyingBuffer.convertToNetty()
  override def retain(): ManagedBuffer = {
    callsToRetain += 1
    underlyingBuffer.retain()
  }
  override def release(): ManagedBuffer = {
    callsToRelease += 1
    underlyingBuffer.release()
  }
}

class RapidsShuffleThreadedReaderSuite
    extends AnyFunSuite with BeforeAndAfterAll {

  override def afterAll(): Unit = {
    RapidsShuffleInternalManagerBase.stopThreadPool()
  }

  def runShuffleRead(
      numReaderThreads: Int,
      injectError: Boolean = false,
      maxBytesInFlight: Long = 1024 * 1024,
      useNonEmptyBatches: Boolean = false): Unit = {
    val testConf = new SparkConf(false)
    // this sets the session and the SparkEnv
    SparkSessionHolder.withSparkSession(testConf, _ => {
      if (numReaderThreads > 1) {
        RapidsShuffleInternalManagerBase.startThreadPoolIfNeeded(0, numReaderThreads)
      }

      val reduceId = 15
      val shuffleId = 22
      val numMaps = 6
      val keyValuePairsPerMap = 10
      val serializer = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array.empty, RapidsConf.ShuffleKudoMode.CPU, false, false)

      // Make a mock BlockManager that will return RecordingManagedByteBuffers of data, so that we
      // can ensure retain() and release() are properly called.
      val blockManager = mock(classOf[BlockManager])

      // Create a buffer with some randomly generated key-value pairs to use as the shuffle data
      // from each mappers (all mappers return the same shuffle data).
      val byteOutputStream = new ByteArrayOutputStream()
      val serializationStream = serializer.newInstance().serializeStream(byteOutputStream)
      (0 until keyValuePairsPerMap).foreach { i =>
        if (useNonEmptyBatches) {
          val hostColumn = new RapidsHostColumnVector(
            IntegerType, HostColumnVector.fromInts(i))
          withResource(new ColumnarBatch(Array(hostColumn), 1)) { batch =>
            serializationStream.writeKey(i)
            serializationStream.writeValue(batch)
          }
        } else {
          withResource(GpuColumnVector.emptyBatchFromTypes(Array.empty)) { emptyBatch =>
            serializationStream.writeKey(i)
            serializationStream.writeValue(GpuColumnVector.incRefCounts(emptyBatch))
          }
        }
      }
      serializationStream.close()

      // Setup the mocked BlockManager to return RecordingManagedBuffers.
      val localBlockManagerId = BlockManagerId("test-client", "test-client", 1)
      when(blockManager.blockManagerId).thenReturn(localBlockManagerId)
      val buffers = (0 until numMaps).map { mapId =>
        // Create a ManagedBuffer with the shuffle data.
        val nioBuffer = new NioManagedBuffer(ByteBuffer.wrap(byteOutputStream.toByteArray))
        val managedBuffer = new RecordingManagedBuffer(nioBuffer, injectError)

        // Setup the blockManager mock so the buffer gets returned when the shuffle code tries to
        // fetch shuffle data.
        val shuffleBlockId = ShuffleBlockId(shuffleId, mapId, reduceId)
        when(blockManager.getLocalBlockData(meq(shuffleBlockId))).thenReturn(managedBuffer)
        managedBuffer
      }

      // Make a mocked MapOutputTracker for the shuffle reader to use to determine what
      // shuffle data to read.
      val mapOutputTracker = mock(classOf[MapOutputTracker])
      when(mapOutputTracker.getMapSizesByExecutorId(
        shuffleId, 0, numMaps, reduceId, reduceId + 1)).thenReturn {
        // Test a scenario where all data is local, to avoid creating a bunch of additional mocks
        // for the code to read data over the network.
        val shuffleBlockIdsAndSizes = (0 until numMaps).map { mapId =>
          val shuffleBlockId = ShuffleBlockId(shuffleId, mapId, reduceId)
          (shuffleBlockId, byteOutputStream.size().toLong, mapId)
        }
        Seq((localBlockManagerId, shuffleBlockIdsAndSizes)).iterator
      }

      // Create a mocked shuffle handle to pass into HashShuffleReader.
      val limiterAcquireFailCount = new SQLMetric("sum", 0)
      val shuffleHandle = {
        val dependency = mock(classOf[GpuShuffleDependency[Int, Int, Int]])
        when(dependency.serializer).thenReturn(serializer)
        when(dependency.aggregator).thenReturn(None)
        when(dependency.keyOrdering).thenReturn(None)
        new ShuffleHandleWithMetrics[Int, Int, Int](
          shuffleId,
          Map(GpuShuffleExchangeExecBase.METRIC_THREADED_READER_LIMITER_ACQUIRE_FAIL_COUNT ->
            limiterAcquireFailCount),
          dependency)
      }

      val serializerManager = new SerializerManager(
        serializer,
        new SparkConf()
          .set(config.SHUFFLE_COMPRESS, false)
          .set(config.SHUFFLE_SPILL_COMPRESS, false))

      val taskContext = TaskContext.empty()
      val metrics = taskContext.taskMetrics.createTempShuffleReadMetrics()
      val shuffleReader = new RapidsShuffleThreadedReader[Int, Int](
        0,
        numMaps,
        reduceId,
        reduceId + 1,
        shuffleHandle,
        taskContext,
        metrics,
        maxBytesInFlight,
        serializerManager,
        blockManager,
        mapOutputTracker = mapOutputTracker,
        numReaderThreads = numReaderThreads)

      if (injectError) {
        var e: Throwable = null
        assertThrows[InjectedShuffleErrorInTests] {
          try {
            shuffleReader.read().length
          } catch {
            case t: Throwable =>
              e = t
              throw t
          }
        }
        taskContext.markTaskCompleted(Some(e))
      } else {
        val results = shuffleReader.read().toArray
        try {
          assert(results.length === keyValuePairsPerMap * numMaps)
        } finally {
          results.foreach { result =>
            result.asInstanceOf[Product2[Any, Any]]._2 match {
              case batch: ColumnarBatch => batch.close()
              case _ =>
            }
          }
        }
        taskContext.markTaskCompleted(None)
      }

      // Calling .length above will have exhausted the iterator; make sure that exhausting the
      // iterator caused retain and release to be called on each buffer.
      buffers.foreach { buffer =>
        assert(buffer.callsToRetain === 1)
        assert(buffer.callsToRelease === 1)
      }
      if (useNonEmptyBatches) {
        assert(limiterAcquireFailCount.value > 0,
          "Expected a BlockState to pause when the limiter rejected its next batch")
      }
    })
  }

  test("reader pool safely resumes a BlockState after a limiter pause") {
    runShuffleRead(numReaderThreads = 2, maxBytesInFlight = 128, useNonEmptyBatches = true)
  }

  /**
   * This test makes sure that, when data is read from a HashShuffleReader, the underlying
   * ManagedBuffers that contain the data are eventually released.
   */
  Seq(1, 2).foreach { numReaderThreads =>
    test(s"read() releases resources on completion - numThreads=$numReaderThreads") {
      runShuffleRead(numReaderThreads)
    }

    test(s"read() releases resources on error - numThreads=$numReaderThreads") {
      runShuffleRead(numReaderThreads, injectError = true)
    }
  }

  test("kudo gpu ser writes data size metric") {
    val metrics: Map[String, GpuMetric] = Map(
      "dataSize" -> new LocalGpuMetric()
    ).withDefaultValue(new LocalGpuMetric)

    val serializer = new GpuColumnarBatchSerializer(metrics,
      Array.empty, RapidsConf.ShuffleKudoMode.GPU, true, false)
    val byteOutputStream = new ByteArrayOutputStream()
    val serializationStream = serializer.newInstance().serializeStream(byteOutputStream)

    withResource(HostMemoryBuffer.allocate(128)) { hmb =>
      withResource(new SlicedSerializedColumnVector(hmb, 0, 128)) { cv =>
        withResource(new ColumnarBatch(Array(cv))) { batch =>
          serializationStream.writeKey(0)
          serializationStream.writeValue(SlicedSerializedColumnVector.incRefCount(batch))
        }
      }
    }

    assert(metrics("dataSize").value == 128)
  }

  test("early termination releases all queued and running ManagedBuffers even if interrupted") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val numReaderThreads = 2
      RapidsShuffleInternalManagerBase.startThreadPoolIfNeeded(0, numReaderThreads)

      val reduceId = 3
      val shuffleId = 41
      val numMaps = 32
      val keyValuePairsPerMap = 8
      val serializer = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array(IntegerType), RapidsConf.ShuffleKudoMode.CPU, true, false)

      val byteOutputStream = new ByteArrayOutputStream()
      val serStream = serializer.newInstance().serializeStream(byteOutputStream)
      (0 until keyValuePairsPerMap).foreach { i =>
        val hostColumn = new RapidsHostColumnVector(IntegerType, HostColumnVector.fromInts(i))
        withResource(new ColumnarBatch(Array(hostColumn), 1)) { batch =>
          serStream.writeKey(i)
          serStream.writeValue(batch)
        }
      }
      serStream.close()
      val serializedBytes = byteOutputStream.toByteArray

      Seq(false, true).foreach { setInterruptFlag =>
        val blockManager = mock(classOf[BlockManager])
        val localBlockManagerId = BlockManagerId("test-client", "test-client", 1)
        when(blockManager.blockManagerId).thenReturn(localBlockManagerId)
        val buffers = (0 until numMaps).map { mapId =>
          val nioBuffer = new NioManagedBuffer(ByteBuffer.wrap(serializedBytes))
          val managedBuffer = new RecordingManagedBuffer(nioBuffer, injectError = false)
          when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, mapId, reduceId))))
            .thenReturn(managedBuffer)
          managedBuffer
        }

        val mapOutputTracker = mock(classOf[MapOutputTracker])
        when(mapOutputTracker.getMapSizesByExecutorId(
          shuffleId, 0, numMaps, reduceId, reduceId + 1)).thenReturn {
          val infos = (0 until numMaps).map { mapId =>
            (ShuffleBlockId(shuffleId, mapId, reduceId), serializedBytes.length.toLong, mapId)
          }
          Seq((localBlockManagerId, infos)).iterator
        }

        val shuffleHandle = {
          val dependency = mock(classOf[GpuShuffleDependency[Int, Int, Int]])
          when(dependency.serializer).thenReturn(serializer)
          when(dependency.aggregator).thenReturn(None)
          when(dependency.keyOrdering).thenReturn(None)
          new ShuffleHandleWithMetrics[Int, Int, Int](shuffleId, Map.empty, dependency)
        }

        val serializerManager = new SerializerManager(
          serializer,
          new SparkConf()
            .set(config.SHUFFLE_COMPRESS, false)
            .set(config.SHUFFLE_SPILL_COMPRESS, false))

        val taskContext = TaskContext.empty()
        val metrics = taskContext.taskMetrics.createTempShuffleReadMetrics()
        val shuffleReader = new RapidsShuffleThreadedReader[Int, Int](
          0, numMaps, reduceId, reduceId + 1, shuffleHandle, taskContext, metrics,
          maxBytesInFlight = 1024 * 1024, serializerManager, blockManager,
          mapOutputTracker = mapOutputTracker, numReaderThreads = numReaderThreads)

        val iter = shuffleReader.read()
        var completed = false
        try {
          assert(iter.hasNext)
          val first = iter.next()
          first.asInstanceOf[Product2[Any, Any]]._2.asInstanceOf[ColumnarBatch].close()

          if (setInterruptFlag) {
            Thread.currentThread().interrupt()
          }
          completed = true
          taskContext.markTaskCompleted(None)
          if (setInterruptFlag) {
            assert(Thread.interrupted(), "Interrupt status must be preserved after completion")
          }
        } finally {
          if (!completed) {
            taskContext.markTaskCompleted(None)
          }
          // Always clear interrupt flag so subsequent assertions/tests stay clean
          Thread.interrupted()
        }

        buffers.foreach { buffer =>
          assert(buffer.callsToRetain === buffer.callsToRelease,
            s"Buffer leak: retain=${buffer.callsToRetain}, release=${buffer.callsToRelease}")
        }
      }
    })
  }

  test("bounds simultaneously open streams under limiter backpressure") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val numReaderThreads = 2
      val maxExpectedOpen = math.max(numReaderThreads * 2, 4)
      RapidsShuffleInternalManagerBase.startThreadPoolIfNeeded(0, numReaderThreads)

      val reduceId = 5
      val shuffleId = 42
      val numMaps = 24
      val keyValuePairsPerMap = 8
      val serializer = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array(IntegerType), RapidsConf.ShuffleKudoMode.CPU, true, false)

      val byteOutputStream = new ByteArrayOutputStream()
      val serStream = serializer.newInstance().serializeStream(byteOutputStream)
      (0 until keyValuePairsPerMap).foreach { i =>
        val hostColumn = new RapidsHostColumnVector(
          IntegerType, HostColumnVector.fromInts(i, i + 1, i + 2, i + 3))
        withResource(new ColumnarBatch(Array(hostColumn), 4)) { batch =>
          serStream.writeKey(i)
          serStream.writeValue(batch)
        }
      }
      serStream.close()
      val serializedBytes = byteOutputStream.toByteArray

      val currentOpen = new AtomicInteger(0)
      val peakOpen = new AtomicInteger(0)

      class StreamTrackingManagedBuffer(underlying: NioManagedBuffer) extends ManagedBuffer {
        var callsToRetain = 0
        var callsToRelease = 0
        override def size(): Long = underlying.size()
        override def nioByteBuffer(): ByteBuffer = underlying.nioByteBuffer()
        override def convertToNetty(): AnyRef = underlying.convertToNetty()
        override def retain(): ManagedBuffer = {
          callsToRetain += 1
          underlying.retain()
        }
        override def release(): ManagedBuffer = {
          callsToRelease += 1
          underlying.release()
        }
        override def createInputStream(): InputStream = {
          val now = currentOpen.incrementAndGet()
          peakOpen.accumulateAndGet(now, math.max)
          val delegate = underlying.createInputStream()
          new InputStream {
            private var isClosed = false
            override def read(): Int = delegate.read()
            override def read(b: Array[Byte], off: Int, len: Int): Int =
              delegate.read(b, off, len)
            override def close(): Unit = {
              if (!isClosed) {
                isClosed = true
                currentOpen.decrementAndGet()
                delegate.close()
              }
            }
          }
        }
      }

      val blockManager = mock(classOf[BlockManager])
      val localBlockManagerId = BlockManagerId("test-client", "test-client", 1)
      when(blockManager.blockManagerId).thenReturn(localBlockManagerId)
      val buffers = (0 until numMaps).map { mapId =>
        val underlying = new NioManagedBuffer(ByteBuffer.wrap(serializedBytes))
        val trackingBuf = new StreamTrackingManagedBuffer(underlying)
        when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, mapId, reduceId))))
          .thenReturn(trackingBuf)
        trackingBuf
      }

      val mapOutputTracker = mock(classOf[MapOutputTracker])
      when(mapOutputTracker.getMapSizesByExecutorId(
        shuffleId, 0, numMaps, reduceId, reduceId + 1)).thenReturn {
        val infos = (0 until numMaps).map { mapId =>
          (ShuffleBlockId(shuffleId, mapId, reduceId), serializedBytes.length.toLong, mapId)
        }
        Seq((localBlockManagerId, infos)).iterator
      }

      val pendingCountMetric = new SQLMetric("sum", 0)
      val shuffleHandle = {
        val dependency = mock(classOf[GpuShuffleDependency[Int, Int, Int]])
        when(dependency.serializer).thenReturn(serializer)
        when(dependency.aggregator).thenReturn(None)
        when(dependency.keyOrdering).thenReturn(None)
        new ShuffleHandleWithMetrics[Int, Int, Int](
          shuffleId,
          Map(GpuShuffleExchangeExecBase.METRIC_THREADED_READER_LIMITER_PENDING_BLOCK_COUNT ->
            pendingCountMetric),
          dependency)
      }

      val serializerManager = new SerializerManager(
        serializer,
        new SparkConf()
          .set(config.SHUFFLE_COMPRESS, false)
          .set(config.SHUFFLE_SPILL_COMPRESS, false))

      val taskContext = TaskContext.empty()
      val metrics = taskContext.taskMetrics.createTempShuffleReadMetrics()
      val shuffleReader = new RapidsShuffleThreadedReader[Int, Int](
        0, numMaps, reduceId, reduceId + 1, shuffleHandle, taskContext, metrics,
        maxBytesInFlight = 32, serializerManager, blockManager,
        mapOutputTracker = mapOutputTracker, numReaderThreads = numReaderThreads)

      val results = shuffleReader.read().toArray
      try {
        assert(results.length === numMaps * keyValuePairsPerMap)
      } finally {
        results.foreach { r =>
          r.asInstanceOf[Product2[Any, Any]]._2.asInstanceOf[ColumnarBatch].close()
        }
      }
      taskContext.markTaskCompleted(None)

      assert(currentOpen.get() === 0)
      assert(peakOpen.get() <= maxExpectedOpen,
        s"Expected at most $maxExpectedOpen simultaneously open streams, got ${peakOpen.get()}")
      assert(pendingCountMetric.value > 0)
      buffers.foreach { b =>
        assert(b.callsToRetain === 1)
        assert(b.callsToRelease === 1)
      }
    })
  }

  test("end-to-end zero-copy LZ4 multithreaded shuffle read verifies Kudo data and buffers") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val numReaderThreads = 2
      RapidsShuffleInternalManagerBase.startThreadPoolIfNeeded(0, numReaderThreads)

      val reduceId = 7
      val shuffleId = 43
      val numMaps = 3
      val batchesPerMap = 5
      val serializer = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array(IntegerType), RapidsConf.ShuffleKudoMode.CPU, true, false)

      def makeLz4KudoBlock(mapId: Int): Array[Byte] = {
        val raw = new ByteArrayOutputStream()
        val lz4 = new LZ4BlockOutputStream(raw, 4096)
        val ser = serializer.newInstance().serializeStream(lz4)
        (0 until batchesPerMap).foreach { b =>
          val base = mapId * 100 + b * 10
          val hcv = new RapidsHostColumnVector(
            IntegerType, HostColumnVector.fromInts(base, base + 1, base + 2))
          withResource(new ColumnarBatch(Array(hcv), 3)) { batch =>
            ser.writeKey(b)
            ser.writeValue(batch)
          }
        }
        ser.close()
        raw.toByteArray
      }

      val block0 = makeLz4KudoBlock(0)
      val block1 = makeLz4KudoBlock(1)
      val block2 = makeLz4KudoBlock(2)

      val directBuf0 = Unpooled.directBuffer(block0.length)
      directBuf0.writeBytes(block0)
      val netty0 = new NettyManagedBuffer(directBuf0)

      val compBuf1 = Unpooled.compositeBuffer()
      var off = 0
      while (off < block1.length) {
        val chunk = math.min(23, block1.length - off)
        val slice = Unpooled.directBuffer(chunk)
        slice.writeBytes(block1, off, chunk)
        compBuf1.addComponent(true, slice)
        off += chunk
      }
      val netty1 = new NettyManagedBuffer(compBuf1)

      val tmpFile = Files.createTempFile("rapids-zc-lz4-shuffle", ".data").toFile
      try {
        Files.write(tmpFile.toPath, Array[Byte](9, 8, 7) ++ block2)
        val fileSeg2 = new FileSegmentManagedBuffer(null, tmpFile, 3L, block2.length)

        val blockManager = mock(classOf[BlockManager])
        val localBlockManagerId = BlockManagerId("test-client", "test-client", 1)
        when(blockManager.blockManagerId).thenReturn(localBlockManagerId)
        when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, 0, reduceId))))
          .thenReturn(netty0)
        when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, 1, reduceId))))
          .thenReturn(netty1)
        when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, 2, reduceId))))
          .thenReturn(fileSeg2)

        val mapOutputTracker = mock(classOf[MapOutputTracker])
        val sizes = Seq(
          (ShuffleBlockId(shuffleId, 0, reduceId), block0.length.toLong, 0),
          (ShuffleBlockId(shuffleId, 1, reduceId), block1.length.toLong, 1),
          (ShuffleBlockId(shuffleId, 2, reduceId), block2.length.toLong, 2))
        when(mapOutputTracker.getMapSizesByExecutorId(
          shuffleId, 0, numMaps, reduceId, reduceId + 1))
          .thenReturn(Seq((localBlockManagerId, sizes)).iterator)

        val lz4SerMgr = new SerializerManager(
          serializer,
          new SparkConf()
            .set(config.SHUFFLE_COMPRESS, true)
            .set(config.IO_COMPRESSION_CODEC, "lz4"))

        // Verify direct LZ4 selects HostBufferReadable only when compressed with LZ4 & MT > 1,
        // while uncompressed blocks do not expose HostBufferReadable (keeping BufferedInputStream).
        val uncompSerMgr = new SerializerManager(
          serializer,
          new SparkConf().set(config.SHUFFLE_COMPRESS, false))
        val probeBuf = new NioManagedBuffer(ByteBuffer.wrap(block0))
        val probeBm = mock(classOf[BlockManager])
        when(probeBm.blockManagerId).thenReturn(localBlockManagerId)
        when(probeBm.getLocalBlockData(meq(ShuffleBlockId(shuffleId, 0, reduceId))))
          .thenReturn(probeBuf)
        val probeTc = TaskContext.empty()
        val uncompIter = RapidsShuffleBlockFetcherIterator.makeThreadedIterator(
          probeTc, probeBm, SparkEnv.get,
          Seq((localBlockManagerId, Seq(sizes.head))).iterator,
          uncompSerMgr, probeTc.taskMetrics.createTempShuffleReadMetrics(),
          fetchContinuousBlocksInBatch = false, numReaderThreads = 2)
        val (_, uncompStream) = uncompIter.next()
        assert(!uncompStream.isInstanceOf[DirectKudoInputStreams.HostBufferReadable],
          "Non-direct streams must not mix in HostBufferReadable")
        uncompStream.close()
        probeTc.markTaskCompleted(None)

        val shuffleHandle = {
          val dependency = mock(classOf[GpuShuffleDependency[Int, Int, Int]])
          when(dependency.serializer).thenReturn(serializer)
          when(dependency.aggregator).thenReturn(None)
          when(dependency.keyOrdering).thenReturn(None)
          new ShuffleHandleWithMetrics[Int, Int, Int](shuffleId, Map.empty, dependency)
        }

        val taskContext = TaskContext.empty()
        val metrics = taskContext.taskMetrics.createTempShuffleReadMetrics()
        val shuffleReader = new RapidsShuffleThreadedReader[Int, Int](
          0, numMaps, reduceId, reduceId + 1, shuffleHandle, taskContext, metrics,
          maxBytesInFlight = 1024 * 1024, lz4SerMgr, blockManager,
          mapOutputTracker = mapOutputTracker, numReaderThreads = numReaderThreads)

        val results = shuffleReader.read().toArray
        val expectedRows = (0 until numMaps).flatMap { m =>
          (0 until batchesPerMap).flatMap { b =>
            val base = m * 100 + b * 10
            Seq(base, base + 1, base + 2)
          }
        }.sorted
        val actualRows = scala.collection.mutable.ArrayBuffer[Int]()
        try {
          assert(results.length === numMaps * batchesPerMap)
          results.foreach { r =>
            val cb = r.asInstanceOf[Product2[Any, Any]]._2.asInstanceOf[ColumnarBatch]
            val col = cb.column(0).asInstanceOf[KudoSerializedTableColumn]
            withResource(col.spillableKudoTable.makeKudoTable) { kudoTable =>
              val buf = kudoTable.getBuffer
              val dataOff = kudoTable.getHeader.startOffsetOf(BufferType.DATA)
              for (row <- 0 until kudoTable.getHeader.getNumRows) {
                actualRows += buf.getInt(dataOff + row * 4L)
              }
            }
          }
        } finally {
          results.foreach { r =>
            r.asInstanceOf[Product2[Any, Any]]._2.asInstanceOf[ColumnarBatch].close()
          }
        }
        taskContext.markTaskCompleted(None)
        assert(actualRows.sorted === expectedRows)
        // NettyManagedBuffer starts with refCnt=1; fetcher retains (+1) and stream closes (-1);
        // release the test's initial ref and verify refCnt drops to 0.
        netty0.release()
        netty1.release()
        assert(directBuf0.refCnt() === 0)
        assert(compBuf1.refCnt() === 0)
      } finally {
        tmpFile.delete()
      }
    })
  }

  test("corrupt direct LZ4 stream throws FetchFailedException even if diagnosis fails") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val reduceId = 9
      val shuffleId = 44
      val localBlockManagerId = BlockManagerId("test-client", "test-client", 1)
      val badBytes = Array.fill[Byte](64)(0x11.toByte)
      val tmpFile = Files.createTempFile("rapids-corrupt-lz4", ".data").toFile
      Files.write(tmpFile.toPath, badBytes)
      // Delete file BEFORE reading so both ZeroCopyLz4InputStream and diagnoseCorruptionFromBuffer
      // fail with IOException when opening the file; FetchFailedException must still be thrown.
      assert(tmpFile.delete())

      val fileSeg = new FileSegmentManagedBuffer(null, tmpFile, 0L, badBytes.length)
      val blockManager = mock(classOf[BlockManager])
      when(blockManager.blockManagerId).thenReturn(localBlockManagerId)
      val blockId = ShuffleBlockId(shuffleId, 0, reduceId)
      when(blockManager.getLocalBlockData(meq(blockId))).thenReturn(fileSeg)

      val checksumConf = new SparkConf(false)
        .set(config.SHUFFLE_CHECKSUM_ENABLED, true)
        .set(config.SHUFFLE_DETECT_CORRUPT, true)
      val env = mock(classOf[SparkEnv])
      when(env.conf).thenReturn(checksumConf)

      val serializer = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array.empty, RapidsConf.ShuffleKudoMode.CPU, true, false)
      val lz4SerMgr = new SerializerManager(
        serializer,
        new SparkConf()
          .set(config.SHUFFLE_COMPRESS, true)
          .set(config.IO_COMPRESSION_CODEC, "lz4"))

      val tc = TaskContext.empty()
      try {
        val iter = RapidsShuffleBlockFetcherIterator.makeThreadedIterator(
          tc, blockManager, env,
          Seq((localBlockManagerId, Seq((blockId, badBytes.length.toLong, 0)))).iterator,
          lz4SerMgr, tc.taskMetrics.createTempShuffleReadMetrics(),
          fetchContinuousBlocksInBatch = false, numReaderThreads = 2)
        val (_, stream) = iter.next()
        assert(stream.isInstanceOf[DirectKudoInputStreams.HostBufferReadable])
        intercept[FetchFailedException] {
          stream.read()
        }
      } finally {
        tc.markTaskCompleted(None)
      }
    })
  }

  test("stalledByInputStream metric records time on direct HostBufferReadable Kudo reads") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val stalledMetric = new LocalGpuMetric()
      val metrics: Map[String, GpuMetric] = Map(
        GpuShuffleExchangeExecBase.METRIC_SHUFFLE_STALLED_BY_INPUT_STREAM -> stalledMetric
      ).withDefaultValue(NoopMetric)
      val serializer = new GpuColumnarBatchSerializer(
        metrics, Array(IntegerType), RapidsConf.ShuffleKudoMode.CPU, true, false)

      val rawOut = new ByteArrayOutputStream()
      val lz4Out = new LZ4BlockOutputStream(rawOut, 32 * 1024)
      val serStream = serializer.newInstance().serializeStream(lz4Out)
      val hostCol = new RapidsHostColumnVector(IntegerType, HostColumnVector.fromInts(1, 2, 3, 4))
      withResource(new ColumnarBatch(Array(hostCol), 4)) { batch =>
        serStream.writeKey(0)
        serStream.writeValue(batch)
      }
      serStream.close()

      val directBuf = Unpooled.directBuffer(rawOut.size())
      directBuf.writeBytes(rawOut.toByteArray)
      val managed = new NettyManagedBuffer(directBuf)
      try {
        withResource(PoolAwareSerializerInstance.createReaderSlabPool()) { pool =>
          withResource(new ZeroCopyLz4InputStream(managed)) { zcIn =>
            val inst = serializer.newInstance().asInstanceOf[PoolAwareSerializerInstance]
            val deser = inst.deserializeStreamWithPool(zcIn, pool)
            val it = deser.asKeyValueIterator
            assert(it.hasNext)
            val (_, rawCb) = it.next()
            val cb = rawCb.asInstanceOf[ColumnarBatch]
            try {
              assert(cb.numRows() == 4)
            } finally {
              cb.close()
            }
            assert(!it.hasNext)
            deser.close()
          }
        }
      } finally {
        managed.release()
      }
      assert(directBuf.refCnt() == 0)
      assert(stalledMetric.value > 0L,
        "Expected stalledByInputStream metric to record direct HostBufferReadable read time")
    })
  }

  test("detectCorrupt=false preserves FetchFailedException for missing local file block") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val reduceId = 11
      val shuffleId = 45
      val localBlockManagerId = BlockManagerId("test-client", "test-client", 1)
      val tmpFile = Files.createTempFile("rapids-missing-lz4", ".data").toFile
      assert(tmpFile.delete())

      val fileSeg = new FileSegmentManagedBuffer(null, tmpFile, 0L, 64L)
      val blockManager = mock(classOf[BlockManager])
      when(blockManager.blockManagerId).thenReturn(localBlockManagerId)
      val blockId = ShuffleBlockId(shuffleId, 0, reduceId)
      when(blockManager.getLocalBlockData(meq(blockId))).thenReturn(fileSeg)

      val noDetectConf = new SparkConf(false)
        .set(config.SHUFFLE_DETECT_CORRUPT, false)
        .set(config.SHUFFLE_CHECKSUM_ENABLED, false)
      val env = mock(classOf[SparkEnv])
      when(env.conf).thenReturn(noDetectConf)

      val serializer = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array.empty, RapidsConf.ShuffleKudoMode.CPU, true, false)
      val lz4SerMgr = new SerializerManager(
        serializer,
        new SparkConf()
          .set(config.SHUFFLE_COMPRESS, true)
          .set(config.IO_COMPRESSION_CODEC, "lz4"))

      val tc = TaskContext.empty()
      try {
        val iter = RapidsShuffleBlockFetcherIterator.makeThreadedIterator(
          tc, blockManager, env,
          Seq((localBlockManagerId, Seq((blockId, 64L, 0)))).iterator,
          lz4SerMgr, tc.taskMetrics.createTempShuffleReadMetrics(),
          fetchContinuousBlocksInBatch = false, numReaderThreads = 2)
        intercept[FetchFailedException] {
          iter.next()
        }
      } finally {
        tc.markTaskCompleted(None)
      }
    })
  }

  test("zero-byte batches advance under tiny limiter and numReaderThreads=0 uses fallback") {
    runShuffleRead(numReaderThreads = 2, maxBytesInFlight = 1, useNonEmptyBatches = false)
    runShuffleRead(numReaderThreads = 0, maxBytesInFlight = 1024, useNonEmptyBatches = false)
  }

  test("error in later block does not leak prior batch returned from next()") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val numReaderThreads = 2
      RapidsShuffleInternalManagerBase.startThreadPoolIfNeeded(0, numReaderThreads)

      val reduceId = 12
      val shuffleId = 46
      val numMaps = 2
      val serializer = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array(IntegerType), RapidsConf.ShuffleKudoMode.CPU, true, false)

      val goodOut = new ByteArrayOutputStream()
      val serStream = serializer.newInstance().serializeStream(goodOut)
      val hostCol = new RapidsHostColumnVector(IntegerType, HostColumnVector.fromInts(42, 43))
      withResource(new ColumnarBatch(Array(hostCol), 2)) { batch =>
        serStream.writeKey(0)
        serStream.writeValue(batch)
      }
      serStream.close()
      val goodBytes = goodOut.toByteArray

      val blockManager = mock(classOf[BlockManager])
      val localBlockManagerId = BlockManagerId("test-client", "test-client", 1)
      when(blockManager.blockManagerId).thenReturn(localBlockManagerId)

      val goodBuf = new RecordingManagedBuffer(
        new NioManagedBuffer(ByteBuffer.wrap(goodBytes)), injectError = false)
      val badBuf = new RecordingManagedBuffer(
        new NioManagedBuffer(ByteBuffer.wrap(goodBytes)), injectError = true)
      when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, 0, reduceId))))
        .thenReturn(goodBuf)
      when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, 1, reduceId))))
        .thenReturn(badBuf)

      val mapOutputTracker = mock(classOf[MapOutputTracker])
      val infos = Seq(
        (ShuffleBlockId(shuffleId, 0, reduceId), goodBytes.length.toLong, 0),
        (ShuffleBlockId(shuffleId, 1, reduceId), goodBytes.length.toLong, 1))
      when(mapOutputTracker.getMapSizesByExecutorId(
        shuffleId, 0, numMaps, reduceId, reduceId + 1))
        .thenReturn(Seq((localBlockManagerId, infos)).iterator)

      val shuffleHandle = {
        val dependency = mock(classOf[GpuShuffleDependency[Int, Int, Int]])
        when(dependency.serializer).thenReturn(serializer)
        when(dependency.aggregator).thenReturn(None)
        when(dependency.keyOrdering).thenReturn(None)
        new ShuffleHandleWithMetrics[Int, Int, Int](shuffleId, Map.empty, dependency)
      }

      val serializerManager = new SerializerManager(
        serializer,
        new SparkConf()
          .set(config.SHUFFLE_COMPRESS, false)
          .set(config.SHUFFLE_SPILL_COMPRESS, false))

      val taskContext = TaskContext.empty()
      val metrics = taskContext.taskMetrics.createTempShuffleReadMetrics()
      val shuffleReader = new RapidsShuffleThreadedReader[Int, Int](
        0, numMaps, reduceId, reduceId + 1, shuffleHandle, taskContext, metrics,
        maxBytesInFlight = 1024 * 1024, serializerManager, blockManager,
        mapOutputTracker = mapOutputTracker, numReaderThreads = numReaderThreads)

      var caught: Throwable = null
      try {
        val iter = shuffleReader.read()
        intercept[InjectedShuffleErrorInTests] {
          try {
            while (iter.hasNext) {
              val rec = iter.next()
              rec.asInstanceOf[Product2[Any, Any]]._2.asInstanceOf[ColumnarBatch].close()
            }
          } catch {
            case t: Throwable =>
              caught = t
              throw t
          }
        }
      } finally {
        taskContext.markTaskCompleted(Option(caught))
      }
      assert(goodBuf.callsToRetain === 1 && goodBuf.callsToRelease === 1)
      assert(badBuf.callsToRetain === 1 && badBuf.callsToRelease === 1)
    })
  }

  test("detectDirectLz4 closes encryption probe stream and skips probe for non-LZ4 env codec") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val localBmId = BlockManagerId("test-client", "test-client", 1)
      val blockId = ShuffleBlockId(47, 0, 13)
      val data = Array[Byte](1, 2, 3, 4)

      // 1. Encryption wrapper probe stream must be closed and direct LZ4 disabled.
      var encProbeClosed = false
      val encSerMgr = mock(classOf[SerializerManager])
      when(encSerMgr.encryptionEnabled).thenReturn(false)
      when(encSerMgr.wrapForEncryption(any(classOf[InputStream]))).thenAnswer { _ =>
        new InputStream {
          override def read(): Int = -1
          override def close(): Unit = { encProbeClosed = true }
        }
      }
      when(encSerMgr.wrapStream(any(), any(classOf[InputStream]))).thenAnswer { inv =>
        inv.getArgument[InputStream](1)
      }
      val bm1 = mock(classOf[BlockManager])
      when(bm1.blockManagerId).thenReturn(localBmId)
      when(bm1.getLocalBlockData(meq(blockId)))
        .thenReturn(new NioManagedBuffer(ByteBuffer.wrap(data)))
      val tc1 = TaskContext.empty()
      try {
        val iter = RapidsShuffleBlockFetcherIterator.makeThreadedIterator(
          tc1, bm1, SparkEnv.get,
          Seq((localBmId, Seq((blockId, data.length.toLong, 0)))).iterator,
          encSerMgr, tc1.taskMetrics.createTempShuffleReadMetrics(),
          fetchContinuousBlocksInBatch = false, numReaderThreads = 2)
        val (_, stream) = iter.next()
        assert(!stream.isInstanceOf[DirectKudoInputStreams.HostBufferReadable])
        assert(encProbeClosed, "Encryption probe InputStream must be closed")
        stream.close()
      } finally {
        tc1.markTaskCompleted(None)
      }

      // 2. Env-configured zstd codec skips wrapStream probing during makeThreadedIterator.
      val zstdSerMgr = mock(classOf[SerializerManager])
      when(zstdSerMgr.encryptionEnabled).thenReturn(false)
      val zstdEnv = mock(classOf[SparkEnv])
      when(zstdEnv.serializerManager).thenReturn(zstdSerMgr)
      when(zstdEnv.conf).thenReturn(
        new SparkConf(false)
          .set(config.SHUFFLE_COMPRESS, true)
          .set(config.IO_COMPRESSION_CODEC, "zstd"))
      val bm2 = mock(classOf[BlockManager])
      when(bm2.blockManagerId).thenReturn(localBmId)
      val tc2 = TaskContext.empty()
      try {
        RapidsShuffleBlockFetcherIterator.makeThreadedIterator(
          tc2, bm2, zstdEnv, Iterator.empty, zstdSerMgr,
          tc2.taskMetrics.createTempShuffleReadMetrics(),
          fetchContinuousBlocksInBatch = false, numReaderThreads = 2)
        verify(zstdSerMgr, never()).wrapStream(any(), any(classOf[InputStream]))
      } finally {
        tc2.markTaskCompleted(None)
      }
    })
  }

  test("end-to-end zero-copy LZ4 multithreaded shuffle read works with non-Kudo serializer") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val numReaderThreads = 2
      RapidsShuffleInternalManagerBase.startThreadPoolIfNeeded(0, numReaderThreads)

      val reduceId = 14
      val shuffleId = 48
      val numMaps = 2
      val batchesPerMap = 4
      val serializer = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array(IntegerType), RapidsConf.ShuffleKudoMode.CPU, useKudo = false, false)

      def makeNonKudoLz4Block(mapId: Int): Array[Byte] = {
        val raw = new ByteArrayOutputStream()
        val lz4 = new LZ4BlockOutputStream(raw, 4096)
        val ser = serializer.newInstance().serializeStream(lz4)
        (0 until batchesPerMap).foreach { b =>
          withResource(GpuColumnVector.emptyBatchFromTypes(Array.empty)) { emptyBatch =>
            ser.writeKey(mapId * 10 + b)
            ser.writeValue(GpuColumnVector.incRefCounts(emptyBatch))
          }
        }
        ser.close()
        raw.toByteArray
      }

      val block0 = makeNonKudoLz4Block(0)
      val block1 = makeNonKudoLz4Block(1)
      val buf0 = Unpooled.directBuffer(block0.length)
      buf0.writeBytes(block0)
      val buf1 = Unpooled.directBuffer(block1.length)
      buf1.writeBytes(block1)
      val netty0 = new NettyManagedBuffer(buf0)
      val netty1 = new NettyManagedBuffer(buf1)

      val blockManager = mock(classOf[BlockManager])
      val localBmId = BlockManagerId("test-client", "test-client", 1)
      when(blockManager.blockManagerId).thenReturn(localBmId)
      when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, 0, reduceId))))
        .thenReturn(netty0)
      when(blockManager.getLocalBlockData(meq(ShuffleBlockId(shuffleId, 1, reduceId))))
        .thenReturn(netty1)

      val mapOutputTracker = mock(classOf[MapOutputTracker])
      val infos = Seq(
        (ShuffleBlockId(shuffleId, 0, reduceId), block0.length.toLong, 0),
        (ShuffleBlockId(shuffleId, 1, reduceId), block1.length.toLong, 1))
      when(mapOutputTracker.getMapSizesByExecutorId(
        shuffleId, 0, numMaps, reduceId, reduceId + 1))
        .thenReturn(Seq((localBmId, infos)).iterator)

      val lz4SerMgr = new SerializerManager(
        serializer,
        new SparkConf()
          .set(config.SHUFFLE_COMPRESS, true)
          .set(config.IO_COMPRESSION_CODEC, "lz4"))

      val shuffleHandle = {
        val dependency = mock(classOf[GpuShuffleDependency[Int, Int, Int]])
        when(dependency.serializer).thenReturn(serializer)
        when(dependency.aggregator).thenReturn(None)
        when(dependency.keyOrdering).thenReturn(None)
        new ShuffleHandleWithMetrics[Int, Int, Int](shuffleId, Map.empty, dependency)
      }

      val tc = TaskContext.empty()
      try {
        val shuffleReader = new RapidsShuffleThreadedReader[Int, Int](
          0, numMaps, reduceId, reduceId + 1, shuffleHandle, tc,
          tc.taskMetrics.createTempShuffleReadMetrics(),
          maxBytesInFlight = 1024 * 1024, lz4SerMgr, blockManager,
          mapOutputTracker = mapOutputTracker, numReaderThreads = numReaderThreads)
        val results = shuffleReader.read().toArray
        try {
          assert(results.length === numMaps * batchesPerMap)
        } finally {
          results.foreach { r =>
            r.asInstanceOf[Product2[Any, Any]]._2.asInstanceOf[ColumnarBatch].close()
          }
        }
      } finally {
        tc.markTaskCompleted(None)
        netty0.release()
        netty1.release()
      }
      assert(buf0.refCnt() === 0)
      assert(buf1.refCnt() === 0)
    })
  }

  test("RapidsBufferReleasingInputStream releases buffer even when delegate close throws") {
    val testConf = new SparkConf(false)
    SparkSessionHolder.withSparkSession(testConf, _ => {
      val localBmId = BlockManagerId("test-client", "test-client", 1)
      val blockId = ShuffleBlockId(49, 0, 15)
      val underlying = new NioManagedBuffer(ByteBuffer.wrap(Array[Byte](1, 2, 3, 4)))
      val retainCount = new AtomicInteger(0)
      val releaseCount = new AtomicInteger(0)
      val buf = new ManagedBuffer {
        override def size(): Long = underlying.size()
        override def nioByteBuffer(): ByteBuffer = underlying.nioByteBuffer()
        override def convertToNetty(): AnyRef = underlying.convertToNetty()
        override def retain(): ManagedBuffer = {
          retainCount.incrementAndGet()
          underlying.retain()
        }
        override def release(): ManagedBuffer = {
          releaseCount.incrementAndGet()
          underlying.release()
        }
        override def createInputStream(): InputStream = {
          val del = underlying.createInputStream()
          new InputStream {
            override def read(): Int = del.read()
            override def close(): Unit = {
              del.close()
              throw new IOException("simulated close failure")
            }
          }
        }
      }
      val bm = mock(classOf[BlockManager])
      when(bm.blockManagerId).thenReturn(localBmId)
      when(bm.getLocalBlockData(meq(blockId))).thenReturn(buf)

      val ser = new GpuColumnarBatchSerializer(Map.empty.withDefaultValue(NoopMetric),
        Array.empty, RapidsConf.ShuffleKudoMode.CPU, true, false)
      val uncompSerMgr = new SerializerManager(
        ser, new SparkConf().set(config.SHUFFLE_COMPRESS, false))
      val tc = TaskContext.empty()
      try {
        val iter = RapidsShuffleBlockFetcherIterator.makeThreadedIterator(
          tc, bm, SparkEnv.get,
          Seq((localBmId, Seq((blockId, 4L, 0)))).iterator,
          uncompSerMgr, tc.taskMetrics.createTempShuffleReadMetrics(),
          fetchContinuousBlocksInBatch = false, numReaderThreads = 2)
        val (_, stream) = iter.next()
        intercept[IOException] {
          stream.close()
        }
        assert(retainCount.get() === 1)
        assert(releaseCount.get() === 1)
      } finally {
        tc.markTaskCompleted(None)
      }
    })
  }
}
