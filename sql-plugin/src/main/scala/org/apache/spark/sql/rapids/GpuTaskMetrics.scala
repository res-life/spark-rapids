/*
 * Copyright (c) 2023-2026, NVIDIA CORPORATION.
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

package org.apache.spark.sql.rapids

import java.io.ObjectInputStream
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import ai.rapids.cudf.{NvtxColor, NvtxRange}
import com.nvidia.spark.rapids.{LimiterMetricsRecorder, NvtxId, NvtxRegistry, PerfIO}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.ScalableTaskCompletion.onTaskCompletion
import com.nvidia.spark.rapids.jni.RmmSpark

import org.apache.spark.{SparkContext, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.util.{AccumulatorV2, LongAccumulator, Utils}

class GpuTaskMetrics extends Serializable with Logging {
  private val semaphoreHoldingTime = new NanoSecondAccumulator
  private val semWaitTimeNs = new NanoSecondAccumulator
  private var retryCount = new LongAccumulator
  private var splitAndRetryCount = new LongAccumulator
  private var retryBlockTime = new NanoSecondAccumulator
  private var retryComputationTime = new NanoSecondAccumulator
  // onGpuTask means a task that has data in GPU memory.
  // Since it's not easy to decided if a task has data in GPU memory,
  // We only count the tasks that had held semaphore before,
  // so it's very likely to have data in GPU memory
  private var onGpuTasksInWaitingQueueAvgCount = new AvgLongAccumulator
  private var onGpuTasksInWaitingQueueMaxCount = new MaxLongAccumulator

  // This is used to track the max parallelism of multithreaded readers
  private var multithreadReaderMaxParallelism = new MaxLongAccumulator

  // This is used to track the maximum concurrent tasks in PrioritySemaphore
  private var maxConcurrentGpuTasks = new MaxLongAccumulator

  // Spill
  private var spillToHostTimeNs = new NanoSecondAccumulator
  private var spillToDiskTimeNs = new NanoSecondAccumulator
  private var readSpillFromHostTimeNs = new NanoSecondAccumulator
  private var readSpillFromDiskTimeNs = new NanoSecondAccumulator
  private var spillToHostBytes = new SizeInBytesAccumulator
  private var spillToDiskBytes = new SizeInBytesAccumulator
  private var outputBatchBytes = new SizeInBytesAccumulator

  private var maxDeviceMemoryBytes = new HighWatermarkAccumulator
  private var maxHostMemoryBytes = new HighWatermarkAccumulator
  private var maxPageableMemoryBytes = new HighWatermarkAccumulator
  private var maxPinnedMemoryBytes = new HighWatermarkAccumulator
  private var maxDiskMemoryBytes = new HighWatermarkAccumulator

  private var maxGpuFootprint = new SizeInBytesAccumulator

  // Disk write savings from SpillablePartialFileHandle
  private var diskWriteSavedBytes = new LongAccumulator

  // PerfIO S3 backend executor counts — each executor contributes 1 to its active backend
  // per stage, making it easy to see from the event log whether PerfIO is enabled on all nodes.
  private var perfioS3NettyExecutors = new LongAccumulator
  private var perfioS3CrtExecutors = new LongAccumulator
  private var perfioS3S3aExecutors = new LongAccumulator
  private var perfioS3IcebergFallbacks = new LongAccumulator
  private var perfioS3RequestLimiterTotalWaitTime = new NanoSecondAccumulator
  private var perfioS3RequestLimiterMaxWaitingRequests = new MaxLongAccumulator

  // GCS PerfIO executor counts split by the connector-repackaged SDK transport.
  private var perfioGcsHttpExecutors = new LongAccumulator
  private var perfioGcsGrpcExecutors = new LongAccumulator

  @transient private var maxHostBytesAllocated = new AtomicLong(0L)
  @transient private var maxPageableBytesAllocated = new AtomicLong(0L)
  @transient private var maxPinnedBytesAllocated = new AtomicLong(0L)

  private var maxDiskBytesAllocated: Long = 0

  def getDiskBytesAllocated: Long = GpuTaskMetrics.diskBytesAllocated.get()

  def getMaxDiskBytesAllocated: Long = maxDiskBytesAllocated

  def getHostBytesAllocated: Long = GpuTaskMetrics.getHostBytesAllocated

  def getMaxHostBytesAllocated: Long = maxHostBytesAllocated.get()

  def getMaxPageableBytesAllocated: Long = maxPageableBytesAllocated.get()

  def getMaxPinnedBytesAllocated: Long = maxPinnedBytesAllocated.get()

  private[rapids] def updateHostBytesPeak(
      hostTotal: Long,
      poolTotal: Long,
      isPinned: Boolean): Unit = {
    GpuTaskMetrics.updateMax(maxHostBytesAllocated, hostTotal)
    if (isPinned) {
      GpuTaskMetrics.updateMax(maxPinnedBytesAllocated, poolTotal)
    } else {
      GpuTaskMetrics.updateMax(maxPageableBytesAllocated, poolTotal)
    }
  }

  def incHostBytesAllocated(bytes: Long, isPinned: Boolean): Unit = {
    GpuTaskMetrics.incHostBytesAllocated(bytes, isPinned, this)
  }

  def decHostBytesAllocated(bytes: Long, isPinned: Boolean): Unit = {
    GpuTaskMetrics.decHostBytesAllocated(bytes, isPinned)
  }

  def incDiskBytesAllocated(bytes: Long): Unit = {
    GpuTaskMetrics.incDiskBytesAllocated(bytes)
    maxDiskBytesAllocated = maxDiskBytesAllocated.max(GpuTaskMetrics.diskBytesAllocated.get())
  }

  def decDiskBytesAllocated(bytes: Long): Unit = {
    GpuTaskMetrics.decDiskBytesAllocated(bytes)
  }

  @transient private lazy val metrics = Map[String, AccumulatorV2[_, _]](
    "gpuTime" -> semaphoreHoldingTime,
    "gpuSemaphoreWait" -> semWaitTimeNs,
    "gpuRetryCount" -> retryCount,
    "gpuSplitAndRetryCount" -> splitAndRetryCount,
    "gpuRetryBlockTime" -> retryBlockTime,
    "gpuRetryComputationTime" -> retryComputationTime,
    "gpuSpillToHostTime" -> spillToHostTimeNs,
    "gpuSpillToDiskTime" -> spillToDiskTimeNs,
    "gpuReadSpillFromHostTime" -> readSpillFromHostTimeNs,
    "gpuReadSpillFromDiskTime" -> readSpillFromDiskTimeNs,
    "gpuSpillToHostBytes" -> spillToHostBytes,
    "gpuSpillToDiskBytes" -> spillToDiskBytes,
    "gpuOutputBatchBytes" -> outputBatchBytes,
    "gpuMaxDeviceMemoryBytes" -> maxDeviceMemoryBytes,
    "gpuMaxHostMemoryBytes" -> maxHostMemoryBytes,
    "gpuMaxDiskMemoryBytes" -> maxDiskMemoryBytes,
    "gpuMaxPageableMemoryBytes" -> maxPageableMemoryBytes,
    "gpuMaxPinnedMemoryBytes" -> maxPinnedMemoryBytes,
    "gpuOnGpuTasksWaitingGPUAvgCount" -> onGpuTasksInWaitingQueueAvgCount,
    "gpuOnGpuTasksWaitingGPUMaxCount" -> onGpuTasksInWaitingQueueMaxCount,
    "gpuMaxTaskFootprint" -> maxGpuFootprint,
    "multithreadReaderMaxParallelism" -> multithreadReaderMaxParallelism,
    "gpuMaxConcurrentGpuTasks" -> maxConcurrentGpuTasks,
    "gpuDiskWriteSavedBytes" -> diskWriteSavedBytes,
    "perfio.s3.netty.executors" -> perfioS3NettyExecutors,
    "perfio.s3.crt.executors" -> perfioS3CrtExecutors,
    "perfio.s3.s3a.executors" -> perfioS3S3aExecutors,
    "perfio.s3.iceberg.fallbacks" -> perfioS3IcebergFallbacks,
    "perfio.gcs.http.executors" -> perfioGcsHttpExecutors,
    "perfio.gcs.grpc.executors" -> perfioGcsGrpcExecutors,
    "perfio.s3.requestLimiter.totalWaitTime" -> perfioS3RequestLimiterTotalWaitTime,
    "perfio.s3.requestLimiter.maxWaitingRequests" -> perfioS3RequestLimiterMaxWaitingRequests
  )

  def register(sc: SparkContext): Unit = {
    val level = sc.conf.get("spark.rapids.sql.metrics.level", "MODERATE")
    val essentialOnly = "ESSENTIAL".equalsIgnoreCase(level)
    val s3Perf = !essentialOnly && com.nvidia.spark.rapids.fileio.RapidsInputFiles.isS3PerfEnabled()
    val gcsPerf = !essentialOnly &&
      com.nvidia.spark.rapids.fileio.RapidsInputFiles.isGCSPerfEnabled()
    if (!s3Perf) {
      perfioS3NettyExecutors = null
      perfioS3CrtExecutors = null
      perfioS3S3aExecutors = null
      perfioS3IcebergFallbacks = null
      perfioS3RequestLimiterTotalWaitTime = null
      perfioS3RequestLimiterMaxWaitingRequests = null
    }
    if (!gcsPerf) {
      perfioGcsHttpExecutors = null
      perfioGcsGrpcExecutors = null
    }
    if (essentialOnly) {
      retryCount = null
      splitAndRetryCount = null
      retryBlockTime = null
      retryComputationTime = null
      onGpuTasksInWaitingQueueAvgCount = null
      onGpuTasksInWaitingQueueMaxCount = null
      multithreadReaderMaxParallelism = null
      maxConcurrentGpuTasks = null
      spillToHostTimeNs = null
      spillToDiskTimeNs = null
      readSpillFromHostTimeNs = null
      readSpillFromDiskTimeNs = null
      spillToHostBytes = null
      spillToDiskBytes = null
      outputBatchBytes = null
      maxDeviceMemoryBytes = null
      maxHostMemoryBytes = null
      maxPageableMemoryBytes = null
      maxPinnedMemoryBytes = null
      maxDiskMemoryBytes = null
      maxGpuFootprint = null
      diskWriteSavedBytes = null
    }
    metrics.foreach { case (k, m) =>
      if (m != null) {
        m.register(sc, Some(k), true)
      }
    }
  }

  def makeSureRegistered(): Unit = {
    // This is a noop for now, but need to make sure something happens
  }

  // Called by Java when deserializing an object
  private def readObject(in: ObjectInputStream): Unit = Utils.tryOrIOException {
    in.defaultReadObject()
    maxHostBytesAllocated = new AtomicLong(0L)
    maxPageableBytesAllocated = new AtomicLong(0L)
    maxPinnedBytesAllocated = new AtomicLong(0L)
    GpuTaskMetrics.registerOnTask(this)
  }

  private def timeIt[A](timer: NanoSecondAccumulator,
      range: String,
      color: NvtxColor,
      f: => A): A = {
    val start = System.nanoTime()
    withResource(new NvtxRange(range, color)) { _ =>
      try {
        f
      } finally {
        if (timer != null) timer.add(System.nanoTime() - start)
      }
    }
  }

  private def timeIt[A](timer: NanoSecondAccumulator,
                        range: NvtxId,
                        f: => A): A = {
    val start = System.nanoTime()
    range {
      try {
        f
      } finally {
        if (timer != null) timer.add(System.nanoTime() - start)
      }
    }
  }

  def getSemaphoreHoldingTime: Long = semaphoreHoldingTime.value.value

  def addSemaphoreHoldingTime(duration: Long): Unit = semaphoreHoldingTime.add(duration)

  def getSemWaitTime(): Long = semWaitTimeNs.value.value

  def semWaitTime[A](f: => A): A = timeIt(semWaitTimeNs, NvtxRegistry.ACQUIRE_GPU, f)

  def spillToHostTime[A](f: => A): A = {
    timeIt(spillToHostTimeNs, "spillToHostTime", NvtxColor.RED, f)
  }

  def spillToDiskTime[A](f: => A): A = {
    timeIt(spillToDiskTimeNs, "spillToDiskTime", NvtxColor.RED, f)
  }

  def readSpillFromHostTime[A](f: => A): A = {
    timeIt(readSpillFromHostTimeNs, "readSpillFromHostTime", NvtxColor.ORANGE, f)
  }

  def readSpillFromDiskTime[A](f: => A): A = {
    timeIt(readSpillFromDiskTimeNs, "readSpillFromDiskTime", NvtxColor.ORANGE, f)
  }

  def recordSpillToHost(sizeInBytes: Long): Unit = {
    if (spillToHostBytes != null) spillToHostBytes.add(sizeInBytes)
  }

  /**
   * Sums decoded scan bytes for the task. A task with more than one scan input
   * (e.g. a broadcast loop join) over-counts relative to the per-node SQL metric.
   */
  def recordOutputBatchBytes(bytes: Long): Unit = {
    if (outputBatchBytes != null) outputBatchBytes.add(bytes)
  }

  def recordSpillToDisk(sizeInBytes: Long): Unit = {
    if (spillToDiskBytes != null) spillToDiskBytes.add(sizeInBytes)
  }

  def updateRetry(taskAttemptId: Long): Unit = {
    val rc = RmmSpark.getAndResetNumRetryThrow(taskAttemptId)
    if (rc > 0 && retryCount != null) {
      retryCount.add(rc)
    }

    val src = RmmSpark.getAndResetNumSplitRetryThrow(taskAttemptId)
    if (src > 0 && splitAndRetryCount != null) {
      splitAndRetryCount.add(src)
    }

    val timeNs = RmmSpark.getAndResetBlockTimeNs(taskAttemptId)
    if (timeNs > 0 && retryBlockTime != null) {
      retryBlockTime.add(timeNs)
    }

    val compNs = RmmSpark.getAndResetComputeTimeLostToRetryNs(taskAttemptId)
    if (compNs > 0 && retryComputationTime != null) {
      retryComputationTime.add(compNs)
    }
  }

  def updateMaxMemory(taskAttemptId: Long): Unit = {
    val maxMem = RmmSpark.getAndResetGpuMaxMemoryAllocated(taskAttemptId)
    if (maxMem > 0 && maxDeviceMemoryBytes != null) {
      // These metrics track the max amount of memory that is allocated on the gpu and disk,
      // respectively, during the lifespan of a task. However, this update function only gets called
      // once on task completion, whereas the actual logic tracking of the max value during memory
      // allocations lives in the JNI. Therefore, we can stick the convention here of calling the
      // add method instead of adding a dedicated max method to the accumulator.
      if (maxDeviceMemoryBytes.value.value > 0) {
        logError(s"updateMaxMemory called twice for task $taskAttemptId with maxMem $maxMem")
      }
      maxDeviceMemoryBytes.add(maxMem)
    }
    val maxHost = maxHostBytesAllocated.get()
    if (maxHost > 0 && maxHostMemoryBytes != null) {
      maxHostMemoryBytes.add(maxHost)
    }
    val maxPageable = maxPageableBytesAllocated.get()
    if (maxPageable > 0 && maxPageableMemoryBytes != null) {
      maxPageableMemoryBytes.add(maxPageable)
    }
    val maxPinned = maxPinnedBytesAllocated.get()
    if (maxPinned > 0 && maxPinnedMemoryBytes != null) {
      maxPinnedMemoryBytes.add(maxPinned)
    }
    if (maxDiskBytesAllocated > 0 && maxDiskMemoryBytes != null) {
      maxDiskMemoryBytes.add(maxDiskBytesAllocated)
    }
  }

  def updateFootprint(taskAttemptId: Long): Unit = {
    val maxFootprint = RmmSpark.getMaxGpuTaskMemory(taskAttemptId)
    if (maxFootprint > 0 && maxGpuFootprint != null) {
      maxGpuFootprint.setValue(maxFootprint)
    }
  }

  def recordOnGpuTasksWaitingNumber(num: Int): Unit = {
    if (num > 0) {
      if (onGpuTasksInWaitingQueueAvgCount != null) onGpuTasksInWaitingQueueAvgCount.add(num)
      if (onGpuTasksInWaitingQueueMaxCount != null) onGpuTasksInWaitingQueueMaxCount.add(num)
    }
  }

  def recordConcurrentGpuTasks(currentConcurrentTasks: Long): Unit = {
    if (maxConcurrentGpuTasks != null) maxConcurrentGpuTasks.add(currentConcurrentTasks)
  }

  def updateMultithreadReaderMaxParallelism(parallelism: Long): Unit = {
    if (multithreadReaderMaxParallelism != null) multithreadReaderMaxParallelism.add(parallelism)
  }

  def addDiskWriteSaved(bytes: Long): Unit = {
    if (diskWriteSavedBytes != null) diskWriteSavedBytes.add(bytes)
  }

  /**
   * Records this executor's PerfIO S3 backend exactly once per stage (per GpuTaskMetrics
   * instance). Call from task code on any S3 read path. Uses the accumulator ID as a key
   * to prevent double-counting — each new stage creates fresh accumulators with new IDs.
   */
  def recordPerfioS3BackendOnce(): Unit = {
    val acc = PerfIO.s3BackendName match {
      case "netty" => perfioS3NettyExecutors
      case "crt"   => perfioS3CrtExecutors
      case _       => perfioS3S3aExecutors
    }
    recordPerfioBackendOnce(acc)
  }

  /**
   * Metric recording must never fail a task, so an accumulator that is not registered yet
   * (AccumulatorV2.id throws) is ignored.
   */
  private def recordPerfioBackendOnce(acc: LongAccumulator): Unit = {
    if (acc == null) return
    try {
      if (PerfIO.reportedBackendAccIds.add(acc.id)) {
        acc.add(1L)
      }
    } catch {
      case _: IllegalArgumentException | _: IllegalStateException =>
        // accumulator not yet registered; no-op
    }
  }

  /** Records this executor after a GCS PerfIO read succeeds, once per stage. */
  def recordPerfioGCSBackendOnce(): Unit = {
    val acc = PerfIO.gcsBackendName match {
      case "grpc" => perfioGcsGrpcExecutors
      case _      => perfioGcsHttpExecutors
    }
    recordPerfioBackendOnce(acc)
  }

  def recordPerfioS3IcebergFallback(): Unit = {
    if (perfioS3IcebergFallbacks != null) perfioS3IcebergFallbacks.add(1L)
  }

  @transient private lazy val requestLimiterMetricsRecorder = new LimiterMetricsRecorder {
    override def recordWaitTime(waitTimeNanos: Long): Unit = {
      if (perfioS3RequestLimiterTotalWaitTime != null) {
        perfioS3RequestLimiterTotalWaitTime.add(waitTimeNanos)
      }
    }

    override def recordWaitingRequests(waitingRequests: Int): Unit = {
      if (perfioS3RequestLimiterMaxWaitingRequests != null) {
        perfioS3RequestLimiterMaxWaitingRequests.add(waitingRequests.toLong)
      }
    }
  }

  def perfioS3RequestLimiterMetricsRecorder: LimiterMetricsRecorder =
    requestLimiterMetricsRecorder
}

/**
 * Provides task level metrics
 */
object GpuTaskMetrics extends Logging {
  private val taskLevelMetrics = new ConcurrentHashMap[Long, GpuTaskMetrics]()

  private val pageableBytesAllocated = new AtomicLong(0)
  private val pinnedBytesAllocated = new AtomicLong(0)
  private val diskBytesAllocated = new AtomicLong(0)

  private def updateMax(target: AtomicLong, value: Long): Unit = {
    var current = target.get()
    while (value > current && !target.compareAndSet(current, value)) {
      current = target.get()
    }
  }

  def getHostBytesAllocated: Long = pinnedBytesAllocated.get() + pageableBytesAllocated.get()

  def incHostBytesAllocated(
      bytes: Long,
      isPinned: Boolean,
      taskMetrics: GpuTaskMetrics): Unit = {
    val newPoolTotal = if (isPinned) {
      pinnedBytesAllocated.addAndGet(bytes)
    } else {
      pageableBytesAllocated.addAndGet(bytes)
    }
    if (taskMetrics != null) {
      val otherPoolTotal = if (isPinned) {
        pageableBytesAllocated.get()
      } else {
        pinnedBytesAllocated.get()
      }
      taskMetrics.updateHostBytesPeak(newPoolTotal + otherPoolTotal, newPoolTotal, isPinned)
    }
  }

  def decHostBytesAllocated(bytes: Long, isPinned: Boolean): Unit = {
    if (isPinned) {
      pinnedBytesAllocated.addAndGet(-bytes)
    } else {
      pageableBytesAllocated.addAndGet(-bytes)
    }
  }

  def incDiskBytesAllocated(bytes: Long): Unit = {
    diskBytesAllocated.addAndGet(bytes)
  }

  def decDiskBytesAllocated(bytes: Long): Unit = {
    diskBytesAllocated.addAndGet(-bytes)
  }

  def registerOnTask(metrics: GpuTaskMetrics): Unit = {
    val tc = TaskContext.get()
    if (tc != null) {
      val id = tc.taskAttemptId()
      // avoid double registering the task metrics...
      if (taskLevelMetrics.putIfAbsent(id, metrics) == null) {
        onTaskCompletion(tc, tc =>
          taskLevelMetrics.remove(tc.taskAttemptId())
        )
      }
    }
  }

  def getRegisteredOrNull: GpuTaskMetrics = {
    val tc = TaskContext.get()
    if (tc == null) {
      null
    } else {
      taskLevelMetrics.get(tc.taskAttemptId())
    }
  }

  /** Read the current task's semaphore wait without creating fallback metrics. */
  def getCurrentSemWaitTime: Long = {
    val metrics = getRegisteredOrNull
    if (metrics == null) 0L else metrics.getSemWaitTime()
  }

  def get: GpuTaskMetrics = {
    val metrics = getRegisteredOrNull
    // As a backstop better to not have metrics than to crash...
    // Spark does this too for regular task metrics
    if (metrics != null) metrics else new GpuTaskMetrics
  }
}
