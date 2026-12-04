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

package com.nvidia.spark.rapids

import ai.rapids.cudf.{DefaultHostMemoryAllocator, HostMemoryAllocator, HostMemoryBuffer, MemoryBuffer, PageableMemoryPool, PinnedMemoryPool}
import com.nvidia.spark.rapids.RmmRapidsRetryIterator.BOOKKEEP_MEMORY
import com.nvidia.spark.rapids.jni.{CpuRetryOOM, RmmSpark}
import com.nvidia.spark.rapids.spill.SpillFramework

import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.rapids.GpuTaskMetrics

case class HostAllocResult(buffer: HostMemoryBuffer, isPinned: Boolean)

private[rapids] object HostSpillCoordinator extends Logging {
  val MAX_SPILL_RETRIES: Long = 10L
  val MAX_BLOCKING_RETRIES: Int = 1000

  def spillAndCheckRetry(
      allocSize: Long,
      retryCount: Long,
      budget: HostMemoryBudget): Boolean = {
    require(allocSize >= 0,
      s"spillAndCheckRetry invoked with invalid allocSize $allocSize")
    require(retryCount >= 0,
      s"spillAndCheckRetry invoked with invalid retryCount $retryCount")

    val store = SpillFramework.stores.hostStore
    val totalSize: Long = budget.getCurrentAllocated
    val attemptMsg = if (retryCount > 0) {
      s"Attempt $retryCount"
    } else {
      "First attempt"
    }

    val amountSpilled = store.spill(allocSize)
    if (amountSpilled == 0) {
      val shouldRetry = store.numHandles > 0
      val exhaustedMsg = s"Host store exhausted, unable to allocate $allocSize bytes. " +
        s"Total host allocated is $totalSize bytes. $attemptMsg."
      if (!shouldRetry) {
        logWarning(exhaustedMsg)
      } else {
        logWarning(s"$exhaustedMsg Attempting a retry.")
      }
      shouldRetry
    } else {
      logInfo(s"Spilled $amountSpilled bytes from the host store")
      true
    }
  }
}

private[rapids] object HostBufferEventHandlers {
  def setInitialEventHandler(
      buff: HostMemoryBuffer,
      handler: MemoryBuffer.EventHandler): Unit = {
    val previous = buff.setEventHandler(handler)
    if (previous != null) {
      buff.setEventHandler(MultiEventHandler(previous, handler))
    }
  }

  def addEventHandler(
      buff: HostMemoryBuffer,
      handler: MemoryBuffer.EventHandler): HostMemoryBuffer = {
    buff.synchronized {
      val previous = buff.getEventHandler
      val handlerToSet = if (previous != null) {
        MultiEventHandler(previous, handler)
      } else {
        handler
      }
      buff.setEventHandler(handlerToSet)
      buff
    }
  }

  private def removeEventHandlerFrom(
      multiEventHandler: MultiEventHandler,
      handler: MemoryBuffer.EventHandler): MemoryBuffer.EventHandler = {
    if (multiEventHandler.a == handler) {
      multiEventHandler.b
    } else if (multiEventHandler.b == handler) {
      multiEventHandler.a
    } else multiEventHandler.a match {
      case oldA: MultiEventHandler =>
        // From how the MultiEventHandler is set up we know that b cannot be one
        val newA = removeEventHandlerFrom(oldA, handler)
        MultiEventHandler(newA, multiEventHandler.b)
      case _ =>
        multiEventHandler
    }
  }

  def removeEventHandler(
      buff: HostMemoryBuffer,
      handler: MemoryBuffer.EventHandler): HostMemoryBuffer = {
    buff.synchronized {
      val newHandler = buff.getEventHandler match {
        case multi: MultiEventHandler =>
          removeEventHandlerFrom(multi, handler)
        case other =>
          if (other == handler) null else other
      }
      buff.setEventHandler(newHandler)
      buff
    }
  }

  private def findEventHandlerInternal[K](
      handler: MemoryBuffer.EventHandler,
      eh: PartialFunction[MemoryBuffer.EventHandler, K]): Option[K] = handler match {
    case multi: MultiEventHandler =>
      findEventHandlerInternal(multi.a, eh)
        .orElse(findEventHandlerInternal(multi.b, eh))
    case other =>
      eh.lift(other)
  }

  def findEventHandler[K](buff: HostMemoryBuffer)(
      eh: PartialFunction[MemoryBuffer.EventHandler, K]): Option[K] = {
    buff.synchronized {
      findEventHandlerInternal(buff.getEventHandler, eh)
    }
  }

  private case class MultiEventHandler(
      a: MemoryBuffer.EventHandler,
      b: MemoryBuffer.EventHandler)
    extends MemoryBuffer.EventHandler {
    override def invokeOnlyOnFinalClose(): Boolean = {
      a.invokeOnlyOnFinalClose && b.invokeOnlyOnFinalClose
    }

    override def onClosed(i: Int): Unit = {
      var t: Option[Throwable] = None
      try {
        a.onClosed(i)
      } catch {
        case e: Throwable =>
          t = Some(e)
      }
      try {
        b.onClosed(i)
      } catch {
        case e: Throwable =>
          t match {
            case Some(previousError) =>
              previousError.addSuppressed(e)
            case None =>
              t = Some(e)
          }
      }
      t.foreach { error =>
        throw error
      }
    }
  }
}

private abstract class HostAlloc(nonPinnedLimit: Long, protected val pageableLimit: Long)
    extends HostMemoryAllocator with Logging {
  protected val budget: HostMemoryBudget = new HostMemoryBudget(
    PinnedMemoryPool.getTotalPoolSizeBytes,
    pageableLimit,
    nonPinnedLimit)

  def getCurrentAllocated: Long = budget.getCurrentAllocated

  def getTotalLimit: Long = budget.totalLimit

  def getPinnedAllocated: Long = budget.getPinnedAllocated

  def getPageableAllocated: Long = budget.getPageableAllocated

  def getRawAllocated: Long = budget.getRawAllocated

  private class OnRawCloseCallback(ptr: Long, amount: Long)
      extends MemoryBuffer.EventHandler {
    override def invokeOnlyOnFinalClose(): Boolean = true

    override def onClosed(refCount: Int): Unit = {
      if (refCount == 0) {
        releaseRawAllocation(ptr, amount)
        HostMemoryDebugBookkeeper.onFree(ptr, amount)
      }
    }
  }

  private class OnPinnedCloseCallback(ptr: Long, amount: Long)
      extends MemoryBuffer.EventHandler {
    override def invokeOnlyOnFinalClose(): Boolean = true

    override def onClosed(refCount: Int): Unit = {
      if (refCount == 0) {
        releasePinned(ptr, amount)
        HostMemoryDebugBookkeeper.onFree(ptr, amount)
      }
    }
  }

  private def getHostAllocMetricsLogStr(metrics: GpuTaskMetrics): String = {
    val totalSize = GpuTaskMetrics.getHostBytesAllocated
    Option(TaskContext.get()).map { context =>
      val taskId = context.taskAttemptId()
      if (metrics != null) {
        val maxSize = metrics.getMaxHostBytesAllocated
        s"total size for task $taskId is $totalSize, max size is $maxSize"
      } else {
        s"total size for task $taskId is $totalSize, no task metrics registered"
      }
    }.getOrElse {
      if (metrics != null) {
        val maxSize = metrics.getMaxHostBytesAllocated
        s"allocated memory outside of a task context (total size $totalSize, max size $maxSize)"
      } else {
        s"allocated memory outside of a task context (total size $totalSize)"
      }
    }
  }

  private def notifyCpuDeallocateIfNeeded(ptr: Long, amount: Long): Unit = {
    RmmSpark.cpuReleaseFence()
    if (!RmmSpark.canSkipCpuRmmFastPath()) {
      RmmSpark.cpuDeallocate(ptr, amount)
    }
  }

  private def releasePinned(ptr: Long, amount: Long): Unit = {
    budget.releasePinned(amount)
    GpuTaskMetrics.decHostBytesAllocated(amount, isPinned = true)
    if (log.isTraceEnabled) {
      logTrace(getHostAllocMetricsLogStr(GpuTaskMetrics.getRegisteredOrNull))
    }
    notifyCpuDeallocateIfNeeded(ptr, amount)
  }

  protected final def releaseNonPinned(ptr: Long, amount: Long): Unit = {
    GpuTaskMetrics.decHostBytesAllocated(amount, isPinned = false)
    if (log.isTraceEnabled) {
      logTrace(getHostAllocMetricsLogStr(GpuTaskMetrics.getRegisteredOrNull))
    }
    notifyCpuDeallocateIfNeeded(ptr, amount)
  }

  private def releaseRawAllocation(ptr: Long, amount: Long): Unit = {
    budget.releaseRaw(amount)
    releaseNonPinned(ptr, amount)
  }

  protected final def trackPageableAllocation(amount: Long): Unit = {
    budget.recordPageable(amount)
  }

  protected final def untrackPageableAllocation(amount: Long): Unit = {
    budget.releasePageable(amount)
  }

  protected final def releasePageableAllocation(ptr: Long, amount: Long): Unit = {
    budget.releasePageable(amount)
    releaseNonPinned(ptr, amount)
  }

  private def tryAllocPinned(amount: Long): HostMemoryBuffer = {
    if (budget.pinnedLimit == 0L) {
      null
    } else {
      val b = PinnedMemoryPool.tryAllocate(amount)
      if (b != null) {
        budget.recordPinned(amount)
        try {
          HostBufferEventHandlers.setInitialEventHandler(
            b, new OnPinnedCloseCallback(b.getAddress, amount))
        } catch {
          case t: Throwable =>
            budget.releasePinned(amount)
            b.close()
            throw t
        }
      }
      b
    }
  }

  protected def tryAllocNonPinned(amount: Long): HostMemoryBuffer = {
    if (!budget.tryReserveRaw(amount)) {
      null
    } else {
      val buf = try {
        HostMemoryBuffer.allocateRaw(amount)
      } catch {
        case t: Throwable =>
          budget.releaseRaw(amount)
          throw t
      }
      try {
        HostBufferEventHandlers.setInitialEventHandler(
          buf, new OnRawCloseCallback(buf.getAddress, amount))
      } catch {
        case t: Throwable =>
          budget.releaseRaw(amount)
          buf.close()
          throw t
      }
      buf
    }
  }

  private def recordSuccessfulAlloc(
      buffer: HostMemoryBuffer,
      amount: Long,
      isPinned: Boolean,
      taskMetrics: GpuTaskMetrics): Unit = {
    val metrics = if (taskMetrics != null) {
      taskMetrics
    } else {
      GpuTaskMetrics.getRegisteredOrNull
    }
    GpuTaskMetrics.incHostBytesAllocated(amount, isPinned, metrics)
    HostMemoryDebugBookkeeper.onAlloc(buffer.getAddress, amount)
    if (log.isTraceEnabled) {
      logTrace(getHostAllocMetricsLogStr(metrics))
    }
  }

  private def tryAllocBackingFast(
      amount: Long,
      preferPinned: Boolean,
      taskMetrics: GpuTaskMetrics): HostMemoryBuffer = {
    var buffer: HostMemoryBuffer = null
    var isPinned = false
    if (preferPinned) {
      buffer = tryAllocPinned(amount)
      if (buffer != null) {
        isPinned = true
      } else {
        buffer = tryAllocNonPinned(amount)
      }
    } else {
      buffer = tryAllocNonPinned(amount)
      if (buffer == null) {
        buffer = tryAllocPinned(amount)
        isPinned = buffer != null
      }
    }
    if (buffer != null) {
      recordSuccessfulAlloc(buffer, amount, isPinned, taskMetrics)
    }
    buffer
  }

  private def allocSlowLoop(
      amount: Long,
      preferPinned: Boolean,
      blocking: Boolean,
      taskMetrics: GpuTaskMetrics): HostMemoryBuffer = {
    RmmSpark.enterCpuSlowPath()
    try {
      var buffer: HostMemoryBuffer = null
      var shouldRetry = true
      var count = 0
      while (buffer == null && shouldRetry &&
          (!blocking || count < HostSpillCoordinator.MAX_BLOCKING_RETRIES)) {
        count += 1
        var retryCount = 0L
        var isPinned = false
        var shouldRetryInternal = true
        val isRecursive = RmmSpark.preCpuAlloc(amount, blocking)
        var allocAttemptFinishedWithoutException = false
        try {
          do {
            if (preferPinned) {
              buffer = tryAllocPinned(amount)
              if (buffer != null) {
                isPinned = true
              } else {
                buffer = tryAllocNonPinned(amount)
                isPinned = false
              }
            } else {
              buffer = tryAllocNonPinned(amount)
              if (buffer != null) {
                isPinned = false
              } else {
                buffer = tryAllocPinned(amount)
                isPinned = true
              }
            }
            if (buffer == null) {
              shouldRetryInternal =
                HostSpillCoordinator.spillAndCheckRetry(amount, retryCount, budget)
              if (shouldRetryInternal) {
                retryCount += 1
              }
            }
          } while (buffer == null && shouldRetryInternal &&
            retryCount < HostSpillCoordinator.MAX_SPILL_RETRIES)
          allocAttemptFinishedWithoutException = true
        } finally {
          if (buffer != null) {
            recordSuccessfulAlloc(buffer, amount, isPinned, taskMetrics)
            RmmSpark.postCpuAllocSuccess(buffer.getAddress, amount, blocking, isRecursive)
            shouldRetry = false
          } else {
            val postFailedRetry = RmmSpark.postCpuAllocFailed(
              allocAttemptFinishedWithoutException, blocking, isRecursive)
            shouldRetry = if (blocking) true else postFailedRetry
          }
        }
      }
      buffer
    } finally {
      RmmSpark.exitCpuSlowPath()
    }
  }

  def tryAllocNoSpillWithMetrics(
      amount: Long,
      preferPinned: Boolean = true,
      taskMetrics: GpuTaskMetrics = null): Option[HostMemoryBuffer] = {
    if (budget.canNeverSucceed(amount)) {
      None
    } else if (RmmSpark.canSkipCpuRmmFastPath() && !BOOKKEEP_MEMORY) {
      Option(tryAllocBackingFast(amount, preferPinned, taskMetrics))
    } else {
      val isRecursive = RmmSpark.preCpuAlloc(amount, false)
      var buffer: HostMemoryBuffer = null
      var isPinned = false
      var allocFinishedWithoutException = false
      try {
        if (preferPinned) {
          buffer = tryAllocPinned(amount)
          if (buffer != null) {
            isPinned = true
          } else {
            buffer = tryAllocNonPinned(amount)
          }
        } else {
          buffer = tryAllocNonPinned(amount)
          if (buffer == null) {
            buffer = tryAllocPinned(amount)
            isPinned = buffer != null
          }
        }
        allocFinishedWithoutException = true
      } finally {
        if (buffer != null) {
          recordSuccessfulAlloc(buffer, amount, isPinned, taskMetrics)
          RmmSpark.postCpuAllocSuccess(buffer.getAddress, amount, false, isRecursive)
        } else {
          RmmSpark.postCpuAllocFailed(allocFinishedWithoutException, false, isRecursive)
        }
      }
      Option(buffer)
    }
  }

  def tryAllocWithMetrics(
      amount: Long,
      preferPinned: Boolean = true,
      taskMetrics: GpuTaskMetrics = null): Option[HostMemoryBuffer] = {
    if (budget.canNeverSucceed(amount)) {
      None
    } else {
      val fast = if (RmmSpark.canSkipCpuRmmFastPath() && !BOOKKEEP_MEMORY) {
        tryAllocBackingFast(amount, preferPinned, taskMetrics)
      } else {
        null
      }
      if (fast != null) {
        Some(fast)
      } else {
        Option(allocSlowLoop(amount, preferPinned, blocking = false, taskMetrics))
      }
    }
  }

  def allocWithMetrics(
      amount: Long,
      preferPinned: Boolean = true,
      taskMetrics: GpuTaskMetrics = null): HostMemoryBuffer = {
    budget.checkSize(amount)
    val fast = if (RmmSpark.canSkipCpuRmmFastPath() && !BOOKKEEP_MEMORY) {
      tryAllocBackingFast(amount, preferPinned, taskMetrics)
    } else {
      null
    }
    if (fast != null) {
      fast
    } else {
      val ret = allocSlowLoop(amount, preferPinned, blocking = true, taskMetrics)
      if (ret == null) {
        // This can happen if someone broke the rules and not all host memory is
        // spillable when doing an allocation, like if not all of the code has
        // been updated yet.
        val maxRetries = HostSpillCoordinator.MAX_BLOCKING_RETRIES
        throw new CpuRetryOOM(s"Could not complete allocation after $maxRetries retries")
      }
      ret
    }
  }

  override def allocate(amount: Long, preferPinned: Boolean): HostMemoryBuffer =
    allocWithMetrics(amount, preferPinned, null)

  override def allocate(amount: Long): HostMemoryBuffer =
    allocWithMetrics(amount, preferPinned = true, null)
}

private class RawHostAlloc(nonPinnedLimit: Long) extends HostAlloc(nonPinnedLimit, 0)

private class PooledHostAlloc(nonPinnedLimit: Long, poolLimit: Long)
    extends HostAlloc(nonPinnedLimit, poolLimit) {
  private class OnPooledCloseCallback(ptr: Long, amount: Long)
      extends MemoryBuffer.EventHandler {
    override def invokeOnlyOnFinalClose(): Boolean = true

    override def onClosed(refCount: Int): Unit = {
      if (refCount == 0) {
        releasePageableAllocation(ptr, amount)
        HostMemoryDebugBookkeeper.onFree(ptr, amount)
      }
    }
  }

  override protected def tryAllocNonPinned(amount: Long): HostMemoryBuffer = {
    // Pool sub-allocations use the reserved pool budget, not the raw budget.
    val pooled = if (amount > 0L) PageableMemoryPool.tryAllocate(amount) else null
    if (pooled != null) {
      trackPageableAllocation(amount)
      try {
        HostBufferEventHandlers.setInitialEventHandler(
          pooled,
          new OnPooledCloseCallback(pooled.getAddress, amount))
      } catch {
        case t: Throwable =>
          untrackPageableAllocation(amount)
          pooled.close()
          throw t
      }
      pooled
    } else {
      super.tryAllocNonPinned(amount)
    }
  }
}

/**
 * A new API for host memory allocation. This can be used to limit the amount of host memory.
 */
object HostAlloc extends Logging {
  @volatile private var singleton: HostAlloc = new RawHostAlloc(-1)

  private def getSingleton: HostAlloc = singleton

  def initialize(nonPinnedLimit: Long): Unit = synchronized {
    val pageableLimit = PageableMemoryPool.getTotalPoolSizeBytes
    singleton = if (pageableLimit > 0) {
      new PooledHostAlloc(nonPinnedLimit, pageableLimit)
    } else {
      new RawHostAlloc(nonPinnedLimit)
    }
    DefaultHostMemoryAllocator.set(singleton)
  }

  def tryAlloc(
      amount: Long,
      preferPinned: Boolean = true,
      taskMetrics: GpuTaskMetrics = null): Option[HostMemoryBuffer] = {
    getSingleton.tryAllocWithMetrics(amount, preferPinned, taskMetrics)
  }

  /**
   * Non-blocking allocation attempt that never triggers synchronous host-to-disk spill I/O.
   */
  def tryAllocNoSpill(
      amount: Long,
      preferPinned: Boolean = true,
      taskMetrics: GpuTaskMetrics = null): Option[HostMemoryBuffer] = {
    getSingleton.tryAllocNoSpillWithMetrics(amount, preferPinned, taskMetrics)
  }

  def alloc(
      amount: Long,
      preferPinned: Boolean = true,
      taskMetrics: GpuTaskMetrics = null): HostMemoryBuffer = {
    DefaultHostMemoryAllocator.get() match {
      case ha: HostAlloc =>
        ha.allocWithMetrics(amount, preferPinned, taskMetrics)
      case other if other.getClass == classOf[DefaultHostMemoryAllocator] =>
        getSingleton.allocWithMetrics(amount, preferPinned, taskMetrics)
      case other =>
        other.allocate(amount, preferPinned)
    }
  }

  /**
   * Get current host memory usage ratio (0.0 to 1.0).
   * Returns current allocated / limit.
   */
  def getUsageRatio(): Double = {
    val alloc = getSingleton
    val totalLimit = alloc.getTotalLimit
    if (totalLimit == Long.MaxValue) {
      0.0  // Unlimited, consider as 0% used
    } else {
      alloc.getCurrentAllocated.toDouble / totalLimit.toDouble
    }
  }

  /**
   * Check if host memory usage is below the given threshold (0.0 to 1.0).
   */
  def isUsageBelowThreshold(threshold: Double): Boolean = {
    getUsageRatio() < threshold
  }

  private[rapids] def getPinnedAllocatedBytes: Long = getSingleton.getPinnedAllocated

  private[rapids] def getPageablePooledAllocatedBytes: Long = getSingleton.getPageableAllocated

  private[rapids] def getRawAllocatedBytes: Long = getSingleton.getRawAllocated

  private[rapids] def setInitialEventHandler(
      buff: HostMemoryBuffer,
      handler: MemoryBuffer.EventHandler): Unit = {
    HostBufferEventHandlers.setInitialEventHandler(buff, handler)
  }

  def addEventHandler(
      buff: HostMemoryBuffer,
      handler: MemoryBuffer.EventHandler): HostMemoryBuffer = {
    HostBufferEventHandlers.addEventHandler(buff, handler)
  }

  def removeEventHandler(
      buff: HostMemoryBuffer,
      handler: MemoryBuffer.EventHandler): HostMemoryBuffer = {
    HostBufferEventHandlers.removeEventHandler(buff, handler)
  }

  def findEventHandler[K](buff: HostMemoryBuffer)(
      eh: PartialFunction[MemoryBuffer.EventHandler, K]): Option[K] = {
    HostBufferEventHandlers.findEventHandler(buff)(eh)
  }

  def getHostAllocBookkeepSummary(): String = {
    HostMemoryDebugBookkeeper.summary()
  }
}
