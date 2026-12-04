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

package com.nvidia.spark.rapids.spill

import java.io.{BufferedInputStream, BufferedOutputStream, File, FileInputStream, FileOutputStream, IOException, RandomAccessFile}
import java.nio.ByteBuffer
import java.nio.channels.{FileChannel, WritableByteChannel}
import java.util.Objects

import scala.util.control.NonFatal

import com.nvidia.spark.rapids.Arm.{closeOnExcept, withResource}
import com.nvidia.spark.rapids.HostAlloc
import com.nvidia.spark.rapids.SegmentedHostOutputStream.OwnedBuffer

import org.apache.spark.internal.Logging
import org.apache.spark.sql.rapids.GpuTaskMetrics
import org.apache.spark.sql.rapids.execution.TrampolineUtil

object PartialFileStorageMode extends Enumeration {
  val FILE_ONLY, MEMORY_WITH_SPILL = Value
}

/** Marks only the expected acquire-after-close race; other lease failures must stay visible. */
private[rapids] final class ClosedPartialFileHandleException
    extends IllegalStateException("Cannot acquire a read lease on a closed partial file handle")

/**
 * A specialized spillable handle for partial files that provides unified write/read
 * interfaces for both file-based and memory-based (with spill support) storage.
 *
 * This handle is designed for scenarios where:
 * 1. When memory is scarce (usage > threshold), use file-based storage directly
 * 2. When memory is sufficient, use host memory buffer with automatic spill support
 *
 * Features:
 * - Unified write/read interface regardless of storage mode
 * - Protection from spill during write phase
 * - Sequential read support to avoid frequent stream open/close
 * - Automatic transition from memory to disk when spilled
 * - Dynamic buffer expansion when capacity is exceeded (up to configured max limit)
 * - Automatic fallback to file when expansion fails or conditions not met
 * - Predictive capacity sizing via optional hint provider
 *
 * @param storageMode Whether to use FILE_ONLY or MEMORY_WITH_SPILL
 * @param file File to use for FILE_ONLY mode or as spill target for MEMORY_WITH_SPILL
 * @param initialCapacity Initial capacity for buffer allocation (MEMORY_WITH_SPILL only)
 * @param maxBufferSize Maximum buffer size before spilling to disk
 * @param memoryThreshold Host memory usage threshold for buffer expansion decisions
 * @param priority Spill priority for memory-based mode
 * @param syncWrites Whether to force outstanding writes to disk
 * @param bufferedOutputStreamFactory Creates buffered streams for file writes
 * @param capacityHintProvider Optional function that provides capacity hints based on
 *                             current bytes written and required capacity. When provided,
 *                             buffer expansion will use this hint instead of simple doubling.
 *                             The function signature is:
 *                             `(currentBytesWritten, requiredCapacity) => suggestedCapacity`
 */
class SpillablePartialFileHandle private (
    storageMode: PartialFileStorageMode.Value,
    file: File,
    initialCapacity: Long,
    maxBufferSize: Long,
    memoryThreshold: Double,
    priority: Long,
    syncWrites: Boolean,
    bufferedOutputStreamFactory: FileOutputStream => BufferedOutputStream,
    capacityHintProvider: Option[(Long, Long) => Long],
    initialTaskMetrics: GpuTaskMetrics = null,
    retainRecords: Boolean)
  extends HostSpillableHandle[PartialFileBuffer] with Logging {

  // State management
  @volatile private var taskMetrics: GpuTaskMetrics = initialTaskMetrics
  @volatile private var spilledToDisk: Boolean = false
  override private[spill] var host: Option[PartialFileBuffer] = None
  // Keep this value stable from host-store registration through removal.
  @volatile private var trackedCapacity: Long = if (retainRecords) 0L else initialCapacity
  override def approxSizeInBytes: Long = trackedCapacity

  // Protect from spill during write phase
  @volatile private var protectedFromSpill: Boolean = true
  @volatile private var writeFinished: Boolean = false

  // Track if disk write savings have been recorded (to avoid double counting)
  @volatile private var diskWriteSavingsRecorded: Boolean = false

  // Behavior counters for statistics reporting
  @volatile private var expansionCount: Int = 0
  @volatile private var spillCount: Int = 0

  // Shuffle read-lease reference counting. Active consumers (retained buffers, input streams,
  // Netty file regions) hold leases so the physical close can be deferred until they finish.
  // Guarded by this handle's monitor; `closed` (from StoreHandle) marks the physical close.
  private var readRefCount: Int = 0
  private var closeRequested: Boolean = false
  // Guarded by this handle's monitor. Set during write() so doClose() waits before freeing `host`
  // without holding this monitor across expandBuffer()/HostAlloc (which can trigger spill scans).
  private var writeInProgress: Boolean = false

  // Write state
  private var writePosition: Long = 0L
  private var fileOutputStream: Option[FileOutputStream] = None
  private var bufferedOutputStream: Option[BufferedOutputStream] = None

  // Read state (for sequential read() method)
  private var readPosition: Long = 0L
  private var fileInputStream: Option[FileInputStream] = None
  private var bufferedInputStream: Option[BufferedInputStream] = None
  private var totalBytesWritten: Long = 0L

  // Random access read state (for concurrent readAt() method)
  private var randomAccessFile: Option[RandomAccessFile] = None
  private var fileChannel: Option[FileChannel] = None

  // Initialize host buffer for MEMORY_WITH_SPILL mode
  if (storageMode == PartialFileStorageMode.MEMORY_WITH_SPILL) {
    try {
      val buffer: PartialFileBuffer = if (retainRecords) {
        new OwnedRecordBuffer
      } else {
        new ContiguousPartialFileBuffer(
          HostAlloc.alloc(initialCapacity, preferPinned = false, taskMetrics))
      }
      host = Some(buffer)
      this.taskPriority = priority
      // Register owned segments once their final allocated capacity is known.
      if (!retainRecords) SpillFramework.stores.hostStore.trackNoSpill(this)
    } catch {
      case e: Exception =>
        logWarning(s"Failed to allocate initial buffer of $initialCapacity bytes, " +
          s"falling back to file-based storage", e)
        // Close the buffer if it was allocated before the failure so it isn't leaked.
        host.foreach(_.close())
        host = None
        taskMetrics = null
        trackedCapacity = 0L
        spilledToDisk = true
    }
  }

  /**
   * Check if we should use file for IO (either FILE_ONLY mode or spilled).
   */
  private def shouldUseFile: Boolean = {
    storageMode == PartialFileStorageMode.FILE_ONLY || spilledToDisk
  }

  /**
   * Expand host buffer capacity to meet required capacity.
   *
   * Only the contiguous native buffer uses capacity hints, limits and memory-pressure checks.
   * Owned records append their segments directly without entering this path.
   *
   * Conditions checked before expansion:
   * 1. New capacity does not exceed configured max buffer size limit
   * 2. Current memory usage is below configured threshold
   *
   * @param requiredCapacity The minimum capacity needed
   */
  private def expandBufferIfNeeded(requiredCapacity: Long): Unit = {
    host match {
      case Some(currentBuffer: ContiguousPartialFileBuffer)
          if requiredCapacity > currentBuffer.capacity =>
        val oldCapacity = currentBuffer.capacity

        // Calculate new capacity using hint provider if available, otherwise double
        var newCapacity = capacityHintProvider match {
          case Some(provider) =>
            // Use predictive capacity from hint provider
            val hintedCapacity = provider(writePosition, requiredCapacity)
            // Ensure the hint is at least requiredCapacity and reasonable
            val boundedHint = math.max(hintedCapacity, requiredCapacity)
            logDebug(s"Capacity hint provider suggested $hintedCapacity bytes, " +
              s"bounded to $boundedHint bytes (required=$requiredCapacity)")
            boundedHint
          case None =>
            // Fallback: keep doubling until >= requiredCapacity
            var cap = oldCapacity
            while (cap < requiredCapacity && cap < maxBufferSize) {
              cap = math.min(cap * 2, maxBufferSize)
            }
            cap
        }

        // Ensure newCapacity doesn't exceed maxBufferSize
        newCapacity = math.min(newCapacity, maxBufferSize)

        // Check if new capacity is still insufficient after expansion
        if (newCapacity < requiredCapacity) {
          logDebug(s"Buffer expansion cannot meet required capacity " +
            s"(need $requiredCapacity bytes, max limit is $maxBufferSize bytes), " +
            s"spilling to disk")
          spillBufferToFileAndSwitch(currentBuffer)
          return
        }

        // Check for Int.MaxValue limit due to ByteBuffer constraints
        if (newCapacity > Int.MaxValue) {
          logDebug(s"Buffer expansion would exceed ByteBuffer limit (Int.MaxValue) " +
            s"required by buffer.asByteBuffer() used during spill " +
            s"(need $newCapacity bytes, limit is ${Int.MaxValue} bytes), spilling to disk")
          spillBufferToFileAndSwitch(currentBuffer)
          return
        }

        // Check if memory usage is still below threshold
        if (!HostAlloc.isUsageBelowThreshold(memoryThreshold)) {
          logDebug(s"Memory usage above ${memoryThreshold * 100}% threshold, " +
            s"spilling to disk instead of expanding")
          spillBufferToFileAndSwitch(currentBuffer)
          return
        }

        // Only fall back to spilling currentBuffer for failures before newBuffer takes ownership.
        val newBufferOpt = try {
          // Allocate new larger buffer outside this handle's monitor so spill selection
          // triggered by HostAlloc cannot cycle with another handle's monitor.
          val allocated = new ContiguousPartialFileBuffer(
            HostAlloc.alloc(newCapacity, preferPinned = false, taskMetrics))
          closeOnExcept(allocated) { _ =>
            // Copy existing data
            allocated.buffer.copyFromHostBuffer(0, currentBuffer.buffer, 0, writePosition)
          }
          Some(allocated)
        } catch {
          case e: Exception =>
            logDebug(s"Failed to allocate buffer of $newCapacity bytes, " +
              s"spilling to disk", e)
            spillBufferToFileAndSwitch(currentBuffer)
            None
        }
        newBufferOpt.foreach { newBuffer =>
          // Remove old buffer tracking and swap host reference before closing old buffer
          SpillFramework.removeFromHostStore(this)
          synchronized {
            host = Some(newBuffer)
            trackedCapacity = newBuffer.capacity
          }
          currentBuffer.close()
          SpillFramework.stores.hostStore.trackNoSpill(this)

          expansionCount += 1
          logDebug(s"Expanded buffer from $oldCapacity to $newCapacity bytes " +
            s"(required $requiredCapacity bytes)")
        }
      case _ =>
    }
  }

  /** Move a sealed record into owned storage, or write its valid bytes to the destination. */
  def writeRecord(record: OwnedBuffer): Unit = withActiveWrite {
    val length = record.getCount
    host match {
      case Some(records: OwnedRecordBuffer) if length > 0 =>
        val needSpill = record.hasHeapSegments ||
          (records.capacity + records.estimatedAddedCapacity(record) > maxBufferSize) ||
          !HostAlloc.isUsageBelowThreshold(memoryThreshold)
        if (needSpill) {
          spillBufferToFileAndSwitch(records)
          withResource(record.takeBuffer()) { data =>
            ensureFileOutputStreamOpen()
            writeOwnedRecordToFile(data)
          }
        } else {
          closeOnExcept(record.takeBuffer())(records.append)
        }
        writePosition += length
      case _ if length > 0 && shouldUseFile =>
        withResource(record.takeBuffer()) { data =>
          ensureFileOutputStreamOpen()
          writeOwnedRecordToFile(data)
        }
        writePosition += length
      case _ =>
        withResource(record.takeBuffer()) { data =>
          if (length > 0) {
            writeOwnedBufferToContiguous(data)
          }
        }
    }
  }

  private def writeOwnedBufferToContiguous(data: OwnedBuffer): Unit = {
    val slices = data.peekSlices()
    val numSlices = slices.size()
    var i = 0
    while (i < numSlices) {
      val s = slices.get(i)
      if (s.length > 0) {
        if (s.isNative) {
          prepareWrite(s.length) match {
            case Some(contiguous: ContiguousPartialFileBuffer) =>
              contiguous.buffer.copyFromHostBuffer(
                writePosition, s.hostBuffer(), s.offset, s.length)
              writePosition += s.length
            case Some(other) =>
              val tmp = new Array[Byte](s.length)
              s.hostBuffer().getBytes(tmp, 0, s.offset, s.length)
              other.setBytes(writePosition, tmp, 0, s.length)
              writePosition += s.length
            case None =>
              bufferedOutputStream.get.flush()
              val bb = s.hostBuffer().asByteBuffer(s.offset, s.length)
              val ch = fileOutputStream.get.getChannel
              while (bb.hasRemaining) {
                ch.write(bb)
              }
              writePosition += s.length
          }
        } else {
          writeBytesInternal(s.heapBytes(), s.offset, s.length)
        }
      }
      i += 1
    }
  }

  private def writeOwnedRecordToFile(data: OwnedBuffer): Unit = {
    if (data.hasHeapSegments) {
      data.writeTo(bufferedOutputStream.get)
    } else {
      bufferedOutputStream.get.flush()
      data.writeToChannel(fileOutputStream.get.getChannel)
    }
  }

  def writeFrom(src: SpillablePartialFileHandle, srcOffset: Long, length: Long): Unit =
    withActiveWrite {
      if (length <= 0) return
      if (shouldUseFile) {
        ensureFileOutputStreamOpen()
        bufferedOutputStream.get.flush()
        val dstChannel = fileOutputStream.get.getChannel
        var pos = srcOffset
        var rem = length
        while (rem > 0) {
          val written = src.transferTo(pos, rem, dstChannel)
          if (written <= 0) {
            throw new IOException(
              s"Unexpected EOF transferring $length bytes at offset $pos (remaining=$rem)")
          }
          pos += written
          rem -= written
        }
        writePosition += length
      } else {
        val temp = new Array[Byte](math.min(length, 64 * 1024L).toInt)
        var pos = srcOffset
        var rem = length
        while (rem > 0) {
          val toRead = math.min(rem, temp.length.toLong).toInt
          val read = src.readAt(pos, temp, 0, toRead)
          if (read <= 0) {
            throw new IOException(s"Unexpected EOF reading $length bytes at offset $pos")
          }
          writeBytesInternal(temp, 0, read)
          pos += read
          rem -= read
        }
      }
    }

  /**
   * Spill current buffer content to file and switch to file-based mode.
   * Called when buffer expansion fails or capacity cannot grow further.
   */
  private def spillBufferToFileAndSwitch(buffer: PartialFileBuffer): Unit = {
    if (writePosition > 0) {
      withResource(new FileOutputStream(file)) { fos =>
        buffer.writeTo(fos, writePosition)
        if (syncWrites) {
          fos.getChannel.force(true)
        }
      }
    }

    // Release buffer and switch to file mode
    SpillFramework.removeFromHostStore(this)
    synchronized {
      host = None
      taskMetrics = null
      spilledToDisk = true
    }
    buffer.close()
    if (writePosition > 0) {
      spillCount += 1
    }

    logDebug(s"Spilled buffer to ${file.getAbsolutePath} during write " +
      s"($writePosition bytes), continuing write to file")
  }

  private def withActiveWrite(body: => Unit): Unit = {
    synchronized {
      if (closed || closeRequested) {
        throw new IllegalStateException("Partial file handle is closed")
      }
      if (writeFinished) {
        throw new IllegalStateException("Write phase already finished")
      }
      writeInProgress = true
    }
    try {
      body
    } finally {
      synchronized {
        writeInProgress = false
        notifyAll()
      }
    }
  }

  // Writes are single-threaded until finishWrite. Expansion may switch the destination to disk.
  private def prepareWrite(length: Int): Option[PartialFileBuffer] = {
    host match {
      case Some(records: OwnedRecordBuffer) if length > 0 =>
        val projected = records.capacity + records.estimatedAddedCapacityForWrite(length)
        if (projected > maxBufferSize || !HostAlloc.isUsageBelowThreshold(memoryThreshold)) {
          spillBufferToFileAndSwitch(records)
        }
      case _ =>
        expandBufferIfNeeded(writePosition + length)
    }
    if (shouldUseFile) ensureFileOutputStreamOpen()
    host
  }

  /**
   * Write a single byte to the partial file.
   * Coordinates with close()/doClose() via `writeInProgress` so the backing buffer
   * cannot be freed mid-write without holding the handle monitor across HostAlloc calls.
   */
  def write(b: Int): Unit = withActiveWrite(writeByteInternal(b))

  private def writeByteInternal(b: Int): Unit = {
    prepareWrite(1) match {
      case Some(records: OwnedRecordBuffer) =>
        try {
          records.setByte(writePosition, b.toByte)
        } catch {
          case e: Exception =>
            logDebug("Failed to allocate shared tail for byte write, spilling to disk", e)
            spillBufferToFileAndSwitch(records)
            ensureFileOutputStreamOpen()
            bufferedOutputStream.get.write(b)
        }
      case Some(buffer) => buffer.setByte(writePosition, b.toByte)
      case None => bufferedOutputStream.get.write(b)
    }
    writePosition += 1
  }

  /**
   * Write bytes to the partial file.
   * Coordinates with close()/doClose() via `writeInProgress` so the backing buffer
   * cannot be freed mid-write without holding the handle monitor across HostAlloc calls.
   */
  def write(bytes: Array[Byte], offset: Int, length: Int): Unit =
    withActiveWrite(writeBytesInternal(bytes, offset, length))

  private def writeBytesInternal(bytes: Array[Byte], offset: Int, length: Int): Unit = {
    if (!shouldUseFile) {
      Objects.requireNonNull(bytes, "bytes")
      if (offset < 0 || length < 0 || offset > bytes.length - length) {
        throw new IndexOutOfBoundsException()
      }
      if (length == 0) return
    }
    prepareWrite(length) match {
      case Some(records: OwnedRecordBuffer) =>
        try {
          records.setBytes(writePosition, bytes, offset, length)
        } catch {
          case e: Exception =>
            logDebug("Failed to allocate shared tail for bytes write, spilling to disk", e)
            spillBufferToFileAndSwitch(records)
            ensureFileOutputStreamOpen()
            bufferedOutputStream.get.write(bytes, offset, length)
        }
      case Some(buffer) => buffer.setBytes(writePosition, bytes, offset, length)
      case None => bufferedOutputStream.get.write(bytes, offset, length)
    }
    writePosition += length
  }

  /**
   * Finish write phase and enable spilling.
   * After this call, no more writes are allowed but reads can proceed.
   */
  def finishWrite(): Unit = {
    // Extract streams under lock, close them outside
    val (bos, fos) = synchronized {
      while (writeInProgress) {
        wait()
      }
      if (writeFinished || closed || closeRequested) {
        return
      }

      host match {
        case Some(records: OwnedRecordBuffer) if records.capacity > 0 =>
          trackedCapacity = records.capacity
          SpillFramework.stores.hostStore.trackNoSpill(this)
        case _ =>
      }
      writeFinished = true
      taskMetrics = null
      totalBytesWritten = writePosition
      protectedFromSpill = false

      val b = bufferedOutputStream
      val f = fileOutputStream
      bufferedOutputStream = None
      fileOutputStream = None
      (b, f)
    }

    // Close streams outside lock (IO operations can be slow)
    var failure: Throwable = null
    bos.foreach { s =>
      try {
        s.flush()
      } catch {
        case t: Throwable => failure = SpillFramework.addFailure(failure, t)
      } finally {
        try {
          s.close()
        } catch {
          case t: Throwable => failure = SpillFramework.addFailure(failure, t)
        }
      }
    }
    fos.foreach { s =>
      try {
        s.close()
      } catch {
        case t: Throwable => failure = SpillFramework.addFailure(failure, t)
      }
    }
    if (failure != null) {
      throw failure
    }
  }

  /**
   * Read bytes from the partial file sequentially.
   * Returns number of bytes actually read, or -1 if EOF.
   *
   * Note: This method is NOT thread-safe. Concurrent reads from multiple threads
   * are not supported. This class is designed for single-threaded sequential reads
   * in the shuffle merge phase (see RapidsShuffleInternalManagerBase.mergePartialFiles).
   *
   * Internal synchronization only protects against concurrent spill operations,
   * not concurrent read operations.
   */
  def read(bytes: Array[Byte], offset: Int, length: Int): Int = {
    if (!writeFinished) {
      throw new IllegalStateException("Cannot read before write is finished")
    }

    if (readPosition >= totalBytesWritten) {
      return -1  // EOF
    }

    val actualLength = SpillablePartialFileHandle.boundedReadLengthAsInt(
      length, totalBytesWritten - readPosition)

    def readFromFile(): Int = {
      ensureFileInputStreamOpen()
      val bytesRead = bufferedInputStream.get.read(bytes, offset, actualLength)
      if (bytesRead > 0) {
        readPosition += bytesRead
      }
      bytesRead
    }

    // FILE_ONLY mode or already spilled: read from file directly
    if (shouldUseFile) {
      return readFromFile()
    }

    // MEMORY_WITH_SPILL mode: need to coordinate with spill()
    // Fast check without lock
    if (spilledToDisk) {
      return readFromFile()
    }

    // Try to read from memory buffer with lock protection
    val fellBackToFile = synchronized {
      // Double-check after acquiring lock
      if (spilledToDisk) {
        // Spilled while waiting for lock; release monitor before reading from file.
        true
      } else {
        // Still in memory, read with lock held to prevent concurrent spill
        host match {
          case Some(buffer) =>
            buffer.getBytes(bytes, offset, readPosition, actualLength)
            readPosition += actualLength
            return actualLength
          case None =>
            throw new IllegalStateException(
              "Host buffer is null but spilledToDisk is false")
        }
      }
    }
    if (fellBackToFile) readFromFile() else -1
  }

  /**
   * Read bytes from a specific position into a byte array.
   * Thread-safe for concurrent reads from different positions.
   *
   * This is the primary read interface for this handle, used by:
   * - MultiSegmentInputStream for streaming reads
   * - MultiSegmentFileRegion for network transfer
   * - nioByteBuffer() for ManagedBuffer interface
   *
   * @param position starting position to read from (0-based)
   * @param bytes destination buffer
   * @param offset offset in destination buffer
   * @param length number of bytes to read
   * @return number of bytes actually read, or -1 if position >= totalBytesWritten
   */
  def readAt(position: Long, bytes: Array[Byte], offset: Int, length: Int): Int = {
    if (!writeFinished) {
      throw new IllegalStateException("Cannot read before write is finished")
    }

    if (position < 0 || position >= totalBytesWritten) {
      return -1
    }

    val actualLength = SpillablePartialFileHandle.boundedReadLengthAsInt(
      length, totalBytesWritten - position)
    if (actualLength <= 0) {
      return -1
    }

    def readFromFileChannel(): Int = {
      val ch = ensureFileChannelOpen()
      val buf = ByteBuffer.wrap(bytes, offset, actualLength)
      ch.read(buf, position)
    }

    // FILE_ONLY mode or already spilled: read from file directly
    if (shouldUseFile) {
      return readFromFileChannel()
    }

    // MEMORY_WITH_SPILL mode: need to coordinate with spill()
    // Fast check without lock
    if (spilledToDisk) {
      return readFromFileChannel()
    }

    // Try to read from memory buffer with lock protection
    val fellBackToFile = synchronized {
      // Double-check after acquiring lock
      if (spilledToDisk) {
        // Spilled while waiting for lock; release monitor before reading from file.
        true
      } else {
        // Still in memory, read with lock held to prevent concurrent spill
        host match {
          case Some(buffer) =>
            buffer.getBytes(bytes, offset, position, actualLength)
            return actualLength
          case None =>
            throw new IllegalStateException(
              "Host buffer is null but spilledToDisk is false")
        }
      }
    }
    if (fellBackToFile) readFromFileChannel() else -1
  }

  /**
   * Transfer up to `length` bytes starting at `position` into `target` using a single write
   * attempt (matching FileChannel.transferTo / Netty FileRegion semantics).
   *
   * @return number of bytes transferred (0 if a non-blocking target is not writable or
   *         length <= 0), or -1 if `position` is out of range or past EOF of the backing file.
   */
  def transferTo(position: Long, length: Long, target: WritableByteChannel): Long = {
    if (!writeFinished) {
      throw new IllegalStateException("Cannot read before write is finished")
    }
    if (length <= 0) {
      return 0L
    }
    if (position < 0 || position >= totalBytesWritten) {
      return -1L
    }
    val actualLength = math.min(length, totalBytesWritten - position)

    def transferFromFile(): Long = {
      val ch = ensureFileChannelOpen()
      val written = ch.transferTo(position, actualLength, target)
      if (written == 0L && position >= ch.size()) {
        -1L
      } else {
        written
      }
    }

    if (shouldUseFile || spilledToDisk) {
      return transferFromFile()
    }

    val fellBackToFile = synchronized {
      if (spilledToDisk) {
        true
      } else {
        host match {
          case Some(buffer) =>
            return buffer.transferTo(position, actualLength, target)
          case None =>
            throw new IllegalStateException("Host buffer is null but spilledToDisk is false")
        }
      }
    }
    if (fellBackToFile) {
      transferFromFile()
    } else {
      0L
    }
  }

  /**
   * Ensure FileChannel is open for random access reading.
   * Thread-safe: uses synchronized to prevent duplicate channel creation.
   */
  private def ensureFileChannelOpen(): FileChannel = synchronized {
    fileChannel.getOrElse {
      val raf = new RandomAccessFile(file, "r")
      randomAccessFile = Some(raf)
      val ch = raf.getChannel
      fileChannel = Some(ch)
      ch
    }
  }

  /**
   * Get total bytes written to this partial file.
   */
  def getTotalBytesWritten: Long = totalBytesWritten

  /**
   * Check if this handle is using MEMORY_WITH_SPILL mode.
   */
  def isMemoryBased: Boolean = storageMode == PartialFileStorageMode.MEMORY_WITH_SPILL

  /**
   * Check if memory-based data has been spilled to disk.
   * Always returns false for FILE_ONLY mode.
   */
  def isSpilled: Boolean = spilledToDisk

  /**
   * Check if this handle was created in FILE_ONLY mode.
   */
  def isFileOnly: Boolean = storageMode == PartialFileStorageMode.FILE_ONLY

  /**
   * Get the number of buffer expansions that occurred.
   */
  def getExpansionCount: Int = expansionCount

  /**
   * Get the number of times data was spilled to disk.
   */
  def getSpillCount: Int = spillCount

  /**
   * Override spillable to add write phase protection and actual state checks.
   * `approxSizeInBytes` stays stable once tracked; check write/spill state here.
   * No lock needed: protectedFromSpill is volatile.
   */
  override private[spill] def spillable: Boolean = {
    !protectedFromSpill && !spilledToDisk && super.spillable && host.nonEmpty
  }

  // Flag to prevent concurrent spill attempts (only accessed within synchronized blocks)
  private var spillInProgress: Boolean = false

  /**
   * Spill memory buffer to disk, as part of the shuffle commit
   */
  def spillForCommit(): Long = {
    spillInternal(commit = true)
  }

  /**
   * Spill memory buffer to disk, as part of memory pressure
   */
  override def spill(): Long = {
    spillInternal(commit = false)
  }

  /**
   * This method spills this handle to disk, and optionally tracks the time
   * and bytes written as a spill metric given it is caused by memory pressure,
   * which is signaled by commit = false.
   *
   * Following SpillFramework pattern: all state checks inside synchronized block.
   * IO operations are performed outside the synchronized block to allow
   * concurrent read() access to the buffer during the file write.
   *
   * @param commit if true, the spill is happening due to a shuffle commit phase
   *               do not track the time/bytes in our spill metric.
   * @return the number of bytes written to disk, or 0 if spilling was skipped
   */
  private def spillInternal(commit: Boolean): Long = {
    if (storageMode != PartialFileStorageMode.MEMORY_WITH_SPILL) {
      return 0L  // Nothing to spill for FILE_ONLY mode
    }

    // Check all conditions under lock (following SpillFramework pattern)
    val bufferToSpill = synchronized {
      // Commit needs a complete file. A concurrent pressure spill may still be writing it,
      // or may fail and leave this thread responsible for writing it.
      while (commit && spillInProgress) {
        wait()
      }
      if (spilledToDisk || spillInProgress || !writeFinished) {
        return 0L
      }

      host match {
        case Some(buffer) =>
          spillInProgress = true
          buffer
        case None =>
          return 0L  // Already spilled
      }
    }

    try {
      if (commit) {
        doSpill(bufferToSpill)
      } else {
        // we are spilling due to memory pressure. Lets measure the doSpill
        // time since it's not part of the regular shuffle commit.
        GpuTaskMetrics.get.spillToDiskTime {
          doSpill(bufferToSpill)
        }
      }
    } catch {
      case e: Throwable =>
        synchronized {
          spillInProgress = false
          notifyAll()
        }
        throw e
    }

    // Finalize spill under lock, then close buffer outside lock
    val (toClose, reportedBytes) = synchronized {
      spillInProgress = false
      notifyAll()  // Wake up any waiting doClose()

      // Check if doClose() already released the buffer while we were doing IO
      if (host.isEmpty) {
        // Buffer was already closed, nothing more to do
        (None, 0L)
      } else {
        spilledToDisk = true
        spillCount += 1
        SpillFramework.removeFromHostStore(this)
        host = None

        if (!commit) {
          // if we are not committing, we want to account for these bytes
          // in the spill to disk metric, otherwise we are going to account
          // for them in the shuffle write metric.
          TrampolineUtil.incTaskMetricsDiskBytesSpilled(totalBytesWritten)
        }

        logDebug(s"Spilled to ${file.getAbsolutePath} " +
          s"($totalBytesWritten bytes)")

        val reported = if (retainRecords && !commit) trackedCapacity else totalBytesWritten
        (Some(bufferToSpill), reported)
      }
    }
    toClose.foreach(_.close())
    reportedBytes
  }

  // Performs IO outside lock - read() can still access buffer during this time
  // Only to be called from spillInternal!
  private def doSpill(bufferToSpill: PartialFileBuffer): Unit = {
    val fos = new FileOutputStream(file)
    try {
      bufferToSpill.writeTo(fos, totalBytesWritten)
      if (syncWrites) {
        fos.getChannel.force(true)
      }
    } finally {
      fos.close()
    }
  }

  /**
   * Ensure file output stream is open for writing.
   * No lock needed: write() is single-threaded by design.
   */
  private def ensureFileOutputStreamOpen(): Unit = {
    if (fileOutputStream.isEmpty) {
      val fos = new FileOutputStream(file, true)  // append mode
      fileOutputStream = Some(fos)
      bufferedOutputStream = Some(bufferedOutputStreamFactory(fos))
    }
  }

  /**
   * Ensure file input stream is open for reading.
   * No lock needed: read() is single-threaded by design.
   */
  private def ensureFileInputStreamOpen(): Unit = {
    if (fileInputStream.isEmpty) {
      val fis = new FileInputStream(file)
      // Skip to current read position
      if (readPosition > 0) {
        var remaining = readPosition
        while (remaining > 0) {
          val skipped = fis.skip(remaining)
          if (skipped <= 0) {
            throw new IOException(s"Failed to skip to position $readPosition")
          }
          remaining -= skipped
        }
      }
      fileInputStream = Some(fis)
      bufferedInputStream = Some(new BufferedInputStream(fis, 64 * 1024))
    }
  }

  // ----- Shuffle read-lease lifecycle ----------------------------------------------------------
  // Shuffle cleanup (`MultithreadedShuffleBufferCatalog.unregisterShuffle`) can request a close
  // while retained buffers, input streams, or Netty file regions are still reading this handle.
  // `acquireRead`/`releaseRead` reference-count those active consumers, and `close()` requests the
  // physical close but defers it until the last lease is released. The physical close is
  // `doClose()`, which coordinates with an in-progress spill via `spillInProgress` (this handle
  // does not use the base `spilling` flag).

  /**
   * Acquire a read lease. Throws if the handle has already been physically closed.
   */
  private[rapids] def acquireRead(): Unit = synchronized {
    if (closed) {
      throw new ClosedPartialFileHandleException
    }
    readRefCount += 1
  }

  /**
   * Release a read lease, performing the deferred physical close if this was the last one. This
   * runs on consumer cleanup paths (Netty file-region deallocation, stream close, finally blocks),
   * so a close failure is logged and swallowed rather than propagated.
   */
  private[rapids] def releaseRead(): Unit = {
    val performClose = synchronized {
      if (readRefCount <= 0) {
        throw new IllegalStateException("releaseRead() without a matching acquireRead()")
      }
      readRefCount -= 1
      markCloseIfReady()
    }
    if (performClose) {
      closeQuietly()
    }
  }

  /**
   * True once the handle has been physically closed (distinct from a pending close request).
   */
  private[rapids] def isPhysicallyClosed: Boolean = synchronized { closed }

  /**
   * Request close of this handle. If no read leases are active it closes immediately; otherwise
   * the physical close is deferred until the last `releaseRead()`. A close failure here
   * propagates to the caller, per the normal `AutoCloseable` convention (the catalog and
   * writer/merge call sites wrap it). The quiet path is `releaseRead()`, used on consumer cleanup.
   */
  override def close(): Unit = {
    val performClose = synchronized {
      closeRequested = true
      markCloseIfReady()
    }
    if (performClose) {
      doClose()
    }
  }

  /**
   * Decide, under the handle monitor, whether the physical close should run now, setting `closed`
   * atomically with the decision so a concurrent `acquireRead` cannot slip in after we commit to
   * closing. Returns true iff the caller should run the physical close outside the lock.
   */
  private def markCloseIfReady(): Boolean = {
    if (closeRequested && readRefCount == 0 && !closed) {
      closed = true
      true
    } else {
      false
    }
  }

  /**
   * Runs the physical close, swallowing failures so a failed close cannot break a consumer's
   * release path (Netty file-region deallocation, stream close, finally blocks). Used by
   * `releaseRead()`; `close()` propagates instead.
   */
  private def closeQuietly(): Unit = {
    try {
      doClose()
    } catch {
      case e: InterruptedException =>
        // Log while the interrupt flag is clear, then restore it as the last action so the
        // logging framework's own (possibly interruptible) work isn't disrupted.
        logError("Interrupted while closing partial file handle", e)
        Thread.currentThread().interrupt()
      case NonFatal(e) =>
        logError("Failed to close partial file handle", e)
    }
  }

  /**
   * Close and cleanup resources.
   * This is where we record disk write savings: only if data was never spilled to disk
   * throughout the entire lifecycle (write phase + read phase), we count it as saved.
   */
  override private[spill] def doClose(): Unit = {
    var interrupted = false
    try {
      // Collect resources to close under lock, then close them outside lock
      val (buffer, bos, fos, bis, fis, fc, raf) = synchronized {
        // Wait for any in-progress spill or write to complete before closing buffer.
        // close() has already committed this handle's closed state, so cleanup must finish even
        // if this thread is interrupted while waiting. Restore the interrupt flag after cleanup.
        while (spillInProgress || writeInProgress) {
          try {
            wait()
          } catch {
            case _: InterruptedException =>
              interrupted = true
          }
        }

        // Record disk write savings for ESS + multi-batch merge scenario.
        // When ESS is enabled with multiple batches, partial files are merged into
        // a final file. If a partial file stayed in memory (not spilled), it avoided
        // an intermediate disk write. The task is still running during merge, so
        // GpuTaskMetrics.get is valid.
        if (storageMode == PartialFileStorageMode.MEMORY_WITH_SPILL &&
          !spilledToDisk && totalBytesWritten > 0 && !diskWriteSavingsRecorded) {
          GpuTaskMetrics.get.addDiskWriteSaved(totalBytesWritten)
          diskWriteSavingsRecorded = true
          logDebug(s"Recorded disk write savings in doClose: $totalBytesWritten bytes")
        }

        // Collect streams/channels to close
        val result = (host, bufferedOutputStream, fileOutputStream,
          bufferedInputStream, fileInputStream, fileChannel, randomAccessFile)

        // Clear references
        taskMetrics = null
        bufferedOutputStream = None
        fileOutputStream = None
        bufferedInputStream = None
        fileInputStream = None
        fileChannel = None
        randomAccessFile = None

        SpillFramework.removeFromHostStore(this)
        host = None

        result
      }

      try {
        // Close streams outside lock (IO operations can be slow)
        tryClose(bos, "bufferedOutputStream")
        tryClose(fos, "fileOutputStream")
        tryClose(bis, "bufferedInputStream")
        tryClose(fis, "fileInputStream")
        tryClose(fc, "fileChannel")
        tryClose(raf, "randomAccessFile")

        // Delete file if it exists
        if (file != null && file.exists()) {
          try {
            file.delete()
          } catch {
            case e: Exception =>
              logWarning(s"Failed to delete file ${file.getAbsolutePath}", e)
          }
        }
      } finally {
        buffer.foreach(_.close())
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt()
      }
    }
  }

  private def tryClose(closeable: Option[AutoCloseable], name: String): Unit = {
    closeable.foreach { c =>
      try {
        c.close()
      } catch {
        case e: Exception => logWarning(s"Failed to close $name", e)
      }
    }
  }
}

object SpillablePartialFileHandle extends Logging {

  private val DEFAULT_FILE_BUFFER_SIZE = 64 * 1024

  private[spill] def boundedReadLengthAsInt(requestedLength: Int, remainingBytes: Long): Int = {
    require(requestedLength >= 0, s"requestedLength must be non-negative: $requestedLength")
    require(remainingBytes >= 0, s"remainingBytes must be non-negative: $remainingBytes")
    math.min(requestedLength.toLong, remainingBytes).toInt
  }

  /**
   * Create a file-only handle.
   * Data is written directly to disk without using host memory.
   *
   * @param file File to write data to
   * @param syncWrites Whether to force outstanding writes to disk
   */
  def createFileOnly(file: File, syncWrites: Boolean = false):
  SpillablePartialFileHandle = {
    new SpillablePartialFileHandle(
      storageMode = PartialFileStorageMode.FILE_ONLY,
      file = file,
      initialCapacity = 0L,
      maxBufferSize = 0L,
      memoryThreshold = 0.0,
      priority = Long.MinValue,
      syncWrites = syncWrites,
      bufferedOutputStreamFactory = new BufferedOutputStream(_, DEFAULT_FILE_BUFFER_SIZE),
      capacityHintProvider = None,
      retainRecords = false)
  }

  private[spill] def createFileOnly(
      file: File,
      syncWrites: Boolean,
      bufferedOutputStreamFactory: FileOutputStream => BufferedOutputStream):
  SpillablePartialFileHandle = {
    new SpillablePartialFileHandle(
      storageMode = PartialFileStorageMode.FILE_ONLY,
      file = file,
      initialCapacity = 0L,
      maxBufferSize = 0L,
      memoryThreshold = 0.0,
      priority = Long.MinValue,
      syncWrites = syncWrites,
      bufferedOutputStreamFactory = bufferedOutputStreamFactory,
      capacityHintProvider = None,
      retainRecords = false)
  }

  /**
   * Create a memory-with-spill handle.
   * Ordinary writes use a native buffer that expands up to maxBufferSize and can spill
   * under native memory pressure. With retainRecords, the handle takes ownership of existing
   * host segments without expanding a partial buffer or triggering a spill. After the writer
   * finishes, host memory pressure can spill the completed segments.
   *
   * @param initialCapacity Initial off-heap allocation when retainRecords is false
   * @param maxBufferSize Maximum native buffer size before spilling
   * @param memoryThreshold Native memory usage threshold for buffer expansion decisions
   * @param spillFile File to use when spilling is required
   * @param priority Spill priority
   * @param syncWrites Whether to force outstanding writes to disk
   * @param capacityHintProvider Optional capacity hint, only used for contiguous storage.
   *                             Signature: (currentBytesWritten, requiredCapacity) =>
   *                             suggestedCapacity. When provided, buffer expansion will
   *                             use this hint instead of simple doubling strategy.
   * @param retainRecords Take ownership of serialized host segments directly.
   */
  def createMemoryWithSpill(
      initialCapacity: Long,
      maxBufferSize: Long,
      memoryThreshold: Double,
      spillFile: File,
      priority: Long = Long.MinValue,
      syncWrites: Boolean = false,
      capacityHintProvider: Option[(Long, Long) => Long] = None,
      taskMetrics: GpuTaskMetrics = null,
      retainRecords: Boolean = false):
  SpillablePartialFileHandle = {
    new SpillablePartialFileHandle(
      storageMode = PartialFileStorageMode.MEMORY_WITH_SPILL,
      file = spillFile,
      initialCapacity = initialCapacity,
      maxBufferSize = maxBufferSize,
      memoryThreshold = memoryThreshold,
      priority = priority,
      syncWrites = syncWrites,
      bufferedOutputStreamFactory = new BufferedOutputStream(_, DEFAULT_FILE_BUFFER_SIZE),
      capacityHintProvider = capacityHintProvider,
      initialTaskMetrics = taskMetrics,
      retainRecords = retainRecords)
  }
}
