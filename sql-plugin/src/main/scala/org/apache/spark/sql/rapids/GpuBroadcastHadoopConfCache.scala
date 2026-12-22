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
package org.apache.spark.sql.rapids

import org.apache.hadoop.conf.Configuration

import org.apache.spark.SparkContext
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.util.SerializableConfiguration

/**
 * Reuses Broadcast[SerializableConfiguration] instances on the driver when consecutive scans,
 * writes, or HadoopFileIO instances share an identical Hadoop Configuration snapshot.
 * Uses a single-pass lock-free MRU check for the common hit path and a bounded fallback cache.
 */
object GpuBroadcastHadoopConfCache {
  private final class Entry(
      val hash: Long,
      val size: Int,
      val map: java.util.HashMap[String, String],
      val bc: Broadcast[SerializableConfiguration])

  private val MAX_ENTRIES = 8
  @volatile private var ownerSc: SparkContext = null
  @volatile private var mruEntry: Entry = null
  private val entries = new java.util.ArrayList[Entry](MAX_ENTRIES)

  private def matchesEntry(
      conf: Configuration,
      map: java.util.HashMap[String, String]): Boolean = {
    val it = conf.iterator()
    while (it.hasNext) {
      val e = it.next()
      val k = e.getKey
      val v = e.getValue
      val cv = map.get(k)
      if (cv == null) {
        if (v != null || !map.containsKey(k)) return false
      } else if (!cv.equals(v)) {
        return false
      }
    }
    true
  }

  def getOrCreate(
      sc: SparkContext,
      hadoopConf: Configuration): Broadcast[SerializableConfiguration] = {
    // Single-pass lock-free MRU verification: 1 iterator pass, zero allocation on cache hits.
    val mru = mruEntry
    val mruMap = if (mru != null && (ownerSc eq sc) && !sc.isStopped) mru.map else null
    var mruMatch = mruMap != null
    var h = 0L
    var sz = 0
    val it = hadoopConf.iterator()
    while (it.hasNext) {
      val e = it.next()
      val k = e.getKey
      val v = e.getValue
      val kh = k.hashCode.toLong
      val vh = if (v != null) v.hashCode.toLong else 0L
      h ^= ((kh * 0x9E3779B97F4A7C15L) ^ java.lang.Long.rotateLeft(vh, 17))
      sz += 1
      if (mruMatch) {
        val cv = mruMap.get(k)
        if (cv == null) {
          if (v != null || !mruMap.containsKey(k)) mruMatch = false
        } else if (!cv.equals(v)) {
          mruMatch = false
        }
      }
    }
    if (mruMatch && mru.size == sz && mru.hash == h && (ownerSc eq sc) && !sc.isStopped) {
      return mru.bc
    }
    entries.synchronized {
      if ((ownerSc ne sc) || sc.isStopped) {
        entries.clear()
        mruEntry = null
        ownerSc = sc
      }
      var i = 0
      val n = entries.size()
      while (i < n) {
        val e = entries.get(i)
        if (e.hash == h && e.size == sz && matchesEntry(hadoopConf, e.map)) {
          mruEntry = e
          return e.bc
        }
        i += 1
      }
      val map = new java.util.HashMap[String, String](math.max(16, sz * 2))
      val it2 = hadoopConf.iterator()
      while (it2.hasNext) {
        val e = it2.next()
        map.put(e.getKey, e.getValue)
      }
      // Clone before broadcasting so subsequent mutations to the caller's Configuration
      // cannot corrupt the cached broadcast value.
      val bc = sc.broadcast(new SerializableConfiguration(new Configuration(hadoopConf)))
      val ne = new Entry(h, sz, map, bc)
      if (entries.size() >= MAX_ENTRIES) entries.remove(0)
      entries.add(ne)
      mruEntry = ne
      bc
    }
  }
}
