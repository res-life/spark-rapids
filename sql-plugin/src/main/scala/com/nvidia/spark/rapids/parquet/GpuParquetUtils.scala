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

package com.nvidia.spark.rapids.parquet

import java.util.Locale

import com.nvidia.spark.rapids.shims.parquet.GpuParquetUtilsShims
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ColumnChunkMetaData, ColumnPath}
import org.apache.parquet.schema.MessageType

import org.apache.spark.internal.Logging

object GpuParquetUtils extends Logging {
  /**
   * Trim block metadata to contain only the column chunks that occur in the specified schema.
   * The column chunks that are returned are preserved verbatim
   * (i.e.: file offsets remain unchanged).
   *
   * @param readSchema the clipped schema with physical column names
   * @param blocks the block metadata from the original Parquet file
   * @return the updated block metadata with undesired column chunks removed
   */
  @scala.annotation.nowarn(
    "msg=method getPath in class ColumnChunkMetaData is deprecated"
  )
  private val schemaPathSetCache =
    new java.util.WeakHashMap[MessageType, java.util.HashSet[ColumnPath]]()

  private def getPathSet(readSchema: MessageType): java.util.HashSet[ColumnPath] = {
    var ps = schemaPathSetCache.synchronized { schemaPathSetCache.get(readSchema) }
    if (ps == null) {
      val paths = readSchema.getPaths
      val n = paths.size()
      ps = new java.util.HashSet[ColumnPath](n * 2 + 1)
      var i = 0
      while (i < n) {
        ps.add(ColumnPath.get(paths.get(i): _*))
        i += 1
      }
      schemaPathSetCache.synchronized { schemaPathSetCache.put(readSchema, ps) }
    }
    ps
  }

  def clipBlocksToSchema(
      readSchema: MessageType,
      blocks: java.util.List[BlockMetaData],
      isCaseSensitive: Boolean): Seq[BlockMetaData] = {
    if (isCaseSensitive) {
      clipBlocksToSchema(readSchema, blocks)
    } else {
      val bn = blocks.size()
      if (bn == 0) return Seq.empty
      val rawPaths = readSchema.getPaths
      val pathSet = new java.util.HashSet[String](rawPaths.size() * 2)
      var pi = 0
      while (pi < rawPaths.size()) {
        pathSet.add(ColumnPath.get(rawPaths.get(pi): _*).toDotString.toLowerCase(Locale.ROOT))
        pi += 1
      }
      val out = new scala.collection.mutable.ArrayBuffer[BlockMetaData](bn)
      var bi = 0
      while (bi < bn) {
        val oldBlock = blocks.get(bi)
        val cols = oldBlock.getColumns
        val cn = cols.size()
        val kept = new scala.collection.mutable.ArrayBuffer[ColumnChunkMetaData](cn)
        var ci = 0
        while (ci < cn) {
          val c = cols.get(ci)
          if (pathSet.contains(c.getPath.toDotString.toLowerCase(Locale.ROOT))) kept += c
          ci += 1
        }
        out += newBlockMeta(oldBlock, kept.toSeq)
        bi += 1
      }
      out.toSeq
    }
  }

  def clipBlocksToSchema(
      readSchema: MessageType,
      blocks: java.util.List[BlockMetaData]): Seq[BlockMetaData] = {
    val bn = blocks.size()
    if (bn == 0) {
      return Seq.empty
    }
    val pathSet = getPathSet(readSchema)
    val out = new scala.collection.mutable.ArrayBuffer[BlockMetaData](bn)
    var bi = 0
    while (bi < bn) {
      val oldBlock = blocks.get(bi)
      val cols = oldBlock.getColumns
      val cn = cols.size()
      var allMatch = true
      var ci = 0
      while (ci < cn && allMatch) {
        if (!pathSet.contains(cols.get(ci).getPath)) {
          allMatch = false
        }
        ci += 1
      }
      if (allMatch) {
        out += oldBlock
      } else {
        val kept = new scala.collection.mutable.ArrayBuffer[ColumnChunkMetaData](cn)
        var k = 0
        while (k < cn) {
          val c = cols.get(k)
          if (pathSet.contains(c.getPath)) {
            kept += c
          }
          k += 1
        }
        out += newBlockMeta(oldBlock, kept.toSeq)
      }
      bi += 1
    }
    out.toSeq
  }

  /**
   * Build a new BlockMetaData from an existing one, but with a new set of column chunks metadata.
   *
   * @param existingMetadata the existing BlockMetaData to copy row count and row index offset from
   * @param columns the new column chunks to reference in the new BlockMetaData
   * @return the new BlockMetaData
   */
  def newBlockMeta(
      existingMetadata: BlockMetaData,
      columns: Seq[ColumnChunkMetaData]): BlockMetaData = {
    GpuParquetUtilsShims.newBlockMeta(existingMetadata, columns)
  }
}
