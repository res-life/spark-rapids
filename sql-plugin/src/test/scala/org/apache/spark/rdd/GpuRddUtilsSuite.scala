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
package org.apache.spark.rdd

import com.nvidia.spark.rapids.{GpuLocalLimitExec, GpuRangeExec, RapidsConf}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.{HashPartitioner, SparkConf, SparkContext, TaskContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.types.LongType
import org.apache.spark.util.CallSite

object GpuRddUtilsSuite {
  private def captureCallSiteA(sc: SparkContext): CallSite = sc.getCallSite()
  private def captureCallSiteB(sc: SparkContext): CallSite = sc.getCallSite()

  private val multiplyWithPartitionMeta: (TaskContext, Int, Iterator[Int]) => Iterator[(Int, Int)] =
    (tc, pid, it) => {
      require(tc != null, "TaskContext must not be null")
      require(tc.partitionId() == pid, s"Expected pid $pid, got ${tc.partitionId()}")
      it.map(v => (pid, v * 10))
    }

  private val passthroughPairs:
      (TaskContext, Int, Iterator[(Int, Int)]) => Iterator[(Int, Int)] =
    (_, _, it) => it
}

class GpuRddUtilsSuite extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private def sc: SparkContext = spark.sparkContext

  override def beforeAll(): Unit = {
    super.beforeAll()
    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .setAppName("GpuRddUtilsSuite")
      .set("spark.ui.enabled", "false")
      .set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1")
    spark = SparkSession.builder().config(conf)
      .config(RapidsConf.OP_TIME_TRACKING_RDD_ENABLED.key, "false")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) {
        spark.stop()
      }
    } finally {
      super.afterAll()
    }
  }

  test("withCachedCallSite handles null SparkContext") {
    assert(GpuRddUtils.withCachedCallSite(null) { 42 } == 42)
  }

  test("GpuExec reuses the outer call site across operators and restores the caller") {
    val id = AttributeReference("id", LongType, nullable = false)()
    val child = GpuRangeExec(0L, 0L, 1L, 1, Seq(id), 1024L)
    val rdd = GpuLocalLimitExec(1, child).executeColumnar()
    assert(rdd.creationSite == rdd.dependencies.head.rdd.creationSite)
    assert(sc.getLocalProperty(CallSite.SHORT_FORM) == null)
    assert(sc.getLocalProperty(CallSite.LONG_FORM) == null)
  }

  test("withCachedCallSite caches call site, reuses across nested calls, and restores on exit") {
    assert(sc.getLocalProperty(CallSite.SHORT_FORM) == null)
    assert(sc.getLocalProperty(CallSite.LONG_FORM) == null)

    val (csA, csB, nestedCs) = GpuRddUtils.withCachedCallSite(sc) {
      val shortProp = sc.getLocalProperty(CallSite.SHORT_FORM)
      val longProp = sc.getLocalProperty(CallSite.LONG_FORM)
      assert(shortProp != null && shortProp.nonEmpty)
      assert(longProp != null && longProp.nonEmpty)
      assert(shortProp != longProp)

      val a = GpuRddUtilsSuite.captureCallSiteA(sc)
      val b = GpuRddUtilsSuite.captureCallSiteB(sc)
      val nested = GpuRddUtils.withCachedCallSite(sc) {
        GpuRddUtilsSuite.captureCallSiteB(sc)
      }
      assert(a.shortForm == shortProp)
      assert(a.longForm == longProp)
      (a, b, nested)
    }
    assert(csA == csB)
    assert(csA == nestedCs)
    assert(sc.getLocalProperty(CallSite.SHORT_FORM) == null)
    assert(sc.getLocalProperty(CallSite.LONG_FORM) == null)
  }

  test("withCachedCallSite restores both properties on exception") {
    intercept[IllegalStateException] {
      GpuRddUtils.withCachedCallSite(sc) {
        assert(sc.getLocalProperty(CallSite.SHORT_FORM) != null)
        assert(sc.getLocalProperty(CallSite.LONG_FORM) != null)
        throw new IllegalStateException("boom")
      }
    }
    assert(sc.getLocalProperty(CallSite.SHORT_FORM) == null)
    assert(sc.getLocalProperty(CallSite.LONG_FORM) == null)
  }

  test("withCachedCallSite preserves full and partial outer call site properties") {
    sc.setLocalProperty(CallSite.SHORT_FORM, "outer-short")
    sc.setLocalProperty(CallSite.LONG_FORM, "outer-long")
    try {
      GpuRddUtils.withCachedCallSite(sc) {
        assert(sc.getLocalProperty(CallSite.SHORT_FORM) == "outer-short")
        assert(sc.getLocalProperty(CallSite.LONG_FORM) == "outer-long")
      }
      assert(sc.getLocalProperty(CallSite.SHORT_FORM) == "outer-short")
      assert(sc.getLocalProperty(CallSite.LONG_FORM) == "outer-long")
    } finally {
      sc.setLocalProperty(CallSite.SHORT_FORM, null)
      sc.setLocalProperty(CallSite.LONG_FORM, null)
    }

    sc.setLocalProperty(CallSite.SHORT_FORM, "partial-short")
    try {
      GpuRddUtils.withCachedCallSite(sc) {
        assert(sc.getLocalProperty(CallSite.SHORT_FORM) == "partial-short")
        assert(sc.getLocalProperty(CallSite.LONG_FORM) != null)
      }
      assert(sc.getLocalProperty(CallSite.SHORT_FORM) == "partial-short")
      assert(sc.getLocalProperty(CallSite.LONG_FORM) == null)
    } finally {
      sc.setLocalProperty(CallSite.SHORT_FORM, null)
      sc.setLocalProperty(CallSite.LONG_FORM, null)
    }
  }

  test("mapPartitionsNoClean executes with TaskContext, partition id, and preservesPartitioning") {
    val base = sc.parallelize(Seq(1, 2, 3, 4), 2)
    assert(base.scope.nonEmpty)
    val mapped = GpuRddUtils.mapPartitionsNoClean(base, GpuRddUtilsSuite.multiplyWithPartitionMeta)
    assert(mapped.scope.isEmpty)
    val collected = mapped.collect()
    assert(collected.map(_._2).sorted.sameElements(Array(10, 20, 30, 40)))
    assert(collected.map(_._1).toSet == Set(0, 1))

    val partitioner = new HashPartitioner(2)
    val partitioned = sc.parallelize(Seq((1, 10), (2, 20)), 2).partitionBy(partitioner)
    val dropped = GpuRddUtils.mapPartitionsNoClean(
      partitioned,
      GpuRddUtilsSuite.passthroughPairs,
      preservesPartitioning = false)
    assert(dropped.scope.isEmpty)
    assert(dropped.partitioner.isEmpty)

    val preserved = GpuRddUtils.mapPartitionsNoClean(
      partitioned,
      GpuRddUtilsSuite.passthroughPairs,
      preservesPartitioning = true)
    assert(preserved.scope.isEmpty)
    assert(preserved.partitioner.contains(partitioner))
    assert(preserved.collect().sorted.sameElements(Array((1, 10), (2, 20))))

    intercept[NullPointerException] {
      GpuRddUtils.mapPartitionsNoClean[Int, Int](null, (_, _, it) => it)
    }
    intercept[NullPointerException] {
      GpuRddUtils.mapPartitionsNoClean[Int, Int](base, null)
    }
  }
}
