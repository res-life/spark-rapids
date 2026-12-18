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

import java.io.{ByteArrayOutputStream, ObjectOutputStream}

import com.nvidia.spark.rapids._
import com.nvidia.spark.rapids.Arm.withResource
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, SortOrder}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.rapids.GpuGreaterThan
import org.apache.spark.sql.types.LongType

class GpuColumnarRddSuite extends AnyFunSuite {
  // A SparkPlan may itself be serializable. Check the graph the serializer actually visits.
  private class CheckPlanCapture extends ObjectOutputStream(new ByteArrayOutputStream()) {
    enableReplaceObject(true)

    override protected def replaceObject(obj: AnyRef): AnyRef = obj match {
      case plan: SparkPlan => fail(s"Task closure captured ${plan.nodeName}")
      case other => other
    }
  }

  test("columnar operators build serializable RDDs without a plan or extra operation scope") {
    val spark = SparkSession.builder().master("local[1]")
      .config(RapidsConf.OP_TIME_TRACKING_RDD_ENABLED.key, "false")
      .getOrCreate()
    try {
      val id = AttributeReference("id", LongType, nullable = false)()
      // An empty range has no upstream task closure of its own.
      val input = GpuRangeExec(0L, 0L, 1L, 1, Seq(id), 1024L)
      val order = Seq(SortOrder(id, Ascending))
      val projection = List(GpuAlias(id, "key")())
      val operators = Seq[GpuExec](
        GpuProjectExec(projection, input)(),
        GpuFilterExec(GpuGreaterThan(id, GpuLiteral(0L)), input)(),
        GpuCoalesceBatches(GpuProjectExec(Nil, input)(), RequireSingleBatch),
        GpuCoalesceBatches(input, TargetSize(1024L)),
        GpuCoalesceBatches(input, BatchedByKey(order)(order)),
        GpuShuffleCoalesceExec(input, 1024L),
        GpuSortExec(order, false, input, OutOfCoreSort)(order),
        GpuSortExec(order, false, input, SortEachBatch)(order),
        GpuGlobalLimitExec(3, input, offset = 1),
        GpuTopN(3, order, projection, input, offset = 1)(order),
        GpuTopN(3, order, input.output, input)(order))

      operators.foreach { op =>
        withClue(s"${op.nodeName}: ") {
          // Bypass SparkPlan.executeQuery's outer SQL scope to detect mapPartitions.withScope.
          val rdd = op.doExecuteColumnar()
          assert(rdd.isInstanceOf[MapPartitionsRDD[_, _]])
          assert(rdd.scope.isEmpty)
          withResource(new CheckPlanCapture) { out =>
            out.writeObject(rdd)
          }
        }
      }
    } finally {
      spark.stop()
    }
  }
}
