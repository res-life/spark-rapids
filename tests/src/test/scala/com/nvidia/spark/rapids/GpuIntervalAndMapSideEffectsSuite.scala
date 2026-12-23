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

import org.apache.spark.sql.catalyst.expressions.ExprId
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.rapids.{GpuAbs, GpuAdd, GpuArrayRepeat, GpuCreateMap, GpuMapFromArrays,
  GpuMapFromEntries, GpuStringToMap, GpuSubtract, GpuUnaryMinus}
import org.apache.spark.sql.rapids.shims.{GpuDivideDTInterval, GpuDivideYMInterval,
  GpuMultiplyDTInterval, GpuMultiplyYMInterval}
import org.apache.spark.sql.types.{ArrayType, DataType, DayTimeIntervalType, DoubleType,
  IntegerType, LongType, StringType, StructField, StructType, YearMonthIntervalType}
import org.apache.spark.sql.vectorized.ColumnarBatch

class GpuIntervalAndMapSideEffectsSuite extends GpuUnitTests {
  private val intCol = GpuBoundReference(0, IntegerType, nullable = true)(ExprId(0), "i")
  private val intNotNull = GpuBoundReference(1, IntegerType, nullable = false)(ExprId(1), "i_nn")
  private val strCol = GpuBoundReference(2, StringType, nullable = true)(ExprId(2), "s")
  private val ymCol = GpuBoundReference(
    3, YearMonthIntervalType(), nullable = true)(ExprId(3), "ym")
  private val dtCol = GpuBoundReference(
    4, DayTimeIntervalType(), nullable = true)(ExprId(4), "dt")
  private val intArrayCol = GpuBoundReference(
    5, ArrayType(IntegerType, containsNull = false), nullable = true)(ExprId(5), "arr")

  private val nullableKeyEntriesType = ArrayType(
    StructType(Seq(
      StructField("k", IntegerType, nullable = true),
      StructField("v", StringType, nullable = true))),
    containsNull = true)
  private val nonNullKeyEntriesType = ArrayType(
    StructType(Seq(
      StructField("k", IntegerType, nullable = false),
      StructField("v", StringType, nullable = true))),
    containsNull = false)
  private val nullableKeyEntries = GpuBoundReference(
    6, nullableKeyEntriesType, nullable = true)(ExprId(6), "entries_null_key")
  private val nonNullKeyEntries = GpuBoundReference(
    7, nonNullKeyEntriesType, nullable = true)(ExprId(7), "entries_nn_key")

  private case class SideEffectExpr(dataType: DataType) extends GpuLeafExpression {
    override def hasSideEffects: Boolean = true
    override def nullable: Boolean = false
    override def columnarEval(batch: ColumnarBatch): GpuColumnVector =
      throw new UnsupportedOperationException("test-only expression")
  }

  private def withMapKeyDedupPolicy(policy: String)(f: => Unit): Unit = {
    val conf = SQLConf.get
    val prev = conf.getConfString(SQLConf.MAP_KEY_DEDUP_POLICY.key, null)
    try {
      conf.setConfString(SQLConf.MAP_KEY_DEDUP_POLICY.key, policy)
      f
    } finally {
      if (prev == null) {
        conf.unsetConf(SQLConf.MAP_KEY_DEDUP_POLICY.key)
      } else {
        conf.setConfString(SQLConf.MAP_KEY_DEDUP_POLICY.key, prev)
      }
    }
  }

  test("interval multiply and divide report side effects unless num is a safe literal") {
    assert(GpuMultiplyYMInterval(ymCol, intCol).hasSideEffects)
    assert(GpuMultiplyYMInterval(ymCol, GpuLiteral(-1, IntegerType)).hasSideEffects)
    assert(GpuMultiplyYMInterval(ymCol, GpuLiteral(2, IntegerType)).hasSideEffects)
    assert(GpuMultiplyYMInterval(ymCol, GpuLiteral(1.0d, DoubleType)).hasSideEffects)
    assert(!GpuMultiplyYMInterval(ymCol, GpuLiteral(null, IntegerType)).hasSideEffects)
    assert(!GpuMultiplyYMInterval(ymCol, GpuLiteral(0, IntegerType)).hasSideEffects)
    assert(!GpuMultiplyYMInterval(ymCol, GpuLiteral(1, IntegerType)).hasSideEffects)
    assert(GpuMultiplyYMInterval(
      SideEffectExpr(YearMonthIntervalType()), GpuLiteral(1, IntegerType)).hasSideEffects)

    assert(GpuMultiplyDTInterval(dtCol, intCol).hasSideEffects)
    assert(GpuMultiplyDTInterval(dtCol, GpuLiteral(-1, IntegerType)).hasSideEffects)
    assert(GpuMultiplyDTInterval(dtCol, GpuLiteral(1.0d, DoubleType)).hasSideEffects)
    assert(!GpuMultiplyDTInterval(dtCol, GpuLiteral(0L, LongType)).hasSideEffects)
    assert(!GpuMultiplyDTInterval(dtCol, GpuLiteral(1L, LongType)).hasSideEffects)

    assert(GpuDivideYMInterval(ymCol, intCol).hasSideEffects)
    assert(GpuDivideYMInterval(ymCol, GpuLiteral(0, IntegerType)).hasSideEffects)
    assert(GpuDivideYMInterval(ymCol, GpuLiteral(-1, IntegerType)).hasSideEffects)
    assert(GpuDivideYMInterval(ymCol, GpuLiteral(2.0d, DoubleType)).hasSideEffects)
    assert(!GpuDivideYMInterval(ymCol, GpuLiteral(null, IntegerType)).hasSideEffects)
    assert(!GpuDivideYMInterval(ymCol, GpuLiteral(1, IntegerType)).hasSideEffects)
    assert(!GpuDivideYMInterval(ymCol, GpuLiteral(2, IntegerType)).hasSideEffects)
    assert(!GpuDivideYMInterval(ymCol, GpuLiteral(-2, IntegerType)).hasSideEffects)
    assert(GpuDivideYMInterval(
      SideEffectExpr(YearMonthIntervalType()), GpuLiteral(2, IntegerType)).hasSideEffects)

    assert(GpuDivideDTInterval(dtCol, intCol).hasSideEffects)
    assert(GpuDivideDTInterval(dtCol, GpuLiteral(0, IntegerType)).hasSideEffects)
    assert(GpuDivideDTInterval(dtCol, GpuLiteral(-1L, LongType)).hasSideEffects)
    assert(GpuDivideDTInterval(dtCol, GpuLiteral(2.0d, DoubleType)).hasSideEffects)
    assert(!GpuDivideDTInterval(dtCol, GpuLiteral(1000L, LongType)).hasSideEffects)
    assert(GpuDivideDTInterval(
      SideEffectExpr(DayTimeIntervalType()), GpuLiteral(2, IntegerType)).hasSideEffects)
  }

  test("interval add, subtract, unary minus, and abs report side effects with ANSI off") {
    assert(GpuUnaryMinus(ymCol, failOnError = false).hasSideEffects)
    assert(GpuUnaryMinus(dtCol, failOnError = false).hasSideEffects)
    assert(!GpuUnaryMinus(intCol, failOnError = false).hasSideEffects)

    assert(GpuAbs(ymCol, failOnError = false).hasSideEffects)
    assert(GpuAbs(dtCol, failOnError = false).hasSideEffects)
    assert(!GpuAbs(intCol, failOnError = false).hasSideEffects)

    assert(GpuAdd(ymCol, ymCol, failOnError = false)().hasSideEffects)
    assert(GpuAdd(dtCol, dtCol, failOnError = false)().hasSideEffects)
    assert(!GpuAdd(intCol, intCol, failOnError = false)().hasSideEffects)
    assert(GpuAdd(intCol, intCol, failOnError = true)().hasSideEffects)
    assert(GpuAdd(SideEffectExpr(IntegerType), intCol, failOnError = false)().hasSideEffects)

    assert(GpuSubtract(ymCol, ymCol, failOnError = false)().hasSideEffects)
    assert(GpuSubtract(dtCol, dtCol, failOnError = false)().hasSideEffects)
    assert(!GpuSubtract(intCol, intCol, failOnError = false)().hasSideEffects)
    assert(GpuSubtract(intCol, intCol, failOnError = true)().hasSideEffects)
    assert(GpuSubtract(SideEffectExpr(IntegerType), intCol, failOnError = false)().hasSideEffects)
  }

  test("map_from_entries reports side effects for duplicate policy, nullable keys, or children") {
    withMapKeyDedupPolicy("EXCEPTION") {
      assert(GpuMapFromEntries(nullableKeyEntries).hasSideEffects)
      assert(GpuMapFromEntries(nonNullKeyEntries).hasSideEffects)
    }
    withMapKeyDedupPolicy("LAST_WIN") {
      assert(GpuMapFromEntries(nullableKeyEntries).hasSideEffects)
      assert(!GpuMapFromEntries(nonNullKeyEntries).hasSideEffects)
      assert(GpuMapFromEntries(SideEffectExpr(nonNullKeyEntriesType)).hasSideEffects)
    }
  }

  test("map_from_arrays always reports side effects") {
    withMapKeyDedupPolicy("EXCEPTION") {
      assert(GpuMapFromArrays(intArrayCol, intArrayCol).hasSideEffects)
    }
    withMapKeyDedupPolicy("LAST_WIN") {
      assert(GpuMapFromArrays(intArrayCol, intArrayCol).hasSideEffects)
    }
  }

  test("str_to_map reports side effects for EXCEPTION policy or side-effecting children") {
    val comma = GpuLiteral(",", StringType)
    val colon = GpuLiteral(":", StringType)
    withMapKeyDedupPolicy("EXCEPTION") {
      assert(GpuStringToMap(strCol, comma, colon, ",", isPairDelimRegExp = false,
        ":", isKeyValueDelimRegExp = false).hasSideEffects)
    }
    withMapKeyDedupPolicy("LAST_WIN") {
      assert(!GpuStringToMap(strCol, comma, colon, ",", isPairDelimRegExp = false,
        ":", isKeyValueDelimRegExp = false).hasSideEffects)
      assert(GpuStringToMap(SideEffectExpr(StringType), comma, colon, ",",
        isPairDelimRegExp = false, ":", isKeyValueDelimRegExp = false).hasSideEffects)
    }
  }

  test("create_map reports side effects for nullable keys and multi-key EXCEPTION policy") {
    withMapKeyDedupPolicy("EXCEPTION") {
      assert(!GpuCreateMap(Seq.empty, useStringTypeWhenEmpty = false).hasSideEffects)
      assert(!GpuCreateMap(Seq(intNotNull, strCol), useStringTypeWhenEmpty = false).hasSideEffects)
      assert(GpuCreateMap(Seq(intCol, strCol), useStringTypeWhenEmpty = false).hasSideEffects)
      assert(GpuCreateMap(
        Seq(intNotNull, strCol, intNotNull, strCol),
        useStringTypeWhenEmpty = false).hasSideEffects)
    }
    withMapKeyDedupPolicy("LAST_WIN") {
      assert(!GpuCreateMap(Seq(intNotNull, strCol), useStringTypeWhenEmpty = false).hasSideEffects)
      assert(GpuCreateMap(Seq(intCol, strCol), useStringTypeWhenEmpty = false).hasSideEffects)
      assert(!GpuCreateMap(
        Seq(intNotNull, strCol, intNotNull, strCol),
        useStringTypeWhenEmpty = false).hasSideEffects)
      assert(GpuCreateMap(
        Seq(intNotNull, SideEffectExpr(StringType)),
        useStringTypeWhenEmpty = false).hasSideEffects)
    }
  }

  test("array_repeat reports side effects unless count is a non-positive or null literal") {
    assert(!GpuArrayRepeat(intCol, GpuLiteral(null, IntegerType)).hasSideEffects)
    assert(!GpuArrayRepeat(intCol, GpuLiteral(-1, IntegerType)).hasSideEffects)
    assert(!GpuArrayRepeat(intCol, GpuLiteral(0, IntegerType)).hasSideEffects)
    assert(GpuArrayRepeat(intCol, GpuLiteral(1, IntegerType)).hasSideEffects)
    assert(GpuArrayRepeat(intCol, GpuLiteral(1000000000, IntegerType)).hasSideEffects)
    assert(GpuArrayRepeat(intCol, GpuLiteral(Int.MaxValue, IntegerType)).hasSideEffects)
    assert(GpuArrayRepeat(intCol, intCol).hasSideEffects)
    assert(GpuArrayRepeat(SideEffectExpr(IntegerType), GpuLiteral(0, IntegerType)).hasSideEffects)
  }
}
