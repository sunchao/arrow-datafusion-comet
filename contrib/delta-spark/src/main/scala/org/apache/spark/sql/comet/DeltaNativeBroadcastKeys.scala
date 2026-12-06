/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.sql.comet

import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, Literal}
import org.apache.spark.sql.catalyst.optimizer.BuildLeft
import org.apache.spark.sql.execution.adaptive.BroadcastQueryStageExec
import org.apache.spark.sql.types.IntegralType

import org.apache.comet.serde.ExprOuterClass.Expr
import org.apache.comet.serde.OperatorOuterClass.{BuildSide, JoinType}
import org.apache.comet.serde.QueryPlanSerde.serializeDataType

private[comet] object DeltaNativeBroadcastKeys {
  def extract(join: CometBroadcastHashJoinExec, ordinal: Int): Option[Seq[Literal]] = {
    val buildLeft = join.buildSide == BuildLeft
    val stage = (if (buildLeft) join.left else join.right) match {
      case s: BroadcastQueryStageExec if s.isMaterialized && !s.hasFailed => s
      case _ => return None
    }
    val exchange = stage.broadcast match {
      case e: CometBroadcastExchangeExec => e
      case _ => return None
    }

    // Arrow stores the build output in column order, even when Spark's broadcast mode packs
    // multiple keys. Check the requested equality against the ordinals the native join reads.
    // Reused stages can rename attributes, so bind to the join children, not the exchange.
    val native = join.nativeOp.getHashJoin
    if (native.getJoinType != JoinType.Inner || native.hasCondition ||
      (native.getBuildSide == BuildSide.BuildLeft) != buildLeft) return None
    val left = join.leftKeys(ordinal)
    val right = join.rightKeys(ordinal)
    val leftKey = native.getLeftJoinKeys(ordinal)
    val rightKey = native.getRightJoinKeys(ordinal)
    def matches(key: Expression, output: Seq[Attribute], encoded: Expr): Boolean = key match {
      case a: Attribute if encoded.hasBound =>
        val slot = encoded.getBound
        output
          .lift(slot.getIndex)
          .exists(c => c.exprId == a.exprId && c.dataType == a.dataType) &&
        serializeDataType(a.dataType).contains(slot.getDatatype)
      case _ => false
    }
    if (!left.dataType.isInstanceOf[IntegralType] || left.dataType != right.dataType ||
      !matches(left, join.left.output, leftKey) || !matches(right, join.right.output, rightKey)) {
      return None
    }

    val column = (if (buildLeft) leftKey else rightKey).getBound.getIndex
    if (exchange.output(column).dataType != left.dataType) None
    else exchange.integralKeys(column)
  }
}
