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

package org.apache.spark.sql.execution

import org.apache.spark.sql.catalyst.expressions.{BoundReference, Literal}
import org.apache.spark.sql.catalyst.optimizer.BuildLeft
import org.apache.spark.sql.catalyst.plans.physical.BroadcastDistribution
import org.apache.spark.sql.execution.adaptive.BroadcastQueryStageExec
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, HashedRelation, HashedRelationBroadcastMode, HashJoin}
import org.apache.spark.sql.types.IntegralType

/** Read one integral key from the JVM broadcast already required by this join. */
private[sql] object DeltaBroadcastKeys {
  private val MaxRows = 512

  // Reading broadcast.value can deserialize the whole relation on the driver. Spark's size
  // includes allocated pages, which can be 64 MiB even for a small composite hash table.
  private val MaxBytes = 128L * 1024 * 1024

  def extract(join: BroadcastHashJoinExec, ordinal: Int): Option[Seq[Literal]] = {
    val (side, keys) =
      if (join.buildSide == BuildLeft) (0, join.leftKeys) else (1, join.rightKeys)
    val dataType = keys(ordinal).dataType
    if (!dataType.isInstanceOf[IntegralType]) return None
    val stage = join.children(side) match {
      case s: BroadcastQueryStageExec if s.isMaterialized && !s.hasFailed => s
      case _ => return None
    }
    // A reused exchange can expose new attribute IDs. Compare the exact bound ordinals and
    // packing that the join requires against the exchange that built the hash table.
    val (exchange, mode) = stage.broadcast match {
      case e @ BroadcastExchangeExec(m: HashedRelationBroadcastMode, _)
          if join.requiredChildDistribution(side) == BroadcastDistribution(m) =>
        (e, m)
      case _ => return None
    }
    val stats = exchange.runtimeStatistics
    if (!stats.rowCount.exists(n => n > 0 && n <= MaxRows) ||
      stats.sizeInBytes <= 0 || stats.sizeInBytes > MaxBytes) {
      return None
    }

    // Inspect the completed promise without starting a build or waiting under AQE's locks.
    exchange.completionFuture.value.flatMap(_.toOption).flatMap { broadcast =>
      val relation = broadcast.value.asInstanceOf[HashedRelation]
      val key = if (mode.key.size == 1) {
        HashJoin.extractKeyExprAt(keys, ordinal)
      } else {
        BoundReference(ordinal, dataType, nullable = true)
      }
      // The iterator reuses its row. Materialize the integral values before advancing it.
      val values = relation.keys().take(MaxRows + 1).map(row => key.eval(row)).toVector
      if (values.isEmpty || values.size > MaxRows || values.contains(null)) None
      else Some(values.distinct.map(Literal(_, dataType)))
    }
  }
}
