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

import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.execution.adaptive.BroadcastQueryStageExec
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf
import org.apache.comet.contrib.delta.CometDeltaTestBase

class DeltaBroadcastKeysSuite extends CometDeltaTestBase {
  private def materializedJoin(dataType: String, rows: Int): BroadcastHashJoinExec = {
    val df = sql(s"""
      |SELECT /*+ BROADCAST(d) */ p.k
      |FROM (SELECT CAST(id % 4 - 2 AS $dataType) r, CAST(id % 2 - 1 AS $dataType) k
      |      FROM range(4)) p
      |JOIN (SELECT CAST(id % 4 - 2 AS $dataType) r, CAST(id % 2 - 1 AS $dataType) k
      |      FROM range($rows)) d
      |ON p.r = d.r AND p.k = d.k""".stripMargin)
    df.collect()
    val plan = df.queryExecution.executedPlan
    val joins = collect(plan) { case j: BroadcastHashJoinExec => j }
    assert(joins.size == 1, plan.treeString)
    joins.head
  }

  test("only read a complete domain from the materialized stage with the required key order") {
    withSQLConf(
      CometConf.COMET_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      // Spark packs two INTs into one signed Long, but stores two BIGINTs as separate fields.
      val packed = materializedJoin("INT", 512)
      val regions = Set(-2, -1, 0, 1).map(Literal(_))
      assert(DeltaBroadcastKeys.extract(packed, 0).exists(_.toSet == regions))
      val products = DeltaBroadcastKeys.extract(packed, 1)
      assert(products.exists(v => v.size == 2 && v.toSet == Set(Literal(-1), Literal(0))))
      val unpacked = materializedJoin("BIGINT", 512)
      assert(
        DeltaBroadcastKeys.extract(unpacked, 1).exists(_.toSet == Set(Literal(-1L), Literal(0L))))

      val stage = packed.right.asInstanceOf[BroadcastQueryStageExec]
      val reused = stage.newReuseInstance(stage.id + 1, stage.output.map(_.newInstance()))
      val rebound =
        packed.rightKeys.map(k => reused.output(stage.output.indexWhere(_.semanticEquals(k))))
      val reusedJoin = packed.copy(right = reused, rightKeys = rebound)
      assert(DeltaBroadcastKeys.extract(reusedJoin, 1) == products)
      assert(DeltaBroadcastKeys.extract(packed.copy(right = stage.copy()), 0).isEmpty)
      assert(
        DeltaBroadcastKeys.extract(packed.copy(rightKeys = packed.rightKeys.reverse), 0).isEmpty)
      assert(DeltaBroadcastKeys.extract(materializedJoin("INT", 513), 0).isEmpty)
    }
  }
}
