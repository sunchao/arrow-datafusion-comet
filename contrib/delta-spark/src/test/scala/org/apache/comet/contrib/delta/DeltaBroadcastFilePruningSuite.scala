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

package org.apache.comet.contrib.delta

import org.apache.spark.sql.catalyst.expressions.DynamicPruningExpression
import org.apache.spark.sql.comet.CometDeltaNativeScanExec
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.isSpark40Plus

class DeltaBroadcastFilePruningSuite extends CometDeltaTestBase {
  private val enabled = DeltaScanConf.COMET_DELTA_BROADCAST_FILE_PRUNING_ENABLED.key
  private val minFiles = DeltaScanConf.COMET_DELTA_BROADCAST_FILE_PRUNING_MIN_FILES.key

  private def withSales(testBody: String => Unit): Unit = {
    assume(isSpark40Plus)
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      CometConf.COMET_EXEC_BROADCAST_HASH_JOIN_ENABLED.key -> "false",
      CometConf.COMET_EXEC_TRANSITION_REVERT_ENABLED.key -> "false",
      enabled -> "true",
      minFiles -> "12") {
      withTempPath { dir =>
        val path = dir.getAbsolutePath
        spark
          .range(0, 12, 1, 1)
          .selectExpr(
            "int(id div 6) region",
            "int(id % 6 - 3) product",
            "if(id % 6 = 2, 'malformed', '1') payload")
          .write
          .format("delta")
          .partitionBy("region")
          .option("maxRecordsPerFile", 1)
          .save(path)
        testBody(s"delta.`$path`")
      }
    }
  }

  // A duplicate match in region 0, a distinct product in region 1 and a null join key.
  private val lookup =
    """(SELECT IF(id < 2, 0, 1) region,
      |        CASE WHEN id < 2 THEN -3 WHEN id = 2 THEN 2 END product, id label
      | FROM range(4)) d""".stripMargin

  test("prune sparse data keys on either probe side and preserve composite join results") {
    withSales { sales =>
      def check(query: String, files: Long): Unit = {
        val (_, plan) = checkSparkAnswer(query)
        val scans = collect(plan) { case s: CometDeltaNativeScanExec => s }
        assert(scans.size == 1, plan.treeString)
        val scan = scans.head
        assert(scan.metrics("numFiles").value == files, plan.treeString)
        assert(scan.filePruningFilter.isDefined == (files < 12))
        assert(scan.dataFilters == scan.originalPlan.dataFilters)
      }
      val select = "SELECT /*+ BROADCAST(d) */ f.payload, d.label FROM"
      val right =
        s"$select $sales f JOIN $lookup ON f.region = d.region AND f.product = d.product"
      check(right, 4)
      check(s"$select $lookup JOIN $sales f ON d.product = f.product AND d.region = f.region", 4)
      withSQLConf(enabled -> "false") { check(right, 12) }
      withSQLConf(minFiles -> "13") { check(right, 12) }
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") { check(right, 12) }

      // Time travel must still select the four original files after the latest version changes.
      sql(s"DELETE FROM $sales")
      check(
        s"$select $sales VERSION AS OF 0 f JOIN $lookup " +
          "ON f.region = d.region AND f.product = d.product",
        4)
    }
  }

  test("file pruning composes with dynamic partition pruning and can remove every file") {
    withSales { sales =>
      withTempPath { dim =>
        spark
          .range(0, 4, 1, 1)
          .selectExpr("int(id % 2) region", "if(id < 2, -3, 99) product", "id label")
          .write
          .parquet(dim.getAbsolutePath)
        withSQLConf(
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
          SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
          for ((label, files) <- Seq((0, 1L), (2, 0L))) {
            val query = s"""SELECT /*+ BROADCAST(d) */ count(*)
                           |FROM $sales f JOIN parquet.`${dim.getAbsolutePath}` d
                           |ON f.region = d.region AND f.product = d.product
                           |WHERE d.label = $label""".stripMargin
            val (_, plan) = checkSparkAnswer(query)
            val scans = collect(plan) { case s: CometDeltaNativeScanExec => s }
            assert(scans.size == 1, plan.treeString)
            val scan = scans.head
            assert(
              scan.runtimeFilters.exists(_.isInstanceOf[DynamicPruningExpression]),
              plan.treeString)
            assert(scan.filePruningFilter.isDefined, plan.treeString)
            assert(scan.metrics("numFiles").value == files, plan.treeString)
          }
        }
      }
    }
  }

  test("skipping an unmatched product must not hide an ANSI error on the probe") {
    withSales { sales =>
      val query = s"""SELECT /*+ BROADCAST(d) */ d.label
                     |FROM $sales f JOIN $lookup
                     |ON f.region = d.region AND f.product = d.product
                     |WHERE CAST(f.payload AS INT) > 0""".stripMargin
      for (comet <- Seq(false, true)) {
        withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          CometConf.COMET_ENABLED.key -> comet.toString) {
          val error = intercept[Exception] { sql(query).collect() }
          assert(error.toString.contains("malformed"), error.toString)
        }
      }
    }
  }
}
