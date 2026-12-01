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

package org.apache.comet

import java.nio.file.{Files, Paths}
import java.util.concurrent.atomic.AtomicBoolean

import scala.util.Try

import org.apache.spark.SparkConf
import org.apache.spark.sql.CometTestBase
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.comet.CometProjectExec
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.vector.CometVector

object FloatMapMeasureSuite {
  private def rssKiB: Long = Try {
    val status = Files.readString(Paths.get("/proc/self/status"))
    val line = status.linesIterator.find(_.startsWith("VmRSS:")).get
    line.substring("VmRSS:".length).trim.split("\\s+")(0).toLong
  }.getOrElse(-1L)

  private final case class Scenario(
      workload: String,
      expression: String,
      query: String,
      floatKeys: Boolean,
      wide: Boolean) {
    val label: String = s"$workload/$expression/${if (floatKeys) "float" else "double"}"
  }

  private final case class Result(
      fingerprint: Fingerprint,
      ms: Double,
      rssStart: Long,
      rssPeak: Long)

  private final case class Fingerprint(rows: Long, entries: Long, valueBytes: Long, hash: Long) {
    def +(other: Fingerprint): Fingerprint =
      Fingerprint(
        rows + other.rows,
        entries + other.entries,
        valueBytes + other.valueBytes,
        hash + other.hash)
  }

  private def consume(
      rows: Iterator[InternalRow],
      stringValues: Boolean,
      floatKeys: Boolean): Fingerprint = {
    var rowCount = 0L
    var entryCount = 0L
    var valueBytes = 0L
    var hash = 0L
    rows.foreach { row =>
      rowCount += 1
      var rowHash = row.getLong(0)
      val map = row.getMap(1)
      val keys = map.keyArray()
      val values = map.valueArray()
      val count = map.numElements()
      entryCount += count
      var index = 0
      while (index < count) {
        val key = if (floatKeys) {
          java.lang.Float.floatToRawIntBits(keys.getFloat(index)).toLong
        } else {
          java.lang.Double.doubleToRawLongBits(keys.getDouble(index))
        }
        val value = if (stringValues) {
          val str = values.getUTF8String(index)
          valueBytes += str.numBytes()
          str.hashCode().toLong
        } else {
          values.getInt(index).toLong
        }
        rowHash = (rowHash ^ key) * 1099511628211L
        rowHash = (rowHash ^ value) * 1099511628211L
        index += 1
      }
      hash += rowHash
    }
    Fingerprint(rowCount, entryCount, valueBytes, hash)
  }
}

class FloatMapMeasureSuite extends CometTestBase {
  import FloatMapMeasureSuite._

  private val dispatchProperty = "comet.map.bench.dispatch"
  private val compactRows = 65536L
  private val wideRows = 2048L
  private val wideBatchRows = 512
  private val wideValueBytes = 128 * 1024
  private val compactBatchRows = 8192
  private val warmups = 3
  private val repetitions = 8

  override protected def sparkConf: SparkConf = super.sparkConf.setMaster("local[2]")

  private def run(scenario: Scenario, mode: String, sampleRss: Boolean = false): Result = {
    val native = mode == "native"
    val dispatch = mode == "dispatch"
    val previous = Option(System.getProperty(dispatchProperty))
    System.setProperty(dispatchProperty, dispatch.toString)
    try {
      withSQLConf(
        CometConf.COMET_ENABLED.key -> (native || dispatch).toString,
        CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key -> "true",
        CometConf.COMET_BATCH_SIZE.key ->
          (if (scenario.wide) wideBatchRows else compactBatchRows).toString) {
        val query = spark.sql(scenario.query).queryExecution
        if (native || dispatch) {
          withClue(s"${scenario.label} $mode plan:\n${query.executedPlan.treeString}\n") {
            val expectedNative = if (native) Seq(scenario.expression) else Seq.empty
            val expectedDispatched = if (dispatch) Seq(scenario.expression) else Seq.empty
            assertExpressionImpl(query.executedPlan, expectedNative, expectedDispatched)
          }
        }

        val stringValues = scenario.wide
        val floatKeys = scenario.floatKeys
        val startRSS = if (sampleRss) rssKiB else -1L
        var peakRSS = startRSS
        val stop = new AtomicBoolean(false)
        val sampler = new Thread(
          () => {
            while (!stop.get()) {
              peakRSS = math.max(peakRSS, rssKiB)
              Thread.sleep(5)
            }
          },
          "float-map-rss")
        if (sampleRss) sampler.start()
        val start = System.nanoTime()
        val (fingerprint, elapsed) =
          try {
            val output = SQLExecution.withNewExecutionId(query) {
              query.toRdd
                .mapPartitions(rows => Iterator(consume(rows, stringValues, floatKeys)))
                .collect()
            }
            (output.foldLeft(Fingerprint(0, 0, 0, 0))(_ + _), System.nanoTime() - start)
          } finally {
            if (sampleRss) {
              stop.set(true)
              sampler.join()
            }
          }
        Result(fingerprint, elapsed / 1000000.0, startRSS, peakRSS)
      }
    } finally {
      previous match {
        case Some(value) => System.setProperty(dispatchProperty, value)
        case None => System.clearProperty(dispatchProperty)
      }
    }
  }

  private def median(xs: Seq[Double]): Double = {
    val sorted = xs.sorted
    (sorted((sorted.size - 1) / 2) + sorted(sorted.size / 2)) / 2
  }

  private def measure(scenario: Scenario, expectedRows: Long): Unit = {
    val expected = run(scenario, "spark").fingerprint
    assert(expected.rows == expectedRows)
    if (scenario.wide) {
      assert(expected.entries == expectedRows)
      assert(expected.valueBytes < expectedRows * 16)
    }
    if (scenario.workload == "fixed_distinct") assert(expected.entries == expectedRows * 32)
    val measured = scala.collection.mutable.ArrayBuffer.empty[(String, Result)]
    for (round <- 0 until (warmups + repetitions)) {
      val order = if (round % 2 == 0) Seq("native", "dispatch") else Seq("dispatch", "native")
      (if (round % 2 == 0) order :+ "spark" else "spark" +: order).foreach { mode =>
        val timed = round >= warmups
        val result = run(scenario, mode, sampleRss = scenario.wide && timed)
        assert(
          result.fingerprint == expected,
          s"${scenario.label} $mode output differs from Spark")
        if (timed) {
          measured += mode -> result
          println(
            f"FLOAT_MAP_SAMPLE case=${scenario.label}%s mode=$mode%s round=${round - warmups}%d" +
              f" ms=${result.ms}%.3f rss_start_kib=${result.rssStart}%d" +
              f" rss_peak_kib=${result.rssPeak}%d")
        }
      }
    }
    val sparkMs = median(measured.collect { case ("spark", result) => result.ms }.toSeq)
    val nativeMs = median(measured.collect { case ("native", result) => result.ms }.toSeq)
    val dispatchMs = median(measured.collect { case ("dispatch", result) => result.ms }.toSeq)
    println(
      f"FLOAT_MAP_RESULT case=${scenario.label}%s rows=${expected.rows}%d" +
        f" entries=${expected.entries}%d value_bytes=${expected.valueBytes}%d" +
        f" checksum=${expected.hash}%d native_ms=$nativeMs%.3f dispatch_ms=$dispatchMs%.3f" +
        f" spark_ms=$sparkMs%.3f dispatch_over_native=${dispatchMs / nativeMs}%.3f")
    if (scenario.wide) {
      for (mode <- Seq("native", "dispatch")) {
        val samples = measured.collect { case (arm, result) if arm == mode => result }
        val peaks = samples.map(_.rssPeak)
        val deltas = samples.map(result => result.rssPeak - result.rssStart)
        println(
          f"FLOAT_MAP_RSS case=${scenario.label}%s mode=$mode%s" +
            f" median_query_delta_kib=${median(deltas.map(_.toDouble).toSeq)}%.1f" +
            f" max_process_peak_kib=${peaks.max}%d")
      }
    }
  }

  // Project the same constructor alone, then inspect its exported Arrow buffers.
  private def measureConstructor(expr: String, constructor: String): Unit = {
    withSQLConf(CometConf.COMET_BATCH_SIZE.key -> wideBatchRows.toString) {
      val qe = spark.sql(s"SELECT $constructor FROM float_map_measure").queryExecution
      val project = qe.executedPlan.collectFirst { case p: CometProjectExec => p }.get
      val sizes = SQLExecution.withNewExecutionId(qe) {
        project
          .executeColumnar()
          .map { batch =>
            val vector = batch.column(0).asInstanceOf[CometVector].getValueVector
            (batch.numRows(), vector.getBufferSize.toLong)
          }
          .collect()
      }
      assert(sizes.map(_._1.toLong).sum == wideRows)
      println(
        s"FLOAT_MAP_BUFFERS expr=$expr batches=${sizes.length}" +
          s" max_rows=${sizes.map(_._1).max} max_bytes=${sizes.map(_._2).max}" +
          s" total_bytes=${sizes.map(_._2).sum}")
    }
  }

  private def withInput(query: String)(f: => Unit): Unit = {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        sql(query).write.parquet(path)
      }
      withParquetTable(path, "float_map_measure")(f)
    }
  }

  test("compare floating-point map builders with JVM dispatch on Spark 4.1") {
    withSQLConf(
      SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      println(
        s"FLOAT_MAP_ENV spark=${spark.version} java=${System.getProperty("java.version")}" +
          s" master=${spark.sparkContext.master} compact_batch=$compactBatchRows" +
          s" wide_batch=$wideBatchRows warmups=$warmups repetitions=$repetitions")
      for (workload <- Seq("fixed_distinct", "mixed_last_win")) {
        val length =
          if (workload == "fixed_distinct") "32"
          else "CAST(1 + pmod(xxhash64(id), 64) AS INT)"
        val keyIndex =
          if (workload == "fixed_distinct") "i"
          else "CASE WHEN id % 4 = 0 THEN i ELSE pmod(i, (n + 1) DIV 2) END"
        val inputs =
          s"""WITH lengths AS (
             |  SELECT id, $length AS n FROM range(0, $compactRows, 1, 2)
             |), values_by_row AS (
             |  SELECT id, transform(sequence(0, n - 1), i ->
             |    (pmod(id, 4096) * 64 + $keyIndex) * 0.5) AS raw_keys,
             |    transform(sequence(0, n - 1), i -> CAST(pmod(id, 32768) + i AS INT)) AS vals
             |  FROM lengths
             |), key_types AS (
             |  SELECT id, vals,
             |    transform(raw_keys, k -> CAST(k AS FLOAT)) AS keys32,
             |    transform(raw_keys, k -> CAST(k AS DOUBLE)) AS keys64
             |  FROM values_by_row
             |)
             |SELECT id, vals, keys32, keys64, arrays_zip(keys32, vals) AS entries32,
             |  arrays_zip(keys64, vals) AS entries64 FROM key_types
             |""".stripMargin
        withInput(inputs) {
          for (floatKeys <- Seq(true, false)) {
            val bits = if (floatKeys) 32 else 64
            for ((expr, args) <- Seq(
                "map_from_arrays" -> s"keys$bits, vals",
                "map_from_entries" -> s"entries$bits")) {
              measure(
                Scenario(
                  workload,
                  expr,
                  s"SELECT id, $expr($args) FROM float_map_measure",
                  floatKeys,
                  wide = false),
                compactRows)
            }
          }
        }
      }

      val inputs =
        s"""SELECT id, CAST(pmod(id, 32768) AS FLOAT) AS k,
           |  concat('winner-', CAST(id AS STRING)) AS winner FROM range(0, $wideRows, 1, 1)
           |""".stripMargin
      withInput(inputs) {
        val discarded = s"repeat('x', $wideValueBytes)"
        println(
          s"FLOAT_MAP_WIDE rows=$wideRows literal_bytes=$wideValueBytes" +
            s" expanded_logical_bytes_per_full_batch=${wideBatchRows.toLong * wideValueBytes}" +
            s" expanded_logical_bytes_per_query=${wideRows * wideValueBytes}")
        val entries = s"array(named_struct('k', k, 'v', $discarded), " +
          "named_struct('k', k, 'v', winner))"
        for ((expr, args) <- Seq(
            "map_from_arrays" -> s"array(k, k), array($discarded, winner)",
            "map_from_entries" -> entries)) {
          measure(
            Scenario(
              "discard_wide",
              expr,
              s"SELECT id, $expr($args) FROM float_map_measure",
              floatKeys = true,
              wide = true),
            wideRows)
          val constructor = if (expr == "map_from_arrays") s"array($discarded, winner)" else args
          measureConstructor(expr, constructor)
        }
      }
    }
  }
}
