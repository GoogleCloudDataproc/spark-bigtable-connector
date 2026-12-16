/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.spark.bigtable

import com.google.cloud.bigtable.data.v2.models.Filters.FILTERS
import com.google.common.io.BaseEncoding
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.ByteArrayOutputStream

class BigtableRelationTest extends AnyFunSuite with BeforeAndAfterAll {
  private val catalog: String =
    s"""{
       |"table":{"name":"tableName"},
       |"rowkey":"stringCol",
       |"columns":{
       |"stringCol":{"cf":"rowkey", "col":"stringCol", "type":"string"},
       |"stringCol2":{"cf":"cf1", "col":"stringCol2", "type":"string"}
       |}
       |}""".stripMargin

  private val authArgValue = "do-not-print-me"
  private val rowFilterValue = BaseEncoding.base64().encode(
    FILTERS.value().range().startClosed("secret-start").endOpen("secret-end").toProto.toByteArray
  )

  private val options: Map[String, String] = Map(
    "catalog" -> catalog,
    "spark.bigtable.project.id" -> "fake-project-id",
    "spark.bigtable.instance.id" -> "fake-instance-id",
    "spark.bigtable.auth.credentials_provider" -> "some-class",
    "spark.bigtable.auth.credentials_provider.args.param1" -> authArgValue
  )

  private val expectedRelationString =
    "BigtableRelation(fake-project-id/fake-instance-id/tableName)"

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder().master("local").appName("BigtableRelationTest").getOrCreate()
  }

  override def afterAll(): Unit = {
    spark.stop()
  }

  test("toString prints project, instance and table without raw options") {
    val relation = BigtableRelation(options, None)(null)

    assert(relation.toString == expectedRelationString)
  }

  test("toString includes non-PII read options and omits row filter values") {
    val relation = BigtableRelation(
      options ++ Map(
        "spark.bigtable.app_profile.id" -> "my-profile",
        "spark.bigtable.emulator.port" -> "1234",
        "spark.bigtable.read.timerange.start.milliseconds" -> "100",
        "spark.bigtable.read.timerange.end.milliseconds" -> "200",
        "spark.bigtable.push.down.row.key.filters" -> "false",
        "spark.bigtable.push.down.column.filters" -> "false",
        "spark.bigtable.read.skip.large.rows" -> "true",
        "spark.bigtable.read.row.filters" -> rowFilterValue
      ),
      None
    )(null)

    val actual = relation.toString
    assert(!actual.contains(authArgValue))
    assert(!actual.contains(rowFilterValue))
    assert(
      actual == "BigtableRelation(fake-project-id/fake-instance-id/tableName, " +
        "appProfile=my-profile, emulatorPort=1234, timeRangeStart=100, timeRangeEnd=200, " +
        "pushDownRowKeyFilters=false, pushDownColumnFilters=false, skipLargeRows=true, " +
        "hasRowFilters=true)"
    )
  }

  test("explain output includes non-PII options and omits auth args and row filters") {
    val readDf = spark.read
      .format("bigtable")
      .options(
        options ++ Map(
          "spark.bigtable.app_profile.id" -> "my-profile",
          "spark.bigtable.read.row.filters" -> rowFilterValue
        )
      )
      .load()

    val explainOutput = new ByteArrayOutputStream()
    Console.withOut(explainOutput) {
      readDf.explain("extended")
    }

    val plans = explainOutput.toString
    assert(!plans.contains(authArgValue))
    assert(!plans.contains(rowFilterValue))
    assert(
      plans.contains(
        "BigtableRelation(fake-project-id/fake-instance-id/tableName, " +
          "appProfile=my-profile, hasRowFilters=true)"
      )
    )
  }
}
