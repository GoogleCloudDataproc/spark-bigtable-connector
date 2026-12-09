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

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}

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
    // Stops the SparkContext so a later suite in the same JVM gets a fresh session.
    spark.stop()
  }

  test("toString prints only the project, instance and table") {
    val relation = BigtableRelation(options, None)(null)

    assert(relation.toString == expectedRelationString)
  }

  // Spark serializes the relation into the tasks of reads and writes, and `parameters` is
  // @transient, so the copy on an executor has no options map.
  test("toString still works on a relation that was serialized and read back") {
    val relation = BigtableRelation(options, None)(null)

    val serialized = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(serialized)
    out.writeObject(relation)
    out.close()
    val in = new ObjectInputStream(new ByteArrayInputStream(serialized.toByteArray))
    val readBack = in.readObject().asInstanceOf[BigtableRelation]

    assert(readBack.parameters == null)
    assert(readBack.toString == expectedRelationString)
  }

  // Spark builds the plan strings of a read from the relation's toString. Each mode of
  // explain() prints the relation through a different part of Spark.
  Seq("simple", "extended", "codegen", "cost", "formatted").foreach { mode =>
    test(s"explain output of a read in $mode mode leaves out the options map") {
      val readDf = spark.read.format("bigtable").options(options).load()

      val explainOutput = new ByteArrayOutputStream()
      Console.withOut(explainOutput) {
        readDf.explain(mode)
      }

      val plans = explainOutput.toString
      assert(!plans.contains(authArgValue))
      assert(plans.contains(expectedRelationString))
    }
  }
}
