package com.frauddetection.detection.rules

import com.frauddetection.SharedSparkSession
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

import scala.jdk.CollectionConverters._

/** Verifies that the amount threshold rule flags only suspicious amounts. */
class AmountThresholdRuleSpec extends AnyFunSuite with SharedSparkSession {
  private val schema = StructType(
    Seq(
      StructField("transactionId", StringType, nullable = false),
      StructField("cardId", StringType, nullable = false),
      StructField("merchantId", StringType, nullable = false),
      StructField("amount", DoubleType, nullable = false),
      StructField("currency", StringType, nullable = false),
      StructField("timestamp", StringType, nullable = false),
      StructField("country", StringType, nullable = false),
      StructField("city", StringType, nullable = false),
      StructField("isOnline", BooleanType, nullable = false)
    )
  )

  test("high amount is flagged") {

    val input = spark.createDataFrame(
      Seq(
        Row("txn-1", "card-1", "merchant-1", 15000.0, "USD", "2024-01-01 10:00:00", "US", "NY", true)
      ).asJava,
      schema
    )

    val output = AmountThresholdRule(input)
    val flagged = output.filter("riskLevel = 'HIGH'").count()

    assert(flagged === 1L)
  }

  test("normal amount passes through clean") {
    val input = spark.createDataFrame(
      Seq(
        Row("txn-2", "card-2", "merchant-2", 100.0, "USD", "2024-01-01 10:00:00", "US", "NY", true)
      ).asJava,
      schema
    )

    val output = AmountThresholdRule(input)
    val flagged = output.filter("riskLevel = 'LOW'").count()

    assert(flagged === 1L)
  }
}
