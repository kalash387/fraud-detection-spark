package com.frauddetection.detection.rules

import com.frauddetection.SharedSparkSession
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

import scala.jdk.CollectionConverters._

/** Verifies that the velocity rule flags repeated card activity in a short window. */
class VelocityRuleSpec extends AnyFunSuite with SharedSparkSession {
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

  test("card with six transactions in a window gets flagged") {
    val rows = (1 to 6).map { index =>
      Row(s"txn-$index", s"card-1", s"merchant-$index", 100.0 + index, "USD", "2024-01-01 10:00:00", "US", "NY", true)
    }
    val input = spark.createDataFrame(rows.asJava, schema)

    val output = VelocityRule(input)
    val flagged = output.filter("riskLevel = 'HIGH'").count()

    assert(flagged === 6L)
  }

  test("card with two transactions passes clean") {
    val rows = Seq(
      Row("txn-1", "card-2", "merchant-1", 100.0, "USD", "2024-01-01 10:00:00", "US", "NY", true),
      Row("txn-2", "card-2", "merchant-2", 120.0, "USD", "2024-01-01 10:01:00", "US", "NY", true)
    )
    val input = spark.createDataFrame(rows.asJava, schema)

    val output = VelocityRule(input)
    val flagged = output.filter("riskLevel = 'LOW'").count()

    assert(flagged === 2L)
  }
}
