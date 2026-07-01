package com.frauddetection.detection

import com.frauddetection.config.AppConfig
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Applies the available fraud detection rules to the incoming transaction stream. */
object FraudDetectionEngine {
  def apply(input: DataFrame): DataFrame = {
    val config = AppConfig.current
    val highThreshold = config.fraudRules.maxAmount
    val mediumThreshold = highThreshold / 2.0

    input
      .withColumn(
        "riskLevel",
        when(col("amount") > highThreshold, lit("HIGH"))
          .when(col("amount") > mediumThreshold, lit("MEDIUM"))
          .otherwise(lit("LOW"))
      )
      .withColumn(
        "riskScore",
        when(col("amount") > highThreshold, lit(0.9))
          .when(col("amount") > mediumThreshold, lit(0.6))
          .otherwise(lit(0.0))
      )
      .withColumn(
        "triggered_rule",
        when(col("amount") > highThreshold, lit("AMOUNT_THRESHOLD"))
          .when(col("amount") > mediumThreshold, lit("AMOUNT_THRESHOLD"))
          .otherwise(lit("NONE"))
      )
      .withColumn("isFlagged", col("riskLevel") =!= lit("LOW"))
  }
}
