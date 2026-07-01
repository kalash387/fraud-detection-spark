package com.frauddetection.models

import org.apache.spark.sql.types._

/** Represents a flagged transaction emitted by the fraud detection rules. */
final case class FraudAlert(
    alertId: String,
    transactionId: String,
    cardId: String,
    amount: Double,
    riskScore: Double,
    riskLevel: String,
    triggeredRule: String,
    alertTimestamp: String
)

/** Spark schema for fraud alert records. */
object FraudAlert {
  val schema: StructType = StructType(
    Seq(
      StructField("alertId", StringType, nullable = false),
      StructField("transactionId", StringType, nullable = false),
      StructField("cardId", StringType, nullable = false),
      StructField("amount", DoubleType, nullable = false),
      StructField("riskScore", DoubleType, nullable = false),
      StructField("riskLevel", StringType, nullable = false),
      StructField("triggeredRule", StringType, nullable = false),
      StructField("alertTimestamp", StringType, nullable = false)
    )
  )
}
