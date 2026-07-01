package com.frauddetection.models

import org.apache.spark.sql.types._

/** Represents a transaction event passed through the streaming pipeline. */
final case class Transaction(
    transactionId: String,
    cardId: String,
    merchantId: String,
    amount: Double,
    currency: String,
    timestamp: String,
    country: String,
    city: String,
    isOnline: Boolean
)

/** Spark schema for transaction records. */
object Transaction {
  val schema: StructType = StructType(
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
}
