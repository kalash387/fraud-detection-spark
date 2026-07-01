package com.frauddetection.consumer

import com.frauddetection.config.AppConfig
import com.frauddetection.models.Transaction
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, from_json}
import org.apache.spark.sql.types.StringType

/** Reads transactions from Kafka and parses them into a structured streaming DataFrame. */
object KafkaStreamReader {
  def read(spark: SparkSession): DataFrame = {
    val config = AppConfig.current

    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.kafka.bootstrapServers)
      .option("subscribe", config.kafka.inputTopic)
      .option("startingOffsets", "latest")
      .load()
      .selectExpr("CAST(value AS STRING) AS value")
      .select(from_json(col("value"), Transaction.schema).as("payload"))
      .select("payload.*")
      .withColumn("timestamp", col("timestamp").cast(StringType))
  }
}
