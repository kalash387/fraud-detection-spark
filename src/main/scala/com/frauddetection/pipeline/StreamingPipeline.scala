package com.frauddetection.pipeline

import com.frauddetection.config.AppConfig
import com.frauddetection.consumer.KafkaStreamReader
import com.frauddetection.detection.FraudDetectionEngine
import com.frauddetection.writer.KafkaSinkWriter
import com.frauddetection.writer.ParquetSinkWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.streaming.StreamingQuery

/** Wires the Kafka reader, fraud rules, and parquet sinks into a streaming pipeline. */
object StreamingPipeline {
  def start(spark: SparkSession): Seq[StreamingQuery] = {
    val config = AppConfig.current
    val inputStream = KafkaStreamReader.read(spark)
    val detectedStream = FraudDetectionEngine(inputStream)
    val flaggedStream = detectedStream.filter(col("isFlagged"))

    val transactionQuery = ParquetSinkWriter.writeTransactions(detectedStream, config.spark.triggerIntervalSeconds)
    val alertQuery = ParquetSinkWriter.writeAlerts(flaggedStream, config.spark.triggerIntervalSeconds)
    val alertKafkaQuery = KafkaSinkWriter.writeAlerts(flaggedStream, config.spark.triggerIntervalSeconds)

    Seq(transactionQuery, alertQuery, alertKafkaQuery)
  }
}
