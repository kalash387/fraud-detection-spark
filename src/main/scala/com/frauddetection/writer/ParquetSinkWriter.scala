package com.frauddetection.writer

import com.frauddetection.config.AppConfig
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, dayofmonth, month, to_timestamp, year}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

/** Writes transaction and alert streams to parquet output locations. */
object ParquetSinkWriter {
  def writeTransactions(input: DataFrame, triggerIntervalSeconds: Long): StreamingQuery = {
    val config = AppConfig.current
    val outputPath = config.spark.transactionsOutputPath

    prepareForWrite(input)
      .writeStream
      .format("parquet")
      .option("path", outputPath)
      .option("checkpointLocation", s"${config.spark.checkpointLocation}/transactions")
      .partitionBy("year", "month", "day")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime(s"${triggerIntervalSeconds} seconds"))
      .start()
  }

  def writeAlerts(input: DataFrame, triggerIntervalSeconds: Long): StreamingQuery = {
    val config = AppConfig.current
    val outputPath = config.spark.alertsOutputPath

    prepareForWrite(input)
      .writeStream
      .format("parquet")
      .option("path", outputPath)
      .option("checkpointLocation", s"${config.spark.checkpointLocation}/alerts")
      .partitionBy("year", "month", "day")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime(s"${triggerIntervalSeconds} seconds"))
      .start()
  }

  private def prepareForWrite(input: DataFrame): DataFrame = {
    input
      .withColumn("eventTimestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("year", year(col("eventTimestamp")))
      .withColumn("month", month(col("eventTimestamp")))
      .withColumn("day", dayofmonth(col("eventTimestamp")))
      .drop("eventTimestamp")
  }
}
