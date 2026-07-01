package com.frauddetection.writer

import com.frauddetection.config.AppConfig
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, struct, to_json}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

/** Writes flagged alert records to the Kafka alerts topic as JSON payloads. */
object KafkaSinkWriter {
  def writeAlerts(input: DataFrame, triggerIntervalSeconds: Long): StreamingQuery = {
    val config = AppConfig.current

    input
      .select(
        col("transactionId").cast("string").as("key"),
        to_json(struct(input.columns.map(col).toIndexedSeq: _*)).as("value")
      )
      .writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.kafka.bootstrapServers)
      .option("topic", config.kafka.outputTopic)
      .option("checkpointLocation", s"${config.spark.checkpointLocation}/alerts-kafka")
      .outputMode("append")
      .trigger(Trigger.ProcessingTime(s"${triggerIntervalSeconds} seconds"))
      .start()
  }
}