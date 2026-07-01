package com.frauddetection

import com.frauddetection.config.AppConfig
import com.frauddetection.pipeline.StreamingPipeline
import com.frauddetection.producer.TransactionProducer
import com.typesafe.scalalogging.LazyLogging
import org.apache.spark.sql.SparkSession

/** Starts the local streaming demo application. */
object Main extends App with LazyLogging {
  val config = AppConfig.current
  val spark = SparkSession
    .builder()
    .appName(config.spark.appName)
    .master(config.spark.master)
    .getOrCreate()

  spark.sparkContext.setLogLevel("WARN")
  logger.info("Starting fraud detection pipeline")

  val producerThread = new Thread(() => TransactionProducer.run())
  producerThread.setDaemon(true)
  producerThread.start()

  val queries = StreamingPipeline.start(spark)
  queries.foreach(_.awaitTermination())
}
