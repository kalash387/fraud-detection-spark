package com.frauddetection

import org.apache.spark.sql.SparkSession

/** Shared Spark test setup used by the rule specifications. */
trait SharedSparkSession {
  protected lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[1]")
    .appName("fraud-detection-spark-test")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
}
