error id: file://<WORKSPACE>/src/main/scala/com/frauddetection/detection/rules/AmountThresholdRule.scala:com/frauddetection/config/AppConfig.current.
file://<WORKSPACE>/src/main/scala/com/frauddetection/detection/rules/AmountThresholdRule.scala
empty definition using pc, found symbol in pc: 
found definition using semanticdb; symbol com/frauddetection/config/AppConfig.current.
empty definition using fallback
non-local guesses:

offset: 347
uri: file://<WORKSPACE>/src/main/scala/com/frauddetection/detection/rules/AmountThresholdRule.scala
text:
```scala
package com.frauddetection.detection.rules

import com.frauddetection.config.AppConfig
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Flags transactions whose amount crosses the configured threshold. */
object AmountThresholdRule {
  def apply(input: DataFrame): DataFrame = {
    val config = AppConfig.current@@
    val highThreshold = config.fraudRules.maxAmount
    val mediumThreshold = highThreshold / 2.0

    input
      .withColumn("triggered_rule", lit("AMOUNT_THRESHOLD"))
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
      .withColumn("riskFlag", col("riskLevel") =!= lit("LOW"))
  }
}

```


#### Short summary: 

empty definition using pc, found symbol in pc: 