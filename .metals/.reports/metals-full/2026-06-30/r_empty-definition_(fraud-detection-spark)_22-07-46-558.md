error id: file://<WORKSPACE>/src/main/scala/com/frauddetection/config/AppConfig.scala:com/typesafe/config/Config#getDouble().
file://<WORKSPACE>/src/main/scala/com/frauddetection/config/AppConfig.scala
empty definition using pc, found symbol in pc: 
found definition using semanticdb; symbol com/typesafe/config/Config#getDouble().
empty definition using fallback
non-local guesses:

offset: 2639
uri: file://<WORKSPACE>/src/main/scala/com/frauddetection/config/AppConfig.scala
text:
```scala
package com.frauddetection.config

import com.typesafe.config.{Config, ConfigFactory}

import java.io.File

/** Holds all application settings loaded from the external configuration file. */
final case class AppConfig(
    kafka: KafkaSettings,
    spark: SparkSettings,
    fraudRules: FraudRuleSettings
)

/** Kafka-specific settings used by producers and stream readers. */
final case class KafkaSettings(
    bootstrapServers: String,
    inputTopic: String,
    outputTopic: String,
    transactionsPerSecond: Int
)

/** Spark runtime settings used to start the streaming application. */
final case class SparkSettings(
    appName: String,
    master: String,
    triggerIntervalSeconds: Long,
    watermarkDurationMinutes: Long,
    checkpointLocation: String,
    transactionsOutputPath: String,
    alertsOutputPath: String
)

/** Thresholds used by the fraud detection rules. */
final case class FraudRuleSettings(
    maxAmount: Double,
    velocityLimit: Int,
    velocityWindowSeconds: Int
)

/** Loads and exposes application configuration once per process. */
object AppConfig {
  private val config: Config = {
    val configFile = new File("conf/application.conf")
    if (configFile.exists()) {
      ConfigFactory.parseFile(configFile).withFallback(ConfigFactory.load())
    } else {
      ConfigFactory.load()
    }
  }

  lazy val current: AppConfig = load()

  /** Reads the configuration values from application.conf. */
  def load(): AppConfig = {
    val kafkaConfig = config.getConfig("kafka")
    val sparkConfig = config.getConfig("spark")
    val outputConfig = sparkConfig.getConfig("output")
    val fraudRulesConfig = config.getConfig("fraud-rules")

    AppConfig(
      kafka = KafkaSettings(
        bootstrapServers = kafkaConfig.getString("bootstrap-servers"),
        inputTopic = kafkaConfig.getConfig("topics").getString("input"),
        outputTopic = kafkaConfig.getConfig("topics").getString("output"),
        transactionsPerSecond = kafkaConfig.getInt("transactions-per-second")
      ),
      spark = SparkSettings(
        appName = sparkConfig.getString("app-name"),
        master = sparkConfig.getString("master"),
        triggerIntervalSeconds = sparkConfig.getLong("trigger-interval-seconds"),
        watermarkDurationMinutes = sparkConfig.getLong("watermark-duration-minutes"),
        checkpointLocation = sparkConfig.getString("checkpoint-location"),
        transactionsOutputPath = outputConfig.getString("transactions-path"),
        alertsOutputPath = outputConfig.getString("alerts-path")
      ),
      fraudRules = FraudRuleSettings(
        maxAmount = fraudRulesConfig.getD@@ouble("max-amount"),
        velocityLimit = fraudRulesConfig.getInt("velocity-limit"),
        velocityWindowSeconds = fraudRulesConfig.getInt("velocity-window-seconds")
      )
    )
  }
}

```


#### Short summary: 

empty definition using pc, found symbol in pc: 