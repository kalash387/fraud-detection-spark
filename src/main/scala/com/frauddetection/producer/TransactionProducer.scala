package com.frauddetection.producer

import com.frauddetection.config.AppConfig
import com.frauddetection.models.Transaction
import io.circe.generic.semiauto.deriveEncoder
import io.circe.syntax.EncoderOps
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer

import java.time.Instant
import java.util.Properties
import java.util.concurrent.atomic.AtomicBoolean
import java.util.UUID
import scala.util.Random

/** Publishes synthetic transactions to Kafka for local streaming demos. */
object TransactionProducer {
  private implicit val transactionEncoder: io.circe.Encoder[Transaction] = deriveEncoder[Transaction]

  def run(): Unit = {
    val config = AppConfig.current
    val properties = new Properties()
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafka.bootstrapServers)
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)

    val producer = new KafkaProducer[String, String](properties)
    val shouldKeepRunning = new AtomicBoolean(true)
    val random = new Random()
    val delayMillis = math.max(1L, 1000L / config.kafka.transactionsPerSecond)

    sys.addShutdownHook {
      shouldKeepRunning.set(false)
      producer.close()
    }

    while (shouldKeepRunning.get()) {
      val transaction = buildTransaction(random)
      val payload = transaction.asJson.noSpaces
      producer.send(new ProducerRecord[String, String](config.kafka.inputTopic, transaction.transactionId, payload))
      Thread.sleep(delayMillis)
    }
  }

  private def buildTransaction(random: Random): Transaction = {
    val isSuspicious = random.nextDouble() < 0.1
    val amount = if (isSuspicious) 15000.0 else random.nextDouble() * 1000.0 + 20.0

    Transaction(
      transactionId = UUID.randomUUID().toString,
      cardId = s"CARD-${random.nextInt(100)}",
      merchantId = s"MERCHANT-${random.nextInt(50)}",
      amount = amount,
      currency = "USD",
      timestamp = Instant.now().toString,
      country = "US",
      city = "New York",
      isOnline = random.nextBoolean()
    )
  }
}
