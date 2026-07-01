package com.frauddetection.detection.rules

import com.frauddetection.config.AppConfig
import org.apache.spark.sql.{DataFrame, Dataset, Encoders}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode}

/** Flags cards exceeding the configured transaction velocity in a rolling window. */
object VelocityRule {
  private case class VelocityEvent(transactionId: String, cardId: String, eventTimeMs: Long)
  private case class VelocityState(timestamps: Seq[Long])
  private case class VelocityRuleOutput(
    transactionId: String,
    riskLevel: String,
    riskScore: Double,
    triggered_rule: String
  )

  def apply(input: DataFrame): DataFrame = {
    val config = AppConfig.current
    val windowDurationMs = config.fraudRules.velocityWindowSeconds * 1000L
    val velocityLimit = config.fraudRules.velocityLimit

    import input.sparkSession.implicits._

    implicit val velocityStateEncoder: org.apache.spark.sql.Encoder[VelocityState] = Encoders.product[VelocityState]
    implicit val velocityRuleOutputEncoder: org.apache.spark.sql.Encoder[VelocityRuleOutput] = Encoders.product[VelocityRuleOutput]

    val events: Dataset[VelocityEvent] = input
      .withColumn("eventTime", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("eventTimeMs", unix_timestamp(col("eventTime")) * 1000L)
      .select(
        col("transactionId"),
        col("cardId"),
        col("eventTimeMs")
      )
      .na.drop()
      .as[VelocityEvent]

    events
      .groupByKey(_.cardId)
      .flatMapGroupsWithState[VelocityState, VelocityRuleOutput](OutputMode.Update(), GroupStateTimeout.NoTimeout()) {
        case (_, events, state) =>
          val incoming = events.toSeq.sortBy(_.eventTimeMs)
          val existing = state.getOption.map(_.timestamps).getOrElse(Seq.empty[Long])
          val cutoff = incoming.lastOption.map(_.eventTimeMs - windowDurationMs).getOrElse(0L)
          val retained = (existing ++ incoming.map(_.eventTimeMs)).filter(_ >= cutoff)
          state.update(VelocityState(retained))

          incoming.map { event =>
            val count = retained.count(_ >= event.eventTimeMs - windowDurationMs)
            val isVelocityFlagged = count > velocityLimit
            VelocityRuleOutput(
              transactionId = event.transactionId,
              riskLevel = if (isVelocityFlagged) "HIGH" else "LOW",
              riskScore = if (isVelocityFlagged) 0.8 else 0.0,
              triggered_rule = if (isVelocityFlagged) "VELOCITY_CHECK" else "NONE"
            )
          }.toIterator
      }
      .select(
        col("transactionId"),
        col("riskLevel"),
        col("riskScore"),
        col("triggered_rule")
      )
  }
}
