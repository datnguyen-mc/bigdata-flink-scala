package com.flinkbigdata

import com.typesafe.config.ConfigFactory
import io.circe.generic.auto._
import io.circe.parser._
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.api.scala.createTypeInformation
import org.apache.flink.configuration.Configuration
import org.apache.flink.api.common.restartstrategy.RestartStrategies
import org.apache.flink.streaming.api.CheckpointingMode

object Main {

  def main(args: Array[String]): Unit = {

    // ---------- Load config ----------
    val conf = ConfigFactory.parseResources("application.conf")
    val kafkaConf = conf.getConfig("kafka")

    // ---------- Flink environment with optimizations ----------
    val env = StreamExecutionEnvironment.getExecutionEnvironment

    // Optimize parallelism - use available task slots efficiently
    // Set to number of Kafka partitions or available CPU cores
    val defaultParallelism = if (args.length > 0) args(0).toInt else 4
    env.setParallelism(defaultParallelism)

    // Checkpoint configuration for fault tolerance and performance
    env.enableCheckpointing(60000) // Increased to 60s for better throughput
    env.getCheckpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE)
    env.getCheckpointConfig.setMinPauseBetweenCheckpoints(30000) // Min 30s between checkpoints
    env.getCheckpointConfig.setCheckpointTimeout(120000) // 2 min timeout
    env.getCheckpointConfig.setMaxConcurrentCheckpoints(1) // Prevent checkpoint overlap

    // Restart strategy for resilience
    env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
      3, // number of restart attempts
      org.apache.flink.api.common.time.Time.seconds(10) // delay between restarts
    ))

    // ---------- Kafka source ----------
    val source = KafkaSource.builder[String]
      .setBootstrapServers(kafkaConf.getString("bootstrap.servers"))
      .setTopics(kafkaConf.getString("topic"))
      .setGroupId(kafkaConf.getString("group.id"))
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    // ---------- Parse JSON with optimized error handling ----------
    val logStream: DataStream[LogEvent] = env
      .fromSource(source, WatermarkStrategy.noWatermarks(), "KafkaSource")
      .name("Kafka-Source")
      .uid("kafka-source-operator")
      .flatMap { json: String =>
        decode[LogEvent](json) match {
          case Right(event) if event.uuid != null && event.ad_type != null =>
            Some(event)
          case Right(event) =>
            // Skip invalid events with null required fields
            None
          case Left(err) =>
            // Log errors but don't fail the job
            System.err.println(s"[JSON Parse Error] ${err.getMessage}")
            None
        }
      }
      .name("JSON-Parser")
      .uid("json-parser-operator")

    // ---------- Optimized aggregation with incremental processing ----------
    val uvCountStream: DataStream[(String, Long, Long, String)] = logStream
      .keyBy(event => Option(event.ad_type).getOrElse("unknown"))
      .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
      // Use aggregate() with AggregateFunction for incremental aggregation
      // This processes data incrementally instead of buffering entire window
      .aggregate(new AdTypeAggregateFunction, new AdTypeWindowProcessor)
      .name("AdType-Aggregation")
      .uid("adtype-aggregation-operator")

    // ---------- Output ----------
    uvCountStream.print("AdType-Count-UV-Date")

    // ---------- Run job ----------
    env.execute("FlinkBigData AdType Counter - Optimized")
  }
}
