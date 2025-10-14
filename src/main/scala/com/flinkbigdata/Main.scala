package com.flinkbigdata

import com.typesafe.config.ConfigFactory
import io.circe.generic.auto._
import io.circe.parser._
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.java.functions.KeySelector
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.api.scala.createTypeInformation

object Main {

  def main(args: Array[String]): Unit = {

    // ---------- Load config ----------
    val conf = ConfigFactory.parseResources("application.conf")
    val kafkaConf = conf.getConfig("kafka")

    // ---------- Flink environment ----------
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.enableCheckpointing(10000)

    // ---------- Kafka source ----------
    val source = KafkaSource.builder[String]
      .setBootstrapServers(kafkaConf.getString("bootstrap.servers"))
      .setTopics(kafkaConf.getString("topic"))
      .setGroupId(kafkaConf.getString("group.id"))
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    // ---------- Parse JSON ----------
    val logStream: DataStream[LogEvent] = env
      .fromSource(source, WatermarkStrategy.noWatermarks(), "KafkaSource")
      .flatMap { json: String =>
        decode[LogEvent](json) match {
          case Right(event) =>
            Some(event)
          case Left(err) =>
            println(s"[Kafka DECODE ERROR] $err | Data: $json")
            None
        }
      }

    val uvCountStream: DataStream[(String, Long, Long, String)] = logStream
      .keyBy(new KeySelector[LogEvent, String] {
        override def getKey(value: LogEvent): String =
          Option(value.ad_type).getOrElse("unknown")
      })
      .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
      .apply(new AdTypeCountUvWindowFunction)

    // ---------- Output ----------
    uvCountStream.print("AdType-Count-UV-Date")

    // ---------- Run job ----------
    env.execute("FlinkBigData AdType Counter")
  }
}
