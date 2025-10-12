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

object MainApp {

	def main(args: Array[String]): Unit = {
		// ---------- Load config ----------
		val conf = ConfigFactory.parseResources("application.conf")
		val kafkaConf = conf.getConfig("kafka")
		val clickhouseConf = conf.getConfig("clickhouse")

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
		val parsedStream: DataStream[LogEvent] = env
			.fromSource(source, WatermarkStrategy.noWatermarks(), "KafkaSource")
			.flatMap { json: String =>
				decode[LogEvent](json).toOption.toIterable
			}

		// ---------- Aggregate CTR ----------
		val aggregated: DataStream[(Long, Long, Double)] = parsedStream
			.keyBy(new KeySelector[LogEvent, String] {
				override def getKey(e: LogEvent): String = e.inventory
			})
			.window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
			.aggregate(new CTRAggregator())

		// ---------- Map output ----------
//		val resultStream = aggregated.map {
//			case (clicks: Long, impressions: Long, ctr: Double) =>
//				("inventory_code", clicks, impressions, ctr)
//		}
//
//		// ---------- ClickHouse sink ----------
//		resultStream.addSink(
//			new ClickHouseSink(
//				clickhouseConf.getString("url"),
//				clickhouseConf.getString("table"),
//				clickhouseConf.getString("user"),
//				clickhouseConf.getString("password")
//			)
//		)

		// ---------- Run job ----------
		env.execute("FlinkBigData CTR Processor")
	}
}
