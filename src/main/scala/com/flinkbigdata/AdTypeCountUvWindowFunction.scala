package com.flinkbigdata

import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.streaming.api.scala.function.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import java.time.{Instant, ZoneId}
import java.time.format.DateTimeFormatter
import scala.collection.mutable

// Accumulator for incremental aggregation
case class AdTypeAccumulator(
  var count: Long,
  uniqueUuids: mutable.Set[String],
  var firstDate: Option[String]
)

// Optimized AggregateFunction for incremental processing
class AdTypeAggregateFunction extends AggregateFunction[LogEvent, AdTypeAccumulator, (Long, Long, Option[String])] {

  override def createAccumulator(): AdTypeAccumulator = {
    AdTypeAccumulator(0L, mutable.Set.empty[String], None)
  }

  override def add(event: LogEvent, acc: AdTypeAccumulator): AdTypeAccumulator = {
    acc.count += 1
    acc.uniqueUuids.add(event.uuid)
    if (acc.firstDate.isEmpty && event.date != null) {
      acc.firstDate = Some(event.date)
    }
    acc
  }

  override def getResult(acc: AdTypeAccumulator): (Long, Long, Option[String]) = {
    (acc.count, acc.uniqueUuids.size.toLong, acc.firstDate)
  }

  override def merge(acc1: AdTypeAccumulator, acc2: AdTypeAccumulator): AdTypeAccumulator = {
    acc1.count += acc2.count
    acc1.uniqueUuids ++= acc2.uniqueUuids
    if (acc1.firstDate.isEmpty) {
      acc1.firstDate = acc2.firstDate
    }
    acc1
  }
}

// ProcessWindowFunction to add window metadata (key, timestamp)
class AdTypeWindowProcessor
  extends ProcessWindowFunction[(Long, Long, Option[String]), (String, Long, Long, String), String, TimeWindow] {

  // Reuse DateTimeFormatter instance for better performance
  @transient private lazy val formatter: DateTimeFormatter =
    DateTimeFormatter.ofPattern("yyyy-MM-dd")

  override def process(
    key: String,
    context: Context,
    elements: Iterable[(Long, Long, Option[String])],
    out: Collector[(String, Long, Long, String)]
  ): Unit = {
    val (totalCount, uniqueCount, dateFromLog) = elements.head

    val fallbackDate = Instant.ofEpochMilli(context.window.getStart)
      .atZone(ZoneId.of("Asia/Ho_Chi_Minh"))
      .format(formatter)

    val date = dateFromLog.getOrElse(fallbackDate)
    out.collect((key, totalCount, uniqueCount, date))
  }
}

// Legacy WindowFunction kept for backward compatibility (deprecated)
@deprecated("Use AdTypeAggregateFunction with AdTypeWindowProcessor instead", "1.1")
class AdTypeCountUvWindowFunction
  extends org.apache.flink.streaming.api.scala.function.WindowFunction[LogEvent, (String, Long, Long, String), String, TimeWindow] {

  private val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")

  override def apply(
    key: String,
    window: TimeWindow,
    input: Iterable[LogEvent],
    out: Collector[(String, Long, Long, String)]
  ): Unit = {
    val totalCount = input.size
    val uniqueUuids = input.map(_.uuid).toSet.size

    val dateFromLog = input.flatMap(ev => Option(ev.date)).headOption
    val fallbackDate = Instant.ofEpochMilli(window.getStart)
      .atZone(ZoneId.of("Asia/Ho_Chi_Minh"))
      .format(formatter)
    val date = dateFromLog.getOrElse(fallbackDate)
    out.collect((key, totalCount, uniqueUuids, date))
  }
}
