package com.flinkbigdata

import org.apache.flink.streaming.api.scala.function.WindowFunction
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import java.time.{Instant, ZoneId}
import java.time.format.DateTimeFormatter

class AdTypeCountUvWindowFunction
  extends WindowFunction[LogEvent, (String, Long, Long, String), String, TimeWindow] {

  override def apply(
                      key: String,
                      window: TimeWindow,
                      input: Iterable[LogEvent],
                      out: Collector[(String, Long, Long, String)]
                    ): Unit = {
    val totalCount = input.size
    val uniqueUuids = input.map(_.uuid).toSet.size

    val dateFromLog = input.flatMap(ev => Option(ev.date)).headOption
    val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
    val fallbackDate = Instant.ofEpochMilli(window.getStart)
      .atZone(ZoneId.of("Asia/Ho_Chi_Minh"))
      .format(formatter)
    val date = dateFromLog.getOrElse(fallbackDate)
    out.collect((key, totalCount, uniqueUuids, date))
  }
}
