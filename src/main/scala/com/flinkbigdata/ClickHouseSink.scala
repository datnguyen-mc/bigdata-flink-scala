package com.flinkbigdata

import org.apache.flink.streaming.api.functions.sink.SinkFunction
import java.sql.DriverManager

class ClickHouseSink(url: String, table: String, user: String, password: String)
  extends SinkFunction[(String, Long, Long, Double)] {

  override def invoke(value: (String, Long, Long, Double), context: SinkFunction.Context): Unit = {
    val conn = DriverManager.getConnection(url, user, password)
    val stmt = conn.prepareStatement(s"INSERT INTO $table (inventory, clicks, impressions, ctr) VALUES (?, ?, ?, ?)")
    stmt.setString(1, value._1)
    stmt.setLong(2, value._2)
    stmt.setLong(3, value._3)
    stmt.setDouble(4, value._4)
    stmt.executeUpdate()
    stmt.close()
    conn.close()
  }
}
