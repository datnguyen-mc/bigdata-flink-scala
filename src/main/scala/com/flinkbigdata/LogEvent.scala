package com.flinkbigdata

case class LogEvent(
  userId: String,
  inventory: String,
  adType: String,
  timestamp: Long
)
