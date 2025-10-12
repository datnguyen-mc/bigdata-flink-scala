package com.flinkbigdata

import org.apache.flink.api.common.functions.AggregateFunction

class CTRAggregator extends AggregateFunction[
	LogEvent,                      // Input type
	(Long, Long),                  // Accumulator type
	(Long, Long, Double)           // Output type
] {

	override def createAccumulator(): (Long, Long) = (0L, 0L)

	override def add(value: LogEvent, acc: (Long, Long)): (Long, Long) = {
		val (clicks, impressions) = acc
		value.adType match {
			case "click"       => (clicks + 1, impressions)
			case "impression"  => (clicks, impressions + 1)
			case _             => acc
		}
	}

	override def getResult(acc: (Long, Long)): (Long, Long, Double) = {
		val ctr = if (acc._2 == 0) 0.0 else acc._1.toDouble / acc._2
		(acc._1, acc._2, ctr)
	}

	override def merge(a: (Long, Long), b: (Long, Long)): (Long, Long) =
		(a._1 + b._1, a._2 + b._2)
}
