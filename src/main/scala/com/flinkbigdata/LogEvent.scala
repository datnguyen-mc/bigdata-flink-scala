package com.flinkbigdata

case class LogEvent(
   os: String,
   agent: String,
   hostname: String,
   uuid: String,
   date: String,
   ad_type: String,
   ad_platform: Int,
   inventory_ad_type: Int,
   inventory_code: Int,
   script_version: String,
   banner_size: String,
   ad_id: String,
   sub_id: String,
   tracking_code: String,
   height: String,
   width: String,
   banner_type: Int,
   inventory_type_id: Int,
   coupang_id: String,
   media_type: Int
 )
