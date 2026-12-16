"""Phần biến đổi của tầng DW: Silver -> dòng fact, và lịch ngày nghỉ lễ cho dim_date.

Tách riêng khỏi load_dw.py để test được (tests/test_dw_transform.py).
"""
import calendar
from datetime import date, timedelta

from pyspark.sql import functions as F

# 5 cờ Y/N -> bit của trip_type_key
TRIP_FLAGS = ["shared_request_flag",
              "shared_match_flag",
              "access_a_ride_flag",
              "wav_request_flag", "wav_match_flag"]

# 11 cờ chất lượng F01-F11 -> bit của dq_flag_key
DQ_FLAGS = ["is_dst_affected",
            "is_request_after_pickup", "is_trip_time_mismatch", "is_zero_distance",
            "is_abnormal_speed", "is_zero_fare", "is_invalid_airport_fee", "is_invalid_cbd_fee",
            "is_invalid_congestion_fee", "is_shared_conflict", "is_unknown_zone"]

MONEY = ["base_passenger_fare", "tolls", "bcf", "sales_tax", "congestion_surcharge",
         "airport_fee", "cbd_congestion_fee", "tips", "driver_pay"]

FACT_COLS = ["pickup_date_key", "pickup_hour", "pu_zone_key", "do_zone_key", "company_key",
             "trip_type_key", "dq_flag_key", "trip_miles", "trip_time_sec", "wait_time_sec"] + MONEY


def holidays(year):
    """Ngày nghỉ lễ liên bang Mỹ (5 U.S.C. 6103) của 1 năm, theo ngày nghỉ thực tế của OPM:
    lễ rơi vào thứ Bảy thì nghỉ bù thứ Sáu, rơi vào Chủ nhật thì nghỉ bù thứ Hai."""
    def nth_weekday(month, weekday, n):      # weekday: 0 = thứ Hai; n = -1 là lần cuối trong tháng
        days = [d for d in range(1, calendar.monthrange(year, month)[1] + 1)
                if date(year, month, d).weekday() == weekday]
        return date(year, month, days[n])

    def observed(d):
        if d.weekday() == 5:
            return d - timedelta(days=1)
        if d.weekday() == 6:
            return d + timedelta(days=1)
        return d

    return {
        observed(date(year, 1, 1)): "New Year's Day",
        nth_weekday(1, 0, 2): "Birthday of Martin Luther King, Jr.",
        nth_weekday(2, 0, 2): "Washington's Birthday",
        nth_weekday(5, 0, -1): "Memorial Day",
        observed(date(year, 6, 19)): "Juneteenth National Independence Day",
        observed(date(year, 7, 4)): "Independence Day",
        nth_weekday(9, 0, 0): "Labor Day",
        nth_weekday(10, 0, 1): "Columbus Day",
        observed(date(year, 11, 11)): "Veterans Day",
        nth_weekday(11, 3, 3): "Thanksgiving Day",
        observed(date(year, 12, 25)): "Christmas Day",
    }


def to_fact(df):
    trip_type_key = sum(F.when(F.col(c) == "Y", 1 << i).otherwise(0) for i, c in enumerate(TRIP_FLAGS))
    dq_flag_key = sum(F.when(F.col(c), 1 << i).otherwise(0) for i, c in enumerate(DQ_FLAGS))
    # thời gian cho chỉ tính khi đặt xe trước khi đón
    wait = F.col("pickup_datetime").cast("long") - F.col("request_datetime").cast("long")

    return df.select(
        F.date_format("pickup_datetime", "yyyyMMdd").cast("int").alias("pickup_date_key"),
        F.hour("pickup_datetime").alias("pickup_hour"),
        F.col("pu_location_id").alias("pu_zone_key"),
        F.col("do_location_id").alias("do_zone_key"),
        F.substring("hvfhs_license_num", 6, 1).cast("int").alias("company_key"),
        trip_type_key.alias("trip_type_key"),
        dq_flag_key.alias("dq_flag_key"),
        F.col("trip_miles").cast("float").alias("trip_miles"),
        F.col("trip_time").cast("int").alias("trip_time_sec"),
        F.when(~F.col("is_request_after_pickup"), wait).cast("int").alias("wait_time_sec"),
        *[F.col(c).cast("decimal(8,2)").alias(c) for c in MONEY],
    )
