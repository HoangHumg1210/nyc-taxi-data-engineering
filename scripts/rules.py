from pyspark.sql import functions as F

# (cột gốc, tên mới, kiểu dữ liệu)
COLUMNS = [
    ("hvfhs_license_num", "hvfhs_license_num", "string"),
    ("dispatching_base_num", "dispatching_base_num", "string"),
    ("originating_base_num", "originating_base_num", "string"),
    ("request_datetime", "request_datetime", "timestamp"),
    ("on_scene_datetime", "on_scene_datetime", "timestamp"),
    ("pickup_datetime", "pickup_datetime", "timestamp"),
    ("dropoff_datetime", "dropoff_datetime", "timestamp"),
    ("PULocationID", "pu_location_id", "int"),
    ("DOLocationID", "do_location_id", "int"),
    ("trip_miles", "trip_miles", "double"),
    ("trip_time", "trip_time", "long"),
    ("base_passenger_fare", "base_passenger_fare", "double"),
    ("tolls", "tolls", "double"),
    ("bcf", "bcf", "double"),
    ("sales_tax", "sales_tax", "double"),
    ("congestion_surcharge", "congestion_surcharge", "double"),
    ("airport_fee", "airport_fee", "double"),
    ("tips", "tips", "double"),
    ("driver_pay", "driver_pay", "double"),
    ("shared_request_flag", "shared_request_flag", "string"),
    ("shared_match_flag", "shared_match_flag", "string"),
    ("access_a_ride_flag", "access_a_ride_flag", "string"),
    ("wav_request_flag", "wav_request_flag", "string"),
    ("wav_match_flag", "wav_match_flag", "string"),
    ("cbd_congestion_fee", "cbd_congestion_fee", "double"),
]

FLAG_COLS = ["shared_request_flag", "shared_match_flag", "access_a_ride_flag", "wav_request_flag", "wav_match_flag"]
COMPANIES = {"HV0002": "Juno", "HV0003": "Uber", "HV0004": "Via", "HV0005": "Lyft"}
AIRPORTS = [1, 132, 138]  # Newark, JFK, LaGuardia
TRIP_TIME_MAX_DIFF = 120  # giây

FLAG_RULES = {
    "F01": "is_dst_affected",
    "F02": "is_request_after_pickup",
    "F03": "is_trip_time_mismatch",
    "F04": "is_zero_distance",
    "F05": "is_abnormal_speed",
    "F06": "is_zero_fare",
    "F07": "is_invalid_airport_fee",
    "F08": "is_invalid_cbd_fee",
    "F09": "is_invalid_congestion_fee",
    "F10": "is_shared_conflict",
    "F11": "is_unknown_zone",
}


def standardize(df):
    missing = [old for old, _, _ in COLUMNS if old not in df.columns]
    if missing:
        raise Exception("Thiếu cột: " + ", ".join(missing))
    return df.select([F.col(old).cast(dtype).alias(new) for old, new, dtype in COLUMNS])


def check_rules(df, year, month, zone_ids):
    # Dòng vi phạm nhiều quy tắc thì chỉ ghi quy tắc đầu tiên
    bad_flag = F.lit(False)
    for c in FLAG_COLS:
        bad_flag = bad_flag | F.coalesce(~F.col(c).isin("Y", "N"), F.lit(True))

    reason = (
        F.when(F.col("pickup_datetime").isNull() | F.col("dropoff_datetime").isNull() | F.col("hvfhs_license_num").isNull()
               | F.col("pu_location_id").isNull() | F.col("do_location_id").isNull(), "R02")
        .when(~F.col("hvfhs_license_num").isin(list(COMPANIES)) | ~F.col("pu_location_id").isin(zone_ids)
              | ~F.col("do_location_id").isin(zone_ids) | bad_flag, "R03")
        .when((F.year("pickup_datetime") != year) | (F.month("pickup_datetime") != month), "R04")
        .when(F.coalesce(F.col("trip_time") <= 0, F.lit(True)), "R05")
        .when((F.col("base_passenger_fare") < 0) | (F.col("driver_pay") < 0), "R06")
    )
    df = df.withColumn("reject_reason", reason)

    # Các cờ F01-F11, dòng vẫn được giữ lại
    real_seconds = F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")
    speed = F.when(F.col("trip_time") > 0, F.col("trip_miles") / (F.col("trip_time") / 3600))
    is_dst = F.col("dropoff_datetime") < F.col("pickup_datetime")
    # Mỹ đổi giờ vào Chủ nhật thứ 2 của tháng 3 và Chủ nhật đầu tiên của tháng 11
    p = F.col("pickup_datetime")
    dst_day = (F.dayofweek(p) == 1) & (
        ((F.month(p) == 3) & F.dayofmonth(p).between(8, 14))
        | ((F.month(p) == 11) & F.dayofmonth(p).between(1, 7))
    )
    # 2 giờ sáng ngày đổi giờ tháng 3 không tồn tại
    is_dst = is_dst | (dst_day & (F.month(p) == 3) & (F.hour(p) == 2))
    # chuyến đi qua lúc đổi giờ thì (giờ trả - giờ đón) lệch trip_time khoảng 1 giờ
    is_dst = is_dst | (dst_day & (F.abs(F.abs(real_seconds - F.col("trip_time")) - 3600) <= 600))
    not_airport = ~F.col("pu_location_id").isin(AIRPORTS) & ~F.col("do_location_id").isin(AIRPORTS)

    flags = {
        "is_dst_affected": is_dst,
        "is_request_after_pickup": F.col("request_datetime") > F.col("pickup_datetime"),
        "is_trip_time_mismatch": (F.abs(F.col("trip_time") - real_seconds) > TRIP_TIME_MAX_DIFF) & ~is_dst,
        "is_zero_distance": F.col("trip_miles") == 0,
        "is_abnormal_speed": (speed > 80) | ((F.col("trip_miles") > 1) & (speed < 1)),
        "is_zero_fare": F.col("base_passenger_fare") == 0,
        "is_invalid_airport_fee": ~F.col("airport_fee").isin(0, 1.25, 2.5, 5.0) | ((F.col("airport_fee") > 0) & not_airport),
        "is_invalid_cbd_fee": ~F.col("cbd_congestion_fee").isin(0, 1.5),
        "is_invalid_congestion_fee": ~F.col("congestion_surcharge").isin(0, 0.75, 2.75)
        | ((F.col("access_a_ride_flag") == "Y") & (F.col("congestion_surcharge") > 0)),
        "is_shared_conflict": (F.col("shared_match_flag") == "Y") & (F.col("shared_request_flag") == "N"),
        "is_unknown_zone": F.col("pu_location_id").isin(264, 265) | F.col("do_location_id").isin(264, 265),
    }
    for name, cond in flags.items():
        df = df.withColumn(name, F.coalesce(cond, F.lit(False)))

    company = F.coalesce(*[F.when(F.col("hvfhs_license_num") == code, name) for code, name in COMPANIES.items()])
    total = (F.col("base_passenger_fare") + F.col("tolls") + F.col("bcf") + F.col("sales_tax")
             + F.col("congestion_surcharge") + F.col("airport_fee") + F.col("cbd_congestion_fee") + F.col("tips"))
    wait = (F.col("pickup_datetime").cast("long") - F.col("request_datetime").cast("long")) / 60
    return (
        df.withColumn("company", company)
        # lấy từ trip_time vì không bị ảnh hưởng khi đổi giờ
        .withColumn("trip_duration_min", F.round(F.col("trip_time") / 60, 2))
        .withColumn("trip_time_diff_sec", F.abs(F.col("trip_time") - real_seconds))
        .withColumn("wait_time_min", F.when(~F.col("is_request_after_pickup"), F.round(wait, 2)))
        .withColumn("total_passenger_amount", F.round(total, 2))
        .withColumn("driver_pay_ratio", F.when(
            F.col("base_passenger_fare") > 0,
            F.round(F.col("driver_pay") / F.col("base_passenger_fare"), 4)))
    )
