"""Cấu hình chung cho pytest: thêm scripts/ vào đường dẫn import và tạo 1 SparkSession cục bộ.

Chạy trong container Spark:  docker exec nyc-spark python3 -m pytest -q tests
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
# Spark chạy worker Python bằng lệnh "python3"; trên Windows không có lệnh này -> dùng đúng Python đang chạy
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Cột gốc của file TLC (trước khi chuẩn hoá) và 1 dòng hợp lệ làm mẫu.
# Mọi giá trị để dạng chuỗi, standardize() sẽ ép kiểu giống khi chạy thật.
RAW_COLUMNS = ["hvfhs_license_num", "dispatching_base_num", "originating_base_num", "request_datetime",
               "on_scene_datetime", "pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID",
               "trip_miles", "trip_time", "base_passenger_fare", "tolls", "bcf", "sales_tax",
               "congestion_surcharge", "airport_fee", "tips", "driver_pay", "shared_request_flag",
               "shared_match_flag", "access_a_ride_flag", "wav_request_flag", "wav_match_flag",
               "cbd_congestion_fee"]

VALID_ROW = {
    "hvfhs_license_num": "HV0003",          # Uber
    "dispatching_base_num": "B03404",
    "originating_base_num": "B03404",
    "request_datetime": "2025-03-05 10:00:00",
    "on_scene_datetime": "2025-03-05 10:03:00",
    "pickup_datetime": "2025-03-05 10:05:00",
    "dropoff_datetime": "2025-03-05 10:25:00",   # 20 phút
    "PULocationID": "100",
    "DOLocationID": "200",
    "trip_miles": "5.0",                     # 15 dặm/giờ
    "trip_time": "1200",
    "base_passenger_fare": "20.00",
    "tolls": "0",
    "bcf": "0.50",
    "sales_tax": "1.80",
    "congestion_surcharge": "2.75",
    "airport_fee": "0",
    "tips": "0",
    "driver_pay": "15.00",
    "shared_request_flag": "N",
    "shared_match_flag": "N",
    "access_a_ride_flag": "N",
    "wav_request_flag": "N",
    "wav_match_flag": "N",
    "cbd_congestion_fee": "0",
}

ZONE_IDS = list(range(1, 266))   # 265 khu vực của taxi_zone_lookup


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture
def make_raw(spark):
    """make_raw({"trip_time": "0"}, {...}) -> DataFrame dạng file TLC, mỗi dict là 1 dòng (ghi đè dòng mẫu)."""
    from pyspark.sql.types import StringType, StructField, StructType
    schema = StructType([StructField(c, StringType()) for c in RAW_COLUMNS])

    def _make(*changes):
        rows = []
        for ch in changes:
            row = dict(VALID_ROW, **ch)
            rows.append(tuple(row[c] for c in RAW_COLUMNS))
        return spark.createDataFrame(rows, schema)
    return _make
