import os
import shutil
import sys
from datetime import datetime

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from state import update_state

YEAR = 2025
SILVER = os.getenv("SILVER_PATH", "s3a://silver/fhvhv")
TMP_DIR = os.getenv("DW_TMP_DIR", "/spark-tmp/dw")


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

spark = (
    SparkSession.builder
    .appName("load_dw")
    .config("spark.hadoop.fs.s3a.endpoint", "http://" + os.getenv("MINIO_ENDPOINT", "minio:9000"))
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", ""))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", ""))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
)


def silver_ok(period):
    # chỉ nạp tháng mà lần chạy Silver gần nhất thành công
    cur = conn.cursor()
    cur.execute("""SELECT status
                FROM meta.silver_log
                WHERE period = %s
                ORDER BY finished_at DESC LIMIT 1""", (period,))
    row = cur.fetchone()
    cur.close()
    return row is not None and row[0] == "SUCCESS"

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

def save_log(run_id, period, silver_rows, fact_rows, is_matched, status, message, started):
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO meta.dw_log (run_id, period, silver_rows, fact_rows, is_matched, status, message, started_at, finished_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (run_id, period, silver_rows, fact_rows, is_matched, status, message, started, datetime.now()),
    )
    conn.commit()
    cur.close()

def process_month(month, run_id):
    mm = f"{month:02d}"
    period = f"{YEAR}-{mm}"
    partition = f"dw.fact_trip_{YEAR}_{mm}"
    out_dir = f"{TMP_DIR}/{YEAR}_{mm}"
    started = datetime.now()
    print(f"\n=== Kỳ {period} ===")

    silver_rows = fact_rows = is_matched = None
    status, message = "FAILED", None
    try:
        if not silver_ok(period):
            raise Exception("Silver của tháng này chưa chạy thành công")

        # 1. Đọc Silver, đổi sang dạng fact
        silver = spark.read.parquet(f"{SILVER}/year={YEAR}/month={mm}/")
        silver_rows = silver.count()
        print(f"  Đọc Silver: {silver_rows:,} dòng", flush=True)
        fact = to_fact(silver)

        # 2. Ghi ra CSV tam (khong header) de COPY vao PostgreSQL
        shutil.rmtree(out_dir, ignore_errors=True)
        fact.write.mode("overwrite").option("header", False).csv("file://" + out_dir)
        print(f"  Ghi CSV tạm xong: ({(datetime.now() - started).seconds} giây)", flush=True)

        # 3. Lam trong partition tháng này roi COPY vao, ca 2 trong 1 giao dich:
        cur = conn.cursor()
        cur.execute(f"TRUNCATE {partition}")
        copy_sql = f"COPY {partition} ({', '.join(FACT_COLS)}) FROM STDIN WITH (FORMAT csv)"
        for name in sorted(os.listdir(out_dir)):
            if name.startswith("part-") and name.endswith(".csv"):
                with open(os.path.join(out_dir, name), encoding="utf-8") as f:
                    cur.copy_expert(copy_sql, f)
                    print(f"  COPY {name} -> {partition}", flush=True)
        conn.commit()

        # 4. Doi soat: so dong fact cua thang phai bang so dong Silver
        cur.execute(f"SELECT count(*) FROM {partition}")
        fact_rows = cur.fetchone()[0]
        # cap nhat thong ke cho bo lap ke hoach truy van
        cur.execute(f"ANALYZE {partition}")
        conn.commit()
        cur.close()

        is_matched = fact_rows == silver_rows
        print(f"  Silver: {silver_rows:,} | Fact: {fact_rows:,} -> {'KHỚP' if is_matched else 'LỆCH'}")
        if is_matched:
            status = "SUCCESS"
        else:
            message = "Số dòng fact không khớp Silver"

    except Exception as e:
        conn.rollback()
        message = str(e)[:500]
        print("  FAILED:", message[:300])

    shutil.rmtree(out_dir, ignore_errors=True)
    save_log(run_id, period, silver_rows, fact_rows, is_matched, status, message, started)
    state = {"dw_status":status, "last_run_id": run_id}
    if status == "SUCCESS":
        state['fact_rows'] = fact_rows
    update_state(conn, period, **state)
    print(f"  {status} ({(datetime.now() - started).seconds} giây)")
    return status


if __name__ == "__main__":
    if len(sys.argv) > 1:
        months = [int(p.split("-")[1]) for p in sys.argv[1:]]
    else:
        months = list(range(1, 13))

    run_id = datetime.now().strftime("%Y%m%d%H%M%S")
    print(f"Lượt nạp kho {run_id} | {len(months)} tháng")
    status = []
    for m in months:
        status.append(process_month(m, run_id))

    conn.close()
    spark.stop()
    if "FAILED" in status:
        sys.exit(1)