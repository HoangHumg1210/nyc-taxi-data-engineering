import os
import sys
from datetime import datetime

import psycopg2
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from state import update_state, parse_period, periods_from_args


BRONZE = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
SILVER = "silver"
ZONE_PATH = f"s3a://{BRONZE}/reference/taxi_zone_lookup.csv"

# Cot goc -> ten cot moi -> kieu du lieu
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
TRIP_TIME_MAX_DIFF = 120

# Ma quy tac gan co -> ten cot co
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

# Ket noi Spark voi MinIO
spark = (
    SparkSession.builder
    .appName("clean_silver")
    .config("spark.hadoop.fs.s3a.endpoint", "http://" + os.getenv("MINIO_ENDPOINT"))
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    # du lieu luu gio dia phuong New York khong kem mui gio, de UTC de Spark khong tu doi gio
    .config("spark.sql.session.timeZone", "UTC")
    # moi thang khoang 20 trieu dong nen tang so partition khi shuffle
    .config("spark.sql.shuffle.partitions", "32")
    # chi ghi de partition cua thang dang chay, khong xoa cac thang khac
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

# Tat canh bao "Calling spill() on RowBasedKeyValueBatch": vo hai, chi la bang hash nhanh day bo nho
# nen Spark tu chuyen sang cach gom nhom thuong
_log4j = spark._jvm.org.apache.logging.log4j
_log4j.core.config.Configurator.setLevel(
    "org.apache.spark.sql.catalyst.expressions.RowBasedKeyValueBatch", _log4j.Level.ERROR
)

# Ket noi PostgreSQL de ghi log
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
)


def read_zone_ids():
    zones = spark.read.option("header", True).csv(ZONE_PATH)
    return [int(r["LocationID"]) for r in zones.select("LocationID").collect()]


def standardize(df):
    # Thieu cot thi dung luon, khong xu ly tiep
    missing = [old for old, new, kieu in COLUMNS if old not in df.columns]
    if missing:
        raise Exception("Thiếu cột: " + ", ".join(missing))
    # Doi ten cot va ep kieu
    return df.select([F.col(old).cast(kieu).alias(new) for old, new, kieu in COLUMNS])


def check_rules(df, year, month, zone_ids):
    # Quy tac loai bo (cach ly): vi pham quy tac nao truoc thi ghi ma quy tac do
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

    # Quy tac gan co: giu dong, them cot true/false
    real_seconds = F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")
    speed = F.col("trip_miles") / (F.col("trip_time") / 3600)
    is_dst = F.col("dropoff_datetime") < F.col("pickup_datetime")
    # ngay doi gio: Chu nhat thu 2 cua thang 3 (bat dau gio mua he) va Chu nhat dau tien cua thang 11 (ket thuc gio mua he)
    p = F.col("pickup_datetime")
    dst_day = (((F.month(p) == 3) & F.dayofmonth(p).between(8, 14)) | ((F.month(p) == 11) & F.dayofmonth(p).between(1, 7))) & (F.dayofweek(p) == 1)
    # gio khong ton tai khi bat dau gio mua he: 2h sang ngay doi gio thang 3
    is_dst = is_dst | (dst_day & (F.month(p) == 3) & (F.hour(p) == 2))
    # chuyen di qua thoi diem doi gio: (gio tra - gio don) lech trip_time khoang 1 gio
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

    # Cot tinh them
    company = F.when(F.col("hvfhs_license_num") == "HV0003", "Uber").when(F.col("hvfhs_license_num") == "HV0005", "Lyft") \
        .when(F.col("hvfhs_license_num") == "HV0002", "Juno").when(F.col("hvfhs_license_num") == "HV0004", "Via")
    total = F.col("base_passenger_fare") + F.col("tolls") + F.col("bcf") + F.col("sales_tax") + F.col("congestion_surcharge") \
        + F.col("airport_fee") + F.col("cbd_congestion_fee") + F.col("tips")
    wait = (F.col("pickup_datetime").cast("long") - F.col("request_datetime").cast("long")) / 60
    df = (
        df.withColumn("company", company)
        # thoi luong lay tu trip_time vi khong bi anh huong khi doi gio
        .withColumn("trip_duration_min", F.round(F.col("trip_time") / 60, 2))
        .withColumn("trip_time_diff_sec", F.abs(F.col("trip_time") - real_seconds))
        # thoi gian cho chi tinh khi dat xe truoc khi don
        .withColumn("wait_time_min", F.when(~F.col("is_request_after_pickup"), F.round(wait, 2)))
        .withColumn("total_passenger_amount", F.round(total, 2))
        .withColumn("driver_pay_ratio", F.when(F.col("base_passenger_fare") > 0, F.round(F.col("driver_pay") / F.col("base_passenger_fare"), 4)))
    )
    return df


def save_dq_result(period, results, run_id):
    cur = conn.cursor()
    # Chay lai thang nao thi xoa ket qua cu cua thang do
    cur.execute("DELETE FROM meta.dq_result WHERE period = %s", (period,))
    for rule_id, total, failed in results:
        rate = round(100 * (1 - failed / total), 3) if total else None
        cur.execute(
            "INSERT INTO meta.dq_result (period, rule_id, total_rows, failed_rows, pass_rate, run_id) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (period, rule_id, total, failed, rate, run_id),
        )
    conn.commit()
    cur.close()


def save_silver_log(log, run_id, started, finished):
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO meta.silver_log (run_id, period, bronze_rows, duplicate_rows, rejected_rows, "
        "silver_rows, is_matched, status, message, started_at, finished_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (run_id, log["period"], log["bronze_rows"], log["duplicate_rows"], log["rejected_rows"],
         log["silver_rows"], log["is_matched"], log["status"], log["message"], started, finished),
    )
    conn.commit()
    cur.close()


def delete_path(path):
    """Xoá 1 thư mục trên MinIO (qua Hadoop FS). Dùng khi chạy lại 1 kỳ."""
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(hpath):
        fs.delete(hpath, True)


def process_month(period, zone_ids, run_id):
    year, mm = parse_period(period)
    month = int(mm)
    started = datetime.now()
    print(f"\n=== Kỳ {period} ===")

    log = {"period": period, "bronze_rows": None, "duplicate_rows": None, "rejected_rows": None,
           "silver_rows": None, "is_matched": None, "status": "FAILED", "message": None}
    silver_path = f"s3a://{SILVER}/fhvhv/year={year}/month={mm}/"
    bad_path = f"s3a://{SILVER}/quarantine/year={year}/month={mm}/"
    clean = None
    try:
        # 1. Doc Bronze
        raw = spark.read.parquet(f"s3a://{BRONZE}/fhvhv/year={year}/month={mm}/")
        bronze_rows = raw.count()

        # 2. Chuan hoa, bo dong trung (luu tam de 2 lan ghi ben duoi khong phai bo trung lai)
        clean = standardize(raw).dropDuplicates().persist(StorageLevel.MEMORY_AND_DISK)

        # 3. Kiem tra quy tac, them cot
        df = check_rules(clean, year, month, zone_ids)
        df = (
            df.withColumn("pickup_date", F.to_date("pickup_datetime"))
            .withColumn("pickup_hour", F.hour("pickup_datetime"))
            .withColumn("source_file", F.lit(f"fhvhv_tripdata_{period}.parquet"))
            .withColumn("run_id", F.lit(run_id))
            .withColumn("processed_at", F.current_timestamp())
            .withColumn("year", F.lit(str(year)))
            .withColumn("month", F.lit(mm))
        )

        # 4. Mot lan duyet: dem so dong theo ly do loai bo va cong cac co (chi tinh tren dong hop le)
        stats = df.groupBy("reject_reason").agg(
            F.count("*").alias("n"),
            *[F.sum(F.col(col).cast("int")).alias(rid) for rid, col in FLAG_RULES.items()],
        ).collect()
        after_dedup = sum(r["n"] for r in stats)
        duplicate_rows = bronze_rows - after_dedup
        reason_count = {r["reject_reason"]: r["n"] for r in stats if r["reject_reason"] is not None}
        flag_sum = next((r for r in stats if r["reject_reason"] is None), {rid: 0 for rid in FLAG_RULES})

        # 5. Ghi Silver va quarantine (moi thang khoang 20 trieu dong nen gop thanh 4 file, coalesce khong shuffle)
        # Xoá quarantine cũ của kỳ này trước: nếu lần chạy lại không còn dòng nào bị loại,
        # ghi đè động sẽ không ghi gì và dữ liệu cách ly cũ vẫn nằm lại -> đếm sai.
        delete_path(bad_path)
        df.filter(F.col("reject_reason").isNull()).drop("reject_reason") \
            .coalesce(4).write.mode("overwrite").partitionBy("year", "month") \
            .parquet(f"s3a://{SILVER}/fhvhv/")
        df.filter(F.col("reject_reason").isNotNull()) \
            .coalesce(1).write.mode("overwrite").partitionBy("year", "month") \
            .parquet(f"s3a://{SILVER}/quarantine/")

        # 6. Doc lai so dong vua ghi de doi chieu (count tren parquet chi doc metadata nen nhanh)
        silver_rows = spark.read.parquet(silver_path).count()
        try:
            rejected_rows = spark.read.parquet(bad_path).count()
        except Exception:
            rejected_rows = 0  # thang nay khong co dong nao bi loai

        # Doi chieu: so dong sau bo trung = Silver + cach ly (so da ghi phai khop so da tinh)
        is_matched = (after_dedup == silver_rows + rejected_rows) and (rejected_rows == sum(reason_count.values()))
        print(f"  Bronze: {bronze_rows:,} | Trùng: {duplicate_rows:,} | Cách ly: {rejected_rows:,} | Silver: {silver_rows:,}")
        print(f"  Đối chiếu: {bronze_rows:,} = {silver_rows:,} + {rejected_rows:,} + {duplicate_rows:,} -> {'KHỚP' if is_matched else 'LỆCH'}")

        # 7. Ghi ket qua tung quy tac
        results = [("R01", bronze_rows, duplicate_rows)]
        for rid in ["R02", "R03", "R04", "R05", "R06"]:
            results.append((rid, after_dedup, reason_count.get(rid, 0)))
        for rid in FLAG_RULES:
            results.append((rid, silver_rows, flag_sum[rid] or 0))
        save_dq_result(period, results, run_id)

        for rid, total, failed in results:
            if failed > 0:
                print(f"    {rid}: {failed:,} dòng")

        log.update({"bronze_rows": bronze_rows, "duplicate_rows": duplicate_rows,
                    "rejected_rows": rejected_rows, "silver_rows": silver_rows, "is_matched": is_matched})
        if is_matched:
            log["status"] = "SUCCESS"
        else:
            log["message"] = "Số dòng không khớp giữa Bronze và Silver"

    except Exception as e:
        log["message"] = str(e)[:500]
        print("  FAILED:", log["message"][:300])

    if clean is not None:
        clean.unpersist()
        
    state = {"silver_status": log["status"], "last_run_id": run_id}
    if log["status"] == "SUCCESS":
        state.update(silver_rows=log["silver_rows"], dw_status="PENDING")  # Silver đổi -> kho phải nạp lại
    update_state(conn, period, **state)
    
    save_silver_log(log, run_id, started, datetime.now())
    print(f"  {log['status']} ({(datetime.now() - started).seconds} giây)")
    return log


if __name__ == "__main__":
    # Vi du: clean_silver.py 2025-01 2026-02 (khong truyen thi chay moi ky co file trong data/raw)
    periods = periods_from_args(sys.argv[1:])

    run_id = datetime.now().strftime("%Y%m%d%H%M%S")
    zone_ids = read_zone_ids()
    print(f"Lượt chạy {run_id} | {len(periods)} tháng | {len(zone_ids)} mã khu vực")
    start_all = datetime.now()

    logs = []
    for p in periods:
        log = process_month(p, zone_ids, run_id)
        logs.append(log)
        # Spark het bo nho thi dung luon, cac thang sau cung se loi
        if "OutOfMemoryError" in (log["message"] or ""):
            print("Spark hết bộ nhớ, dừng chương trình.")
            break

    print("\n===== TỔNG KẾT =====")
    print(f"{'Kỳ':<8} | {'Bronze':>11} | {'Trùng':>7} | {'Cách ly':>8} | {'Silver':>11} | Trạng thái")
    for l in logs:
        nums = [f"{l[k]:,}" if l[k] is not None else "-" for k in
                ["bronze_rows", "duplicate_rows", "rejected_rows", "silver_rows"]]
        print(f"{l['period']:<8} | {nums[0]:>11} | {nums[1]:>7} | {nums[2]:>8} | {nums[3]:>11} | {l['status']}")
    print(f"Tổng thời gian: {(datetime.now() - start_all).seconds} giây")

    conn.close()
    spark.stop()

    if any(l['status'] == "FAILED" for l in logs):
        sys.exit(1)