import os
import sys
from datetime import datetime

from pyspark import StorageLevel
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from connections import connect_postgres, create_spark
from state import update_state, parse_period, periods_from_args
from rules import FLAG_RULES, check_rules, standardize

BRONZE = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
SILVER = "silver"
ZONE_PATH = f"s3a://{BRONZE}/reference/taxi_zone_lookup.csv"

spark = create_spark("clean_silver", {
    # mỗi tháng khoảng 20 triệu dòng
    "spark.sql.shuffle.partitions": "32",
    # chỉ ghi đè partition của tháng đang chạy, không xóa các tháng khác
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
})

# Tắt cảnh báo "Calling spill() on RowBasedKeyValueBatch" in ra liên tục, không ảnh hưởng kết quả
_log4j = spark._jvm.org.apache.logging.log4j
_log4j.core.config.Configurator.setLevel(
    "org.apache.spark.sql.catalyst.expressions.RowBasedKeyValueBatch", _log4j.Level.ERROR
)

conn = connect_postgres()


def read_zone_ids():
    zones = spark.read.option("header", True).csv(ZONE_PATH)
    return [int(r["LocationID"]) for r in zones.select("LocationID").collect()]


def save_dq_result(period, results, run_id):
    cur = conn.cursor()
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
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(hpath):
        fs.delete(hpath, True)


def add_metadata(df, period, year, mm, run_id):
    return (
        df.withColumn("pickup_date", F.to_date("pickup_datetime"))
        .withColumn("pickup_hour", F.hour("pickup_datetime"))
        .withColumn("source_file", F.lit(f"fhvhv_tripdata_{period}.parquet"))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("year", F.lit(str(year)))
        .withColumn("month", F.lit(mm))
    )


def count_violations(df):
    # gom hết vào một lần quét; reject_reason = null là nhóm dòng hợp lệ
    stats = df.groupBy("reject_reason").agg(
        F.count("*").alias("n"),
        *[F.sum(F.col(col).cast("int")).alias(rid) for rid, col in FLAG_RULES.items()],
    ).collect()
    total = sum(r["n"] for r in stats)
    rejected = {r["reject_reason"]: r["n"] for r in stats if r["reject_reason"] is not None}
    flagged = next((r for r in stats if r["reject_reason"] is None), {rid: 0 for rid in FLAG_RULES})
    return total, rejected, flagged


def write_silver(df, bad_path):
    # Ghi đè động không làm gì nếu không có dòng nào bị loại, nên phải tự xóa
    # quarantine của lần chạy trước, không thì đếm sai
    delete_path(bad_path)
    df.filter(F.col("reject_reason").isNull()).drop("reject_reason") \
        .coalesce(4).write.mode("overwrite").partitionBy("year", "month") \
        .parquet(f"s3a://{SILVER}/fhvhv/")
    df.filter(F.col("reject_reason").isNotNull()) \
        .coalesce(1).write.mode("overwrite").partitionBy("year", "month") \
        .parquet(f"s3a://{SILVER}/quarantine/")


def count_written(silver_path, bad_path):
    silver_rows = spark.read.parquet(silver_path).count()
    try:
        rejected_rows = spark.read.parquet(bad_path).count()
    except Exception:
        rejected_rows = 0  # tháng này không có dòng nào bị loại
    return silver_rows, rejected_rows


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
        raw = spark.read.parquet(f"s3a://{BRONZE}/fhvhv/year={year}/month={mm}/")
        bronze_rows = raw.count()

        # persist để 2 lần ghi bên dưới không phải bỏ trùng lại
        clean = standardize(raw).dropDuplicates().persist(StorageLevel.MEMORY_AND_DISK)

        df = add_metadata(check_rules(clean, year, month, zone_ids), period, year, mm, run_id)

        after_dedup, reason_count, flag_sum = count_violations(df)
        duplicate_rows = bronze_rows - after_dedup

        write_silver(df, bad_path)
        silver_rows, rejected_rows = count_written(silver_path, bad_path)

        # đối chiếu số dòng đã ghi với số dòng đã tính
        is_matched = (after_dedup == silver_rows + rejected_rows) and (rejected_rows == sum(reason_count.values()))
        print(f"  Bronze: {bronze_rows:,} | Trùng: {duplicate_rows:,} | Cách ly: {rejected_rows:,} | Silver: {silver_rows:,}")
        print(f"  Đối chiếu: {bronze_rows:,} = {silver_rows:,} + {rejected_rows:,} + {duplicate_rows:,} -> {'KHỚP' if is_matched else 'LỆCH'}")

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
    periods = periods_from_args(sys.argv[1:])

    run_id = datetime.now().strftime("%Y%m%d%H%M%S")
    zone_ids = read_zone_ids()
    print(f"Lượt chạy {run_id} | {len(periods)} tháng | {len(zone_ids)} mã khu vực")
    start_all = datetime.now()

    logs = []
    for p in periods:
        log = process_month(p, zone_ids, run_id)
        logs.append(log)
        # hết bộ nhớ thì các tháng sau cũng sẽ lỗi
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

    if any(l["status"] == "FAILED" for l in logs):
        sys.exit(1)
