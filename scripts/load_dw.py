import os
import shutil
import sys
from datetime import date, datetime, timedelta

import psycopg2
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from state import update_state, parse_period, periods_from_args
from dw_transform import FACT_COLS, holidays, to_fact

SILVER = os.getenv("SILVER_PATH", "s3a://silver/fhvhv")
TMP_DIR = os.getenv("DW_TMP_DIR", "/spark-tmp/dw")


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

def prepare_month(cur, year, mm):
    """Chuẩn bị kho cho 1 tháng mới: tạo partition fact và thêm các ngày vào dim_date.
    Chạy lại nhiều lần không sao (IF NOT EXISTS / ON CONFLICT DO NOTHING)."""
    month = int(mm)
    first = date(year, month, 1)
    nxt = date(year + (month == 12), month % 12 + 1, 1)
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS dw.fact_trip_{year}_{mm} PARTITION OF dw.fact_trip "
        f"FOR VALUES FROM ({first:%Y%m%d}) TO ({nxt:%Y%m%d})")

    hol = holidays(year)
    rows = []
    d = first
    while d < nxt:
        name = hol.get(d)
        rows.append((int(f"{d:%Y%m%d}"), d, d.isoweekday(), d.strftime("%A"), d.isoweekday() >= 6,
                     name is not None, name, d.isocalendar()[1], d.month, d.strftime("%B"),
                     (d.month - 1) // 3 + 1, d.year))
        d += timedelta(days=1)
    cur.executemany("INSERT INTO dw.dim_date VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON CONFLICT (date_key) DO NOTHING", rows)


def save_log(run_id, period, silver_rows, fact_rows, is_matched, status, message, started):
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO meta.dw_log (run_id, period, silver_rows, fact_rows, is_matched, status, message, started_at, finished_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (run_id, period, silver_rows, fact_rows, is_matched, status, message, started, datetime.now()),
    )
    conn.commit()
    cur.close()

def process_month(period, run_id):
    year, mm = parse_period(period)
    partition = f"dw.fact_trip_{year}_{mm}"
    out_dir = f"{TMP_DIR}/{year}_{mm}"
    started = datetime.now()
    print(f"\n=== Kỳ {period} ===")

    silver_rows = fact_rows = is_matched = None
    status, message = "FAILED", None
    try:
        if not silver_ok(period):
            raise Exception("Silver của tháng này chưa chạy thành công")

        # 1. Đọc Silver, đổi sang dạng fact
        silver = spark.read.parquet(f"{SILVER}/year={year}/month={mm}/")
        silver_rows = silver.count()
        print(f"  Đọc Silver: {silver_rows:,} dòng", flush=True)
        fact = to_fact(silver)

        # 2. Ghi ra CSV tam (khong header) de COPY vao PostgreSQL
        shutil.rmtree(out_dir, ignore_errors=True)
        fact.write.mode("overwrite").option("header", False).csv("file://" + out_dir)
        print(f"  Ghi CSV tạm xong: ({(datetime.now() - started).seconds} giây)", flush=True)

        # 3. Lam trong partition tháng này roi COPY vao, ca 2 trong 1 giao dich:
        cur = conn.cursor()
        prepare_month(cur, year, mm)       # tháng mới: tạo partition + dim_date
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
    # Vi du: load_dw.py 2026-01 (khong truyen thi nap moi ky co file trong data/raw)
    periods = periods_from_args(sys.argv[1:])

    run_id = datetime.now().strftime("%Y%m%d%H%M%S")
    print(f"Lượt nạp kho {run_id} | {len(periods)} tháng")
    status = []
    for p in periods:
        status.append(process_month(p, run_id))

    conn.close()
    spark.stop()
    if "FAILED" in status:
        sys.exit(1)