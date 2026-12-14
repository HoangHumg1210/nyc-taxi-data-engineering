import os
import sys
from datetime import datetime
from pathlib import Path

import boto3
import psycopg2
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from state import update_state, get_sha256, parse_period, periods_from_args

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data" / "raw"
load_dotenv(ROOT / ".env")

BUCKET = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
EXPECTED_COLUMNS = ["hvfhs_license_num", "dispatching_base_num", "originating_base_num", "request_datetime", "on_scene_datetime", "pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID", "trip_miles", "trip_time", "base_passenger_fare", "tolls", "bcf", "sales_tax", "congestion_surcharge", "airport_fee", "tips", "driver_pay", "shared_request_flag", "shared_match_flag", "access_a_ride_flag", "wav_request_flag", "wav_match_flag", "cbd_congestion_fee"]

# Ket noi MinIO
endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
if not endpoint.startswith("http"):
    endpoint = "http://" + endpoint
s3 = boto3.client(
    "s3",
    endpoint_url=endpoint,
    aws_access_key_id=os.getenv("MINIO_ROOT_USER"),
    aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD")
)
# Ket noi PostgreSQL
conn = psycopg2.connect(host=os.getenv("POSTGRES_HOST", "localhost"), port=os.getenv("POSTGRES_PORT", "5433"), dbname=os.getenv("POSTGRES_DB"), user=os.getenv("POSTGRES_USER"), password=os.getenv("POSTGRES_PASSWORD"))


def check_file(path, period):
    if not path.exists():
        return False, "Không tìm thấy file"
    if path.stat().st_size == 0:
        return False, "File rỗng"
    try:
        pf = pq.ParquetFile(path)
    except Exception:
        return False, "File không đúng định dạng Parquet"

    columns = pf.schema_arrow.names
    missing = [c for c in EXPECTED_COLUMNS if c not in columns]
    if missing:
        return False, "Thiếu cột: " + ", ".join(missing)

    if pf.metadata.num_rows == 0:
        return False, "File không có bản ghi"

    # chi doc cot pickup_datetime de kiem tra thang
    year, month = parse_period(period)
    pickup = pq.read_table(path, columns=["pickup_datetime"]).to_pandas()
    pickup_time = pickup["pickup_datetime"]
    wrong_month = ((pickup_time.dt.year != int(year)) | (pickup_time.dt.month != int(month))).sum()
    if wrong_month > 0:
        print(f"  Cảnh báo: {wrong_month} bản ghi có thời gian đón ngoài tháng {period}")

    return True, "Hợp lệ"


def create_bucket():
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BUCKET)
        print(f"Đã tạo bucket {BUCKET}")


def get_old_sha256(key):
    try:
        obj = s3.head_object(Bucket=BUCKET, Key=key)
        return obj["Metadata"].get("sha256")
    except ClientError:
        return None


def write_log(period, file_name, key, size, sha, rows, status, message, started_at):
    cur = conn.cursor()
    sql = "INSERT INTO meta.ingestion_log (run_id, dataset, period, file_name, object_key, file_size_bytes, sha256, row_count, column_count, status, message, started_at, finished_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
    cur.execute(sql, (RUN_ID, "fhvhv", period, file_name, key, size, sha, rows, len(EXPECTED_COLUMNS), status, message, started_at, datetime.now()))
    conn.commit()
    cur.close()


def ingest(period, path=None):
    started_at = datetime.now()
    year, month = parse_period(period)
    file_name = f"fhvhv_tripdata_{period}.parquet"
    if path is None:
        path = DATA_DIR / file_name
    key = f"fhvhv/year={year}/month={month}/{file_name}"

    print(f"\nĐang xử lý: {period} ({path.name})")

    ok, message = check_file(path, period)
    if not ok:
        print(f"  FAILED: {message}")
        write_log(period, path.name, None, None, None, None, "FAILED", message, started_at)
        update_state(conn, period, bronze_status="FAILED", last_run_id=RUN_ID)
        return "FAILED"

    size = path.stat().st_size
    rows = pq.ParquetFile(path).metadata.num_rows
    print(f"  Hợp lệ: {rows:,} bản ghi, {size / 1024 / 1024:.2f} MB")

    sha = get_sha256(path)
    old_sha = get_old_sha256(key)
    if old_sha == sha:
        message = "File đã có trên Bronze, không nạp lại"
        print(f"  SKIPPED: {message}")
        write_log(period, path.name, key, size, sha, rows, "SKIPPED", message, started_at)
        update_state(conn, period, source_sha256=sha, bronze_rows=rows,
                     bronze_status="SUCCESS", last_run_id=RUN_ID)
        return "SKIPPED"

    # file da co tren Bronze nhung ma bam khac -> TLC cong bo lai -> nap lai
    message = None
    if old_sha is not None:
        message = "File thay đổi, nạp lại"

    s3.upload_file(str(path), BUCKET, key, ExtraArgs={"Metadata": {"sha256": sha, "row_count": str(rows)}})
    print(f"  SUCCESS: đã tải lên {BUCKET}/{key}")
    write_log(period, path.name, key, size, sha, rows, "SUCCESS", message, started_at)
    update_state(conn, period, source_sha256=sha, bronze_rows=rows, bronze_status="SUCCESS",
                 silver_status="PENDING", dw_status="PENDING", last_run_id=RUN_ID)
    return "SUCCESS"

def upload_reference(file_name):
    path = DATA_DIR / file_name
    key = f"reference/{file_name}"
    sha = get_sha256(path)
    if get_old_sha256(key) == sha:
        print(f"{file_name} đã có trên Bronze")
        return
    s3.upload_file(str(path), BUCKET, key, ExtraArgs={"Metadata": {"sha256": sha}})
    print(f"Đã tải lên {BUCKET}/{key}")


RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S")
print(f"Lượt chạy: {RUN_ID}")
start = datetime.now()

create_bucket()
upload_reference("taxi_zone_lookup.csv")
upload_reference("taxi_zones.zip")

# Cách gọi:
#   ingest_bronze.py 2026-01                 -> nạp 1 kỳ
#   ingest_bronze.py 2026-01 duong/dan.parquet -> nạp 1 kỳ từ file khác (dùng để thử file lỗi)
#   ingest_bronze.py                         -> nạp mọi kỳ đang có file trong data/raw
statuses = []
if len(sys.argv) == 3 and sys.argv[2].endswith(".parquet"):
    statuses.append(ingest(sys.argv[1], Path(sys.argv[2])))
else:
    for p in periods_from_args(sys.argv[1:]):
        statuses.append(ingest(p))

conn.close()
print(f"\nHoàn thành! Thời gian chạy: {(datetime.now() - start).total_seconds():.1f} giây")

# Báo cho Airflow biết là có lỗi
if "FAILED" in statuses:
    sys.exit(1)

