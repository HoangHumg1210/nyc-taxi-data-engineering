"""Các hàm dùng chung cho mọi script: hash file, đọc/ghi meta.period_state, xử lý mã kỳ."""
import hashlib
import re
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT / "data" / "raw"
PERIOD_RE = re.compile(r"^(\d{4})-(\d{2})$")


def parse_period(period):
    """'2026-01' -> (2026, '01'). Sai định dạng thì báo lỗi luôn, không đoán."""
    m = PERIOD_RE.match(period.strip())
    if not m or not 1 <= int(m.group(2)) <= 12:
        raise ValueError(f"Kỳ không hợp lệ: {period!r} (đúng dạng YYYY-MM, vd 2026-01)")
    return int(m.group(1)), m.group(2)


def local_periods():
    """Các kỳ đang có file nguồn trong data/raw, sắp theo thời gian."""
    found = []
    for f in RAW_DIR.glob("fhvhv_tripdata_*.parquet"):
        p = f.stem.replace("fhvhv_tripdata_", "")
        if PERIOD_RE.match(p):
            found.append(p)
    return sorted(found)


def periods_from_args(args):
    """Tham số dòng lệnh -> danh sách kỳ. Không truyền gì thì lấy mọi kỳ có file trong data/raw."""
    periods = list(args) or local_periods()
    for p in periods:
        parse_period(p)
    return periods


def get_sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        while True:
            chunk = f.read(1024*1024)
            if not chunk:
                break

            h.update(chunk)
    return h.hexdigest()

# Ghi trạng thái: chưa có dòng thì thêm, có rồi thì cập nhật
def update_state(conn, period, **cols):
    cols['updated_at'] = datetime.now()

    names = list(cols)
    sql = (f"INSERT INTO meta.period_state (period, {', '.join(names)}) "
           f"VALUES (%s, {', '.join(['%s'] * len(names))}) "
           f"ON CONFLICT (period) DO UPDATE SET "
           + ", ".join(f"{c} = EXCLUDED.{c}" for c in names))
    cur = conn.cursor()
    cur.execute(sql, [period] + [cols[c] for c in names])
    conn.commit()
    cur.close()

# Đọc trạng thái
def get_state(conn, period):
    cur = conn.cursor()
    cur.execute("SELECT source_sha256, bronze_status, silver_status, dw_status FROM meta.period_state WHERE period = %s", (period,))
    row = cur.fetchone()
    cur.close()
    return row
