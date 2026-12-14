import calendar
import os
import sys
from datetime import datetime

import psycopg2

KEEP_MIN_PCT = 99.0           # Silver phải giữ lại >= 99% so dong Bronze (thực tế 99,99%)
VOLUME_DIFF_MAX_PCT = 20.0    # số dòng lệch tối đa 20% so với trung bình các tháng khác
REJECT_MAX_PCT = 0.5          # R01-R06: tối đa 0,5% (thực tế cao nhất 0,014%)
FLAG_MAX_PCT = {"F02": 2.0, "F06":1.5, "F11": 6.0}   # F02 thuc te toi da 1,31%, F11 toi da 4,89%
FLAG_DEFAULT_MAX_PCT = 1.0    # cac co con lai thuc te deu < 1%

conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
)
cur = conn.cursor()

cur.execute("""
    create table if not exists meta.dq_check_log (
        id serial primary key,
        run_id varchar(100),
        period varchar(7),
        stage varchar(20),          -- silver / warehouse
        check_name varchar(100),
        actual_value text,
        threshold varchar(50),
        passed boolean,
        checked_at timestamp default now()
    )
""")
conn.commit()

results = []  # mỗi phần tử: (tên kiểm tra, giá trị thực tế, ngưỡng, đạt?)


def check(name, actual, threshold, passed):
    results.append((name, actual, threshold, passed))
    print(f"  [{'ĐẠT' if passed else 'KHÔNG ĐẠT'}] {name}: {actual} (ngưỡng {threshold})")


def latest_silver_log(period):
    cur.execute(
        "select bronze_rows, silver_rows, is_matched, status from meta.silver_log "
        "where period = %s order by finished_at desc limit 1", (period,))
    return cur.fetchone()


def check_silver(period):
    row = latest_silver_log(period)
    if row is None:
        check("Có log Silver", "không có", "phải có", False)
        return
    bronze, silver, matched, status = row

    # 1. Silver đã chạy thành công va đối chiếu khớp
    check("Trạng thái Silver", status, "SUCCESS", status == "SUCCESS")
    check("Đối chiếu Bronze = Silver + cách ly + trùng", matched, "true", bool(matched))
    if not silver:
        check("Số dòng Silver", silver, "> 0", False)
        return

    # 2. Tỷ lệ giữ lại: lọai bỏ quá nhiều -> dữ liệu nguồn lỗi
    keep = round(100 * silver / bronze, 3)
    check("Tỷ lệ giữ lại (%)", keep, f">= {KEEP_MIN_PCT}", keep >= KEEP_MIN_PCT)

    # 3. Số dòng so với trung bình các tháng khác: bắt lỗi file thiếu dữ liệu
    cur.execute("""
        select avg(silver_rows) from (
            select distinct on (period) period, silver_rows from meta.silver_log
            where status = 'SUCCESS' and period <> %s
            order by period, finished_at desc
        ) t""", (period,))
    avg = cur.fetchone()[0]
    if avg:
        diff = round(abs(silver - float(avg)) / float(avg) * 100, 2)
        check("Lệch so với trung bình các tháng (%)", diff,
              f"<= {VOLUME_DIFF_MAX_PCT}", diff <= VOLUME_DIFF_MAX_PCT)

    # 4. Tỷ lệ vi phạm từng quy tắc (lấy từ meta.dq_result do clean_silver ghi)
    cur.execute("select rule_id, 100 - pass_rate from meta.dq_result "
                "where period = %s order by rule_id", (period,))
    rules = cur.fetchall()
    if not rules:
        check("Có kết quả quy tắc", "không có", "phải có", False)
    for rule_id, fail_pct in rules:
        if fail_pct is None:
            continue
        if rule_id.startswith("R"):
            limit = REJECT_MAX_PCT
        else:
            limit = FLAG_MAX_PCT.get(rule_id, FLAG_DEFAULT_MAX_PCT)
        check(f"{rule_id} vi phạm (%)", float(fail_pct), f"<= {limit}", float(fail_pct) <= limit)


def check_warehouse(period):
    year, month = map(int, period.split("-"))
    partition = f"dw.fact_trip_{year}_{month:02d}"

    # Quét bảng fact 1 lần, đếm tất cả cùng lúc
    cur.execute(f"""
        select count(*),
               count(distinct pickup_date_key),
               count(*) filter (where base_passenger_fare < 0 or driver_pay < 0),
               count(*) filter (where trip_time_sec <= 0)
        from {partition}""")
    rows, days, neg_money, bad_time = cur.fetchone()

    row = latest_silver_log(period)
    silver = row[1] if row else None
    so_ngay = calendar.monthrange(year, month)[1]

    check("Số dòng fact = số dòng Silver", rows, f"= {silver}", rows == silver)
    check("Số ngày có dữ liệu", days, f"= {so_ngay}", days == so_ngay)
    check("Số dòng tiền âm", neg_money, "= 0", neg_money == 0)
    check("Số dòng thời lượng <= 0", bad_time, "= 0", bad_time == 0)


def save_log(run_id, period, stage):
    for name, actual, threshold, passed in results:
        cur.execute(
            "insert into meta.dq_check_log (run_id, period, stage, check_name, actual_value, threshold, passed) "
            "values (%s, %s, %s, %s, %s, %s, %s)",
            (run_id, period, stage, name, str(actual), threshold, passed))
    conn.commit()


if __name__ == "__main__":
    stage, period = sys.argv[1], sys.argv[2]
    run_id = sys.argv[3] if len(sys.argv) > 3 else datetime.now().strftime("%Y%m%d%H%M%S")
    print(f"Kiểm tra chất lượng [{stage}] kỳ {period}")

    if stage == "silver":
        check_silver(period)
    elif stage == "warehouse":
        check_warehouse(period)
    else:
        sys.exit("stage phải là silver hoặc warehouse")

    save_log(run_id, period, stage)
    failed = [r for r in results if not r[3]]
    print(f"\nKết quả: {len(results) - len(failed)}/{len(results)} kiểm tra đạt")
    conn.close()

    if failed:
        sys.exit(1)    # báo lỗi cho Airflow -> dừng pipeline