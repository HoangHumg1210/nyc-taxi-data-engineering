import calendar
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from connections import connect_postgres

KEEP_MIN_PCT = 99.0  # thực tế 99,99%
# giới hạn kiểm soát 3σ của biểu đồ Shewhart (Montgomery 2019)
VOLUME_SIGMA = 3
VOLUME_MIN_MONTHS = 3  # ít tháng quá thì độ lệch chuẩn không có nghĩa
REJECT_MAX_PCT = 0.5  # thực tế cao nhất 0,014%
FLAG_MAX_PCT = {"F02": 2.0, "F06": 1.5, "F11": 6.0}  # F02 thực tế tối đa 1,31%, F11 tối đa 4,89%
FLAG_DEFAULT_MAX_PCT = 1.0

conn = connect_postgres()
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

results = []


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

    check("Trạng thái Silver", status, "SUCCESS", status == "SUCCESS")
    check("Đối chiếu Bronze = Silver + cách ly + trùng", matched, "true", bool(matched))
    if not silver:
        check("Số dòng Silver", silver, "> 0", False)
        return

    keep = round(100 * silver / bronze, 3)
    check("Tỷ lệ giữ lại (%)", keep, f">= {KEEP_MIN_PCT}", keep >= KEEP_MIN_PCT)

    # số dòng lệch nhiều so với các tháng khác thì có thể file nguồn bị thiếu
    cur.execute("""
        select count(*), avg(silver_rows), stddev_samp(silver_rows) from (
            select distinct on (period) period, silver_rows from meta.silver_log
            where status = 'SUCCESS' and period <> %s
            order by period, finished_at desc
        ) t""", (period,))
    n, avg, sd = cur.fetchone()
    if n >= VOLUME_MIN_MONTHS and sd:
        avg, sd = float(avg), float(sd)
        diff_pct = round((silver - avg) / avg * 100, 2)
        limit_pct = round(VOLUME_SIGMA * sd / avg * 100, 2)
        check(f"Lệch so với trung bình {n} tháng khác (%)", diff_pct,
              f"±{limit_pct} ({VOLUME_SIGMA}σ)", abs(diff_pct) <= limit_pct)
    else:
        print(f"  [BỎ QUA] Kiểm tra số dòng 3σ: mới có {n} tháng khác, cần >= {VOLUME_MIN_MONTHS}")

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

    cur.execute(f"""
        select count(*),
               count(distinct pickup_date_key),
               count(*) filter (where base_passenger_fare < 0 or driver_pay < 0),
               count(*) filter (where trip_time_sec <= 0)
        from {partition}""")
    rows, days, neg_money, bad_time = cur.fetchone()

    row = latest_silver_log(period)
    silver = row[1] if row else None
    days_in_month = calendar.monthrange(year, month)[1]

    check("Số dòng fact = số dòng Silver", rows, f"= {silver}", rows == silver)
    check("Số ngày có dữ liệu", days, f"= {days_in_month}", days == days_in_month)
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
        sys.exit(1)
