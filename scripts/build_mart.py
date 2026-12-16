"""Tầng mart: tổng hợp bảng fact của 1 tháng thành dw.agg_trip_daily (ngày x hãng x khu vực đón).

Bảng fact khoảng 20 triệu dòng/tháng; bảng tổng hợp chỉ khoảng 30 nghìn dòng/tháng nên dashboard
và các báo cáo đọc rất nhanh. Cập nhật tăng dần như các tầng khác: chạy lại tháng nào thì
xoá phần của tháng đó rồi tính lại, trong cùng 1 giao dịch.

Ví dụ: build_mart.py 2026-01   (không truyền thì làm mọi tháng đã có partition trong kho)
"""
import os
import sys
from datetime import date, datetime

import psycopg2

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from state import parse_period, periods_from_args

CREATE_SQL = """
create table if not exists dw.agg_trip_daily (
    pickup_date_key int not null references dw.dim_date (date_key),
    company_key smallint not null references dw.dim_company (company_key),
    pu_zone_key smallint not null references dw.dim_zone (zone_key),
    trips bigint not null,
    flagged_trips bigint not null,           -- chuyến có ít nhất 1 cờ F01-F11
    trip_miles numeric(14,2),
    trip_time_sec bigint,
    base_passenger_fare numeric(14,2),
    total_passenger_amount numeric(14,2),    -- tổng khách trả (cước + phí + thuế + tip)
    driver_pay numeric(14,2),
    tips numeric(14,2),
    wait_time_sec_sum bigint,                -- để tính thời gian chờ trung bình = sum / count
    wait_time_count bigint,
    cbd_trips bigint,                        -- chuyến có phí vào vùng CBD
    cbd_congestion_fee numeric(14,2),
    congestion_surcharge numeric(14,2),
    primary key (pickup_date_key, company_key, pu_zone_key)
)
"""

REFRESH_SQL = """
insert into dw.agg_trip_daily
select pickup_date_key, company_key, pu_zone_key,
       count(*),
       count(*) filter (where dq_flag_key <> 0),
       sum(trip_miles),
       sum(trip_time_sec),
       sum(base_passenger_fare),
       sum(base_passenger_fare + tolls + bcf + sales_tax + congestion_surcharge
           + airport_fee + cbd_congestion_fee + tips),
       sum(driver_pay),
       sum(tips),
       sum(wait_time_sec),
       count(wait_time_sec),
       count(*) filter (where cbd_congestion_fee > 0),
       sum(cbd_congestion_fee),
       sum(congestion_surcharge)
from {partition}
group by pickup_date_key, company_key, pu_zone_key
"""


def connect():
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST"), port=os.getenv("POSTGRES_PORT"),
                            dbname=os.getenv("POSTGRES_DB"), user=os.getenv("POSTGRES_USER"),
                            password=os.getenv("POSTGRES_PASSWORD"))


def dw_periods(cur):
    """Các tháng đang có partition trong bảng fact."""
    cur.execute("""select c.relname from pg_inherits i join pg_class c on c.oid = i.inhrelid
                   where i.inhparent = 'dw.fact_trip'::regclass order by 1""")
    # fact_trip_2026_01 -> 2026-01
    return [f"{n[10:14]}-{n[15:17]}" for (n,) in cur.fetchall()]


def refresh(conn, period):
    year, mm = parse_period(period)
    partition = f"dw.fact_trip_{year}_{mm}"
    first = int(f"{year}{mm}01")
    nxt = date(year + (mm == "12"), int(mm) % 12 + 1, 1)
    started = datetime.now()

    cur = conn.cursor()
    cur.execute("select to_regclass(%s)", (partition,))
    if cur.fetchone()[0] is None:
        raise RuntimeError(f"Kho chưa có {partition}, chạy load_dw.py {period} trước")

    cur.execute("delete from dw.agg_trip_daily where pickup_date_key >= %s and pickup_date_key < %s",
                (first, int(f"{nxt:%Y%m%d}")))
    cur.execute(REFRESH_SQL.format(partition=partition))
    rows = cur.rowcount
    cur.execute("select coalesce(sum(trips), 0) from dw.agg_trip_daily "
                "where pickup_date_key >= %s and pickup_date_key < %s", (first, int(f"{nxt:%Y%m%d}")))
    trips = cur.fetchone()[0]
    cur.execute(f"select count(*) from {partition}")
    fact_rows = cur.fetchone()[0]
    if trips != fact_rows:
        conn.rollback()
        raise RuntimeError(f"Tổng chuyến trong mart ({trips:,}) khác số dòng fact ({fact_rows:,})")
    conn.commit()
    cur.close()
    print(f"  {period}: {rows:,} dòng tổng hợp từ {fact_rows:,} chuyến "
          f"({(datetime.now() - started).seconds} giây)")


if __name__ == "__main__":
    conn = connect()
    cur = conn.cursor()
    cur.execute(CREATE_SQL)
    conn.commit()
    periods = periods_from_args(sys.argv[1:]) if sys.argv[1:] else dw_periods(cur)
    cur.close()

    print(f"Cập nhật mart cho {len(periods)} tháng")
    failed = False
    for p in periods:
        try:
            refresh(conn, p)
        except Exception as e:
            conn.rollback()
            failed = True
            print(f"  {p}: LỖI - {e}")
    conn.close()
    if failed:
        sys.exit(1)
