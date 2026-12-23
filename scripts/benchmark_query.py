import os
import sys
import time
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from connections import connect_postgres

CREATE_SQL = """
create table if not exists meta.query_benchmark (
    id serial primary key,
    run_id varchar(50),
    query_id varchar(5),
    query_name varchar(100),
    fact_ms numeric(12,1),
    mart_ms numeric(12,1),
    is_same boolean,             -- hai bảng có cho cùng kết quả không
    measured_at timestamp default now()
)
"""

# (mã, tên, truy vấn trên bảng fact, truy vấn trên bảng tổng hợp)
QUERIES = [
    ("T1", "Số chuyến và tiền cước theo tháng, hãng",
     """select d.year, d.month, c.company_name, count(*), sum(f.base_passenger_fare)
        from dw.fact_trip f
        join dw.dim_date d on d.date_key = f.pickup_date_key
        join dw.dim_company c on c.company_key = f.company_key
        group by d.year, d.month, c.company_name
        order by d.year, d.month, c.company_name""",
     """select d.year, d.month, c.company_name, sum(a.trips), sum(a.base_passenger_fare)
        from dw.agg_trip_daily a
        join dw.dim_date d on d.date_key = a.pickup_date_key
        join dw.dim_company c on c.company_key = a.company_key
        group by d.year, d.month, c.company_name
        order by d.year, d.month, c.company_name"""),

    ("T2", "Số chuyến theo quận đón",
     """select z.borough, count(*)
        from dw.fact_trip f
        join dw.dim_zone z on z.zone_key = f.pu_zone_key
        group by z.borough
        order by z.borough""",
     """select z.borough, sum(a.trips)
        from dw.agg_trip_daily a
        join dw.dim_zone z on z.zone_key = a.pu_zone_key
        group by z.borough
        order by z.borough"""),

    # bảng tổng hợp lưu tổng và số chuyến nên trung bình = tổng / số chuyến
    ("T3", "Thời gian chờ xe theo quận, tháng",
     """select d.year, d.month, z.borough,
               round(avg(f.wait_time_sec) / 60.0, 2), count(f.wait_time_sec)
        from dw.fact_trip f
        join dw.dim_date d on d.date_key = f.pickup_date_key
        join dw.dim_zone z on z.zone_key = f.pu_zone_key
        group by d.year, d.month, z.borough
        order by d.year, d.month, z.borough""",
     """select d.year, d.month, z.borough,
               round(sum(a.wait_time_sec_sum) / nullif(sum(a.wait_time_count), 0) / 60.0, 2),
               sum(a.wait_time_count)
        from dw.agg_trip_daily a
        join dw.dim_date d on d.date_key = a.pickup_date_key
        join dw.dim_zone z on z.zone_key = a.pu_zone_key
        group by d.year, d.month, z.borough
        order by d.year, d.month, z.borough"""),

    ("T4", "Tiền tài xế nhận theo tháng, hãng",
     """select d.year, d.month, c.company_name, sum(f.driver_pay), sum(f.tips)
        from dw.fact_trip f
        join dw.dim_date d on d.date_key = f.pickup_date_key
        join dw.dim_company c on c.company_key = f.company_key
        group by d.year, d.month, c.company_name
        order by d.year, d.month, c.company_name""",
     """select d.year, d.month, c.company_name, sum(a.driver_pay), sum(a.tips)
        from dw.agg_trip_daily a
        join dw.dim_date d on d.date_key = a.pickup_date_key
        join dw.dim_company c on c.company_key = a.company_key
        group by d.year, d.month, c.company_name
        order by d.year, d.month, c.company_name"""),

    ("T5", "Số chuyến vào CBD và tiền phí theo tháng",
     """select d.year, d.month, count(*) filter (where f.cbd_congestion_fee > 0),
               sum(f.cbd_congestion_fee), sum(f.congestion_surcharge)
        from dw.fact_trip f
        join dw.dim_date d on d.date_key = f.pickup_date_key
        group by d.year, d.month
        order by d.year, d.month""",
     """select d.year, d.month, sum(a.cbd_trips),
               sum(a.cbd_congestion_fee), sum(a.congestion_surcharge)
        from dw.agg_trip_daily a
        join dw.dim_date d on d.date_key = a.pickup_date_key
        group by d.year, d.month
        order by d.year, d.month"""),
]


def run_query(cur, sql):
    start = time.perf_counter()
    cur.execute(sql)
    rows = cur.fetchall()
    return rows, (time.perf_counter() - start) * 1000


if __name__ == "__main__":
    conn = connect_postgres()
    cur = conn.cursor()
    cur.execute(CREATE_SQL)
    conn.commit()

    run_id = datetime.now().strftime("%Y%m%d%H%M%S")
    print(f"Đo 5 truy vấn, lượt {run_id} (bảng fact mất khoảng 1 phút mỗi câu)")
    all_same = True
    for query_id, name, fact_sql, mart_sql in QUERIES:
        fact_rows, fact_ms = run_query(cur, fact_sql)
        mart_rows, mart_ms = run_query(cur, mart_sql)
        same = fact_rows == mart_rows
        all_same = all_same and same
        cur.execute(
            "insert into meta.query_benchmark (run_id, query_id, query_name, fact_ms, mart_ms, is_same) "
            "values (%s, %s, %s, %s, %s, %s)",
            (run_id, query_id, name, round(fact_ms, 1), round(mart_ms, 1), same))
        conn.commit()
        print(f"  {query_id} {name}: fact {fact_ms / 1000:.1f} giây | tổng hợp {mart_ms:.0f} ms | "
              f"nhanh hơn {fact_ms / mart_ms:,.0f} lần | kết quả {'GIỐNG' if same else 'KHÁC'}", flush=True)

    conn.close()
    if not all_same:
        sys.exit(1)
