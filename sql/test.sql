--- xem cấu trúc bảng fact
select column_name, data_type, numeric_precision, numeric_scale
from information_schema.columns
where table_schema = 'dw' and table_name = 'fact_trip'
order by ordinal_position;

-- Vì sao tiền ko dùng số thực
select 0.1::double PRECISION + 0.2::double PRECISION as so_thuc,
       0.1::numeric(10,2) + 0.2::numeric(10,2) as tong_so_thuc_chinh_xac;

-- NULL và trung bình
select count(*) as dem_dong, count(x) as dem_co_gia_tri, avg(x) as trung_binh
from(values(10), (null), (20)) as t(x)


select period, silver_rows, fact_rows, is_matched, status, finished_at-started_at as thoi_gian
from meta.dw_log
order by run_id

-- dem so dong tung thang trong bang fact
select pickup_date_key / 100 as thang, count(*) as so_dong
from dw.fact_trip
group by 1
order by 1;

select * from meta.silver_log id
order by 1

select * from dw.fact_trip

---------------------------------------------
-- ghi kết quả đối soát vào dw_log
with s as (
    select DISTINCT ON (period) period, silver_rows
    from meta.silver_log
    where status = 'success' and period like '2025-%'
    order by period, id desc
),
f as (
    select pickup_date_key / 100 as thang, count(*) as n
    from dw.fact_trip
    group by 1
)
insert into meta.dw_log (period, silver_rows, fact_rows, is_matched, status, message, finished_at)
select s.period, s.silver_rows, coalesce(f.n, 0),
       s.silver_rows = coalesce(f.n, 0),
       case when s.silver_rows = coalesce(f.n, 0) then 'SUCCESS' else 'FAILED' end,
       'đối soát sau khi nạp',
       now()

from s
left join f on f.thang = replace(s.period, '-', '')::int
order by s.period

select period, silver_rows, fact_rows, is_matched, status
from meta.dw_log
order by period


--- đếm tháng 1
select count(*) as so_dong
from dw.fact_trip
where pickup_date_key between 20250101 and 20250131;


-- Xem dung lượng
select pg_size_pretty(pg_total_relation_size('dw.fact_trip_2025_01')) as dung_luong_thang_1;


select period, stage, check_name, actual_value, threshold, passed, checked_at
from meta.dq_check_log
order by checked_at desc
limit 30;


--Kết quả các lần kiểm tra trong bảng meta.dq_check_log
SELECT period, stage, check_name, actual_value, threshold, passed, checked_at
FROM meta.dq_check_log
ORDER BY checked_at DESC
LIMIT 20;