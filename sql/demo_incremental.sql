-- Các truy vấn dùng khi demo cơ chế cập nhật tăng dần (xem docs/HE_THONG.md, mục 6)

-- 1. Trạng thái từng kỳ ở 3 tầng: kỳ nào đã nạp, bao nhiêu dòng, vì sao xử lý lần gần nhất
select period, bronze_status, silver_status, dw_status,
       bronze_rows, silver_rows, fact_rows,
       left(source_sha256, 12) as sha256, reprocess_reason, updated_at
from meta.period_state
order by period;

-- 2. Kho có những partition tháng nào (tháng mới được load_dw.py tạo tự động)
select c.relname as partition, pg_size_pretty(pg_total_relation_size(c.oid)) as dung_luong
from pg_inherits i
join pg_class c on c.oid = i.inhrelid
where i.inhparent = 'dw.fact_trip'::regclass
order by 1;

-- 3. Số dòng fact theo tháng (phải bằng fact_rows trong period_state)
select pickup_date_key / 100 as thang, count(*) as so_dong
from dw.fact_trip
group by 1
order by 1;

-- 4. Lịch sử nạp Bronze: SUCCESS = nạp mới, SKIPPED = file không đổi, FAILED = file lỗi
select period, status, left(sha256, 12) as sha256, row_count, message, finished_at
from meta.ingestion_log
order by finished_at desc
limit 20;

-- 5. Kết quả kiểm tra chất lượng của lần chạy gần nhất mỗi kỳ
select period, stage,
       count(*) filter (where passed) as dat,
       count(*) as tong,
       max(checked_at) as luc
from meta.dq_check_log
group by period, stage
order by period, stage;

-- 6. Thời gian chạy từng tầng theo kỳ (so sánh nạp 1 tháng với nạp lại toàn bộ)
select s.period,
       s.finished_at - s.started_at as thoi_gian_silver,
       d.finished_at - d.started_at as thoi_gian_dw
from (select distinct on (period) * from meta.silver_log where status = 'SUCCESS'
      order by period, finished_at desc) s
left join (select distinct on (period) * from meta.dw_log where status = 'SUCCESS'
           order by period, finished_at desc) d using (period)
order by s.period;

-- ===== Kịch bản C: giả lập TLC công bố lại file của 1 tháng =====
-- Đổi hash đã lưu thành giá trị giả -> lần chạy sau check_changes thấy "File nguồn thay đổi"
-- và xử lý lại đúng tháng đó. Chạy xong, kiểm tra lại truy vấn 1.
-- update meta.period_state set source_sha256 = 'hash_cu_gia_lap' where period = '2025-05';
