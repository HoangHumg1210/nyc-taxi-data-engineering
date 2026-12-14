-- Active: 1794462697409@@127.0.0.1@5433@nyc_taxi
-- Quản lý trạng thái dữ liệu theo tháng và kế thừa kết quả đã xử lý từ tuần 2-6
CREATE TABLE IF NOT EXISTS meta.period_state (
    period VARCHAR(7) PRIMARY KEY,
    source_sha256 VARCHAR(64), -- mã hash của file nguồn 
    bronze_rows BIGINT,
    silver_rows BIGINT,
    fact_rows BIGINT,
    bronze_status VARCHAR(10),
    silver_status VARCHAR(10),
    dw_status VARCHAR(10),
    last_run_id VARCHAR(50), -- mã định danh lần chạy gần nhất đươc ghi nhận
    reprocess_reason TEXT, -- lý do xử lý or xử lý lại
    updated_at TIMESTAMP DEFAULT NOW()
);



INSERT INTO meta.period_state (
                                period,
                                source_sha256,
                                bronze_rows, 
                                bronze_status,
                                silver_rows, 
                                silver_status, 
                                fact_rows, 
                                dw_status, 
                                last_run_id, 
                                reprocess_reason)


-- Bước 1: Lấy dữ liệu Bronze mới nhất
WITH bronze AS (
    SELECT DISTINCT ON (period)
        period,
        sha256,
        row_count
    FROM meta.ingestion_log
    WHERE status IN ('SUCCESS', 'SKIPPED')
    ORDER BY period, finished_at DESC
),

-- Bước 2: Lấy dữ liệu Silver mới nhất
silver AS (
    SELECT DISTINCT ON (period)
        period,
        silver_rows,
        status
    FROM meta.silver_log
    ORDER BY period, finished_at DESC
),

-- Bước 3: Lấy dữ liệu DW mới nhất
dw AS (
    SELECT DISTINCT ON (period)
        period,
        fact_rows,
        status,
        run_id
    FROM meta.dw_log
    ORDER BY period, finished_at DESC
)

-- Bước 4: Đưa dữ liệu vào bảng mới
INSERT INTO meta.period_state (
    period,
    source_sha256,
    bronze_rows,
    bronze_status,
    silver_rows,
    silver_status,
    fact_rows,
    dw_status,
    last_run_id,
    reprocess_reason
)

-- Bước 5: Ghép dữ liệu từ 3 bảng
SELECT
    bronze.period,
    bronze.sha256,
    bronze.row_count,
    'SUCCESS',
    silver.silver_rows,
    silver.status,
    dw.fact_rows,
    dw.status,
    dw.run_id,
    'Nạp dữ liệu từ tuần 2-6'
FROM bronze
LEFT JOIN silver USING (period)
LEFT JOIN dw USING (period)

-- Bước 6: Nếu đã tồn tại thì bỏ qua
ON CONFLICT (period) DO NOTHING;


UPDATE meta.period_state SET source_sha256 = 'hash_cu_gia_lap' WHERE period = '2025-05';

SELECT count(*) FROM dw.fact_trip_2025_05;          
SELECT * FROM meta.period_state WHERE period = '2025-05';