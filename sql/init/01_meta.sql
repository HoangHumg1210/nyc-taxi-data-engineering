-- Chạy tự động 1 lần khi container nyc-postgres khởi tạo volume trống
-- (Postgres chạy lần lượt các file trong /docker-entrypoint-initdb.d theo thứ tự tên).
-- Thứ tự: 01_meta -> 02_silver_meta -> 03_dw -> 04_dims

create schema if not exists meta;   -- log, trạng thái, kết quả kiểm tra chất lượng
create schema if not exists dw;     -- kho dữ liệu (star schema)

-- Log mỗi lần nạp 1 file vào Bronze (ingest_bronze.py)
create table if not exists meta.ingestion_log (
    id serial primary key,
    run_id varchar(50),
    dataset varchar(20),             -- fhvhv
    period varchar(7),               -- vd 2026-01
    file_name varchar(100),
    object_key varchar(200),         -- đường dẫn trên MinIO, vd fhvhv/year=2026/month=01/...
    file_size_bytes bigint,
    sha256 varchar(64),
    row_count bigint,
    column_count int,
    status varchar(10),              -- SUCCESS / SKIPPED / FAILED
    message text,
    started_at timestamp,
    finished_at timestamp
);

-- Trạng thái hiện tại của từng kỳ ở cả 3 tầng: đây là "bộ nhớ" của cơ chế cập nhật tăng dần.
-- check_changes.py đọc bảng này để quyết định có xử lý kỳ đó hay bỏ qua.
create table if not exists meta.period_state (
    period varchar(7) primary key,
    source_sha256 varchar(64),       -- hash file nguồn lần nạp gần nhất
    bronze_rows bigint,
    silver_rows bigint,
    fact_rows bigint,
    bronze_status varchar(10),       -- SUCCESS / FAILED
    silver_status varchar(10),       -- SUCCESS / FAILED / PENDING
    dw_status varchar(10),           -- SUCCESS / FAILED / PENDING
    last_run_id varchar(50),
    reprocess_reason text,           -- lý do lần xử lý gần nhất
    updated_at timestamp default now()
);

-- Kết quả 2 cổng kiểm tra chất lượng (quality_check.py)
create table if not exists meta.dq_check_log (
    id serial primary key,
    run_id varchar(100),
    period varchar(7),
    stage varchar(20),               -- silver / warehouse
    check_name varchar(100),
    actual_value text,
    threshold varchar(50),
    passed boolean,
    checked_at timestamp default now()
);

-- Thời gian truy vấn trên bảng fact và bảng tổng hợp (benchmark_query.py)
create table if not exists meta.query_benchmark (
    id serial primary key,
    run_id varchar(50),
    query_id varchar(5),
    query_name varchar(100),
    fact_ms numeric(12,1),
    mart_ms numeric(12,1),
    is_same boolean,                 -- hai bảng có cho cùng kết quả không
    measured_at timestamp default now()
);
