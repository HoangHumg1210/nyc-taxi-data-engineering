# Hệ thống thu thập, xử lý và cập nhật tăng dần dữ liệu chuyến đi taxi New York

Đồ án Data Engineering xây dựng pipeline cho dữ liệu chuyến đi xe công nghệ (High Volume For-Hire Vehicle: Uber, Lyft...) của NYC TLC theo kiến trúc Data Lake/Data Warehouse. Mỗi tháng TLC công bố một file Parquet khoảng 20 triệu chuyến. Hệ thống tự tải file mới, đưa qua 3 tầng Bronze → Silver → Gold và chỉ xử lý những tháng mới hoặc có thay đổi.

## Kiến trúc

```
NYC TLC ──► data/raw ──► BRONZE (MinIO) ──► SILVER (MinIO) ──► GOLD / DW (PostgreSQL)
           download      ingest_bronze      clean_silver        load_dw
                         kiểm tra file,     làm sạch Spark,     star schema,
                         sha256             cách ly, gắn cờ     partition theo tháng
                                             └─ dq_silver ─┘     └─ dq_warehouse
                                                                        └─► build_mart ─► Dashboard
                Airflow điều phối, mỗi lần chạy = 1 tháng; meta.period_state nhớ trạng thái
```

| Thành phần                | Công nghệ                            | Container                       |
| ------------------------- | ------------------------------------ | ------------------------------- |
| Điều phối                 | Apache Airflow 2.10 (LocalExecutor)  | `nyc-airflow`, `nyc-airflow-db` |
| Xử lý                     | Apache Spark 3.5 (local[4]) + Python | `nyc-spark`                     |
| Data Lake                 | MinIO (S3)                           | `nyc-minio`                     |
| Data Warehouse + metadata | PostgreSQL 17                        | `nyc-postgres`                  |
| Dashboard                 | Streamlit + Altair                   | `nyc-dashboard`                 |

## Cấu trúc thư mục

```
dags/nyc_taxi_pipeline.py   DAG Airflow, 9 task cho mỗi tháng
scripts/
  download_data.py          tải file Parquet từ TLC về data/raw
  check_changes.py          so sha256 với meta.period_state, quyết định chạy hay bỏ qua
  ingest_bronze.py          kiểm tra file, đưa lên MinIO bronze/
  clean_silver.py           Spark: chuẩn hoá, bỏ trùng, áp quy tắc, ghi Silver + quarantine
  rules.py                  quy tắc R01–R06 (loại) và F01–F11 (gắn cờ)
  quality_check.py          cổng chất lượng cho tầng silver và warehouse
  load_dw.py                Spark → CSV → COPY vào partition tháng của bảng fact
  dw_transform.py           Silver → dòng fact (mã hoá bit), lịch nghỉ lễ cho dim_date
  build_mart.py             tổng hợp fact theo ngày × hãng × khu vực vào dw.agg_trip_daily
  state.py                  hàm dùng chung (mã kỳ, sha256, ghi period_state)
sql/
  init/01..04_*.sql         tạo schema meta, dw, các bảng dim (Postgres tự chạy khi khởi tạo)
  query_dw.sql              5 truy vấn phân tích Q1–Q5
  demo_incremental.sql      truy vấn theo dõi khi demo cập nhật tăng dần
  migrate_period_state.sql  chỉ dùng 1 lần cho database cũ trước tuần 7
dashboard/app.py            dashboard Streamlit (http://localhost:8501)
tests/                      43 unit test cho quy tắc làm sạch và biến đổi sang fact
notebooks/eda.ipynb         khám phá dữ liệu
docs/                       sơ đồ và tài liệu hệ thống
```

## Chạy từ đầu

Cần Docker Desktop với ít nhất khoảng 8 GB RAM cho Docker.

1. Sao chép `.env.example` thành `.env`, đổi các giá trị `change_me`.
2. Dựng các dịch vụ:
   ```powershell
   docker compose up -d --build
   ```
   Lần đầu, Postgres tự chạy `sql/init/` để tạo schema `meta`, `dw`, các bảng dim và nạp 265 khu vực.
3. Mở Airflow ở http://localhost:8081 (tài khoản lấy từ `AIRFLOW_ADMIN_USER` và `AIRFLOW_ADMIN_PASSWORD` trong `.env`), bật DAG `nyc_taxi_pipeline`. Airflow chạy bù lần lượt từ 2025-01 đến tháng mới nhất TLC đã công bố. Tháng chưa công bố thì task `wait_for_tlc` chờ và hỏi lại sau mỗi 12 giờ.
4. Dashboard: http://localhost:8501. MinIO console: http://localhost:9001. Spark UI khi đang chạy: http://localhost:4040.
5. Chạy unit test: `docker exec nyc-spark python3 -m pytest -q tests`.

Chạy lại một tháng: trên Airflow chọn **Trigger DAG w/ config** và nhập `{"period": "2025-05", "force": true}`.

Chạy tay không qua Airflow (ví dụ để gỡ lỗi):

```powershell
docker exec nyc-spark python3 scripts/download_data.py 2026-01
docker exec nyc-spark python3 scripts/ingest_bronze.py 2026-01
.\spark.ps1 scripts/clean_silver.py 2026-01
docker exec nyc-spark python3 scripts/quality_check.py silver 2026-01
.\spark.ps1 scripts/load_dw.py 2026-01
docker exec nyc-spark python3 scripts/quality_check.py warehouse 2026-01
docker exec nyc-spark python3 scripts/build_mart.py 2026-01
```

Nguồn dữ liệu: [NYC Taxi & Limousine Commission Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
