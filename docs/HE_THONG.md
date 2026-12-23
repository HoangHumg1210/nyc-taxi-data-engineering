# Giải thích toàn bộ hệ thống

Tài liệu này đi theo đường đi của dữ liệu: một file Parquet trên TLC đi qua những bước nào, mỗi bước kiểm tra gì, ghi gì vào đâu, và vì sao hệ thống biết tháng nào cần xử lý. Đọc xong mục 1–7 là đủ để trình bày đồ án. Mục 9 gom các câu hội đồng hay hỏi.

## 1. Bài toán

NYC Taxi & Limousine Commission (TLC) công bố dữ liệu chuyến đi theo tháng, mỗi tháng một file Parquet. Đồ án dùng tập **HVFHV** (High Volume For-Hire Vehicle, các hãng gọi xe như Uber, Lyft): mỗi tháng khoảng 20 triệu dòng, file nặng khoảng 500 MB, 25 cột (giờ đặt/đón/trả, khu vực đón/trả, quãng đường, thời lượng, các khoản tiền, 5 cờ Y/N).

Hệ thống cần làm ba việc, đúng với tên đề tài:

- **Thu thập:** tự lấy file từ TLC, kể cả các tháng TLC công bố sau này.
- **Xử lý:** làm sạch, kiểm tra chất lượng, đưa về dạng phân tích được.
- **Cập nhật tăng dần:** khi có tháng mới hoặc TLC sửa file cũ, chỉ xử lý phần thay đổi, không nạp lại toàn bộ.

Hai điểm đặc thù của nguồn dữ liệu chi phối thiết kế:

1. TLC công bố **trễ khoảng 2 tháng**. Tháng 10/2026 có file vào khoảng tháng 12/2026.
2. TLC **có thể công bố lại** file của tháng cũ (sửa lỗi), giữ nguyên tên file. Vì vậy không thể dựa vào tên file để biết dữ liệu đã đổi hay chưa.

## 2. Kiến trúc tổng thể

```
                 ┌────────────── Apache Airflow (nyc-airflow) ──────────────┐
                 │  mỗi lần chạy = 1 tháng, chạy bù từ 2025-01 đến nay      │
                 └───────────────┬──────────────────────────────────────────┘
                                 │ docker exec vào nyc-spark
   NYC TLC ─► data/raw ─► BRONZE ──────► SILVER ───────────► GOLD (Data Warehouse)
   (HTTPS)    (đĩa local)  MinIO           MinIO                PostgreSQL, schema dw
                           file gốc,       đã làm sạch,         star schema,
                           không sửa       + quarantine         partition theo tháng

   PostgreSQL schema meta: log từng bước, kết quả kiểm tra, trạng thái từng tháng
```

Ba tầng theo mô hình medallion:

| Tầng | Nơi lưu | Nội dung | Vì sao cần |
|---|---|---|---|
| Bronze | MinIO `bronze/fhvhv/year=YYYY/month=MM/` | Bản sao nguyên vẹn file TLC, metadata kèm sha256 | Nguồn gốc để làm lại khi logic làm sạch đổi, không phải tải lại TLC |
| Silver | MinIO `silver/fhvhv/...` và `silver/quarantine/...` | Dữ liệu đã chuẩn hoá tên cột, kiểu dữ liệu, bỏ trùng, loại dòng hỏng, gắn cờ | Dữ liệu sạch dùng chung, vẫn là Parquet nên rẻ và nhanh |
| Gold | PostgreSQL schema `dw` | Star schema: 1 bảng fact, 6 bảng dim | Phục vụ truy vấn phân tích bằng SQL |

Data Lake (MinIO) giữ dữ liệu dạng file, rẻ, chứa được nhiều. Data Warehouse (PostgreSQL) giữ dữ liệu có cấu trúc, có khoá, có ràng buộc, truy vấn SQL nhanh. Hệ thống dùng cả hai.

### Vì sao chọn các công nghệ này

- **MinIO:** tương thích API S3, chạy được trên máy cá nhân. Chuyển lên AWS S3 thật chỉ cần đổi endpoint.
- **Spark:** 20 triệu dòng mỗi tháng thì pandas dễ hết RAM. Spark xử lý theo partition, tràn ra đĩa khi thiếu bộ nhớ (`spark.local.dir=/spark-tmp`). Hiện chạy `local[4]` trên một máy nhưng code giữ nguyên khi chạy trên cluster.
- **PostgreSQL:** có partition theo range, lệnh `COPY` nạp nhanh, đủ cho vài trăm triệu dòng.
- **Airflow:** lập lịch theo tháng, chạy bù (catchup), retry, xem log và trạng thái từng task trên giao diện web.
- **Docker Compose:** 5 container dựng bằng một lệnh, ai cũng chạy lại được.

## 3. Một tháng đi qua hệ thống: 9 task của DAG

File DAG: `dags/nyc_taxi_pipeline.py`. Mỗi lần chạy có một **kỳ** (period) dạng `YYYY-MM`, lấy từ `data_interval_start` của Airflow, hoặc từ tham số `period` khi chạy tay.

```
wait_for_tlc ► download_raw ► check_changes ► ingest_bronze ► clean_silver ► dq_silver ► load_dw ► dq_warehouse ► build_mart
```

Mọi task trừ `wait_for_tlc` đều gọi `docker exec` vào container `nyc-spark` để chạy script. Script thoát với mã khác 0 thì Airflow đánh dấu task đỏ, các task sau thành `upstream_failed`.

### 3.1 `wait_for_tlc`: chờ TLC công bố

Gửi request HEAD tới URL file của kỳ. CloudFront trả 200 nghĩa là file đã có. Trả 403/404 nghĩa là chưa công bố, sensor chờ 12 giờ rồi hỏi lại (`mode="reschedule"`, nên trong lúc chờ không chiếm slot của Airflow). Quá 120 ngày vẫn chưa có thì báo lỗi.

Đây là chỗ giải quyết đặc thù "công bố trễ 2 tháng". Lần chạy của tháng 11/2026 được Airflow tạo ngày 01/12/2026 và đứng chờ ở đây tới khi TLC đăng file.

### 3.2 `download_raw`: tải về `data/raw`

`scripts/download_data.py <kỳ>`:

- File đã có trên máy thì so kích thước với bản trên TLC (HEAD, đọc `Content-Length`). Giống nhau thì không tải. Khác thì tải lại, vì TLC đã công bố lại.
- Tải vào file `.part` trước, xong mới đổi tên. Mất mạng giữa chừng thì không để lại file hỏng mang tên thật.
- Tải luôn `taxi_zone_lookup.csv` (265 khu vực) và `taxi_zones.zip` (bản đồ).

### 3.3 `check_changes`: có cần xử lý kỳ này không

`scripts/check_changes.py <kỳ> <force>` tính sha256 của file trong `data/raw` rồi so với `meta.period_state`:

| Tình huống | Kết quả |
|---|---|
| `force=True` | Chạy, lý do "Chạy lại thủ công" |
| Kỳ chưa có trong `period_state` | Chạy, "Kỳ mới, chưa nạp lần nào" |
| Hash khác hash đã lưu | Chạy, "File nguồn thay đổi" |
| Hash giống nhưng có tầng chưa SUCCESS | Chạy, "Lần trước chưa xong" |
| Hash giống và cả 3 tầng SUCCESS | Thoát mã 10, DAG bỏ qua các task sau (màu hồng *skipped*) |

Task này là `ShortCircuitOperator`: hàm trả `False` thì mọi task phía sau bị skip, không bị tính là lỗi. Đây là **trái tim của cơ chế tăng dần** (xem mục 6).

### 3.4 `ingest_bronze`: kiểm tra file, đưa lên Bronze

`scripts/ingest_bronze.py <kỳ>`:

1. Kiểm tra file: có tồn tại, không rỗng, đúng định dạng Parquet, đủ 25 cột, có ít nhất 1 dòng. Không đạt thì ghi `FAILED` vào `meta.ingestion_log` và dừng.
2. Đếm số dòng có giờ đón nằm ngoài tháng. Bước này chỉ cảnh báo, việc loại bỏ để Silver làm.
3. So sha256 với sha256 trong metadata của object đã có trên MinIO. Giống thì ghi `SKIPPED`. Khác hoặc chưa có thì upload, ghi `SUCCESS`, đặt `silver_status` và `dw_status` của kỳ thành `PENDING`, nghĩa là các tầng sau phải làm lại.

Bronze không sửa dữ liệu. Thư mục `data/raw/test/` có 3 file hỏng cố ý (rỗng, 40 byte, cắt dở) để demo bước kiểm tra:

```powershell
docker exec nyc-spark python3 scripts/ingest_bronze.py 2026-01 data/raw/test/fhvhv_tripdata_2026-01.parquet
```

### 3.5 `clean_silver`: làm sạch bằng Spark

`scripts/clean_silver.py <kỳ>`, chạy bằng `spark-submit`:

1. Đọc Bronze của kỳ.
2. **Chuẩn hoá:** đổi tên cột về snake_case (`PULocationID` → `pu_location_id`), ép kiểu. Thiếu cột thì dừng.
3. **Bỏ trùng** (`dropDuplicates` trên mọi cột). Đây là quy tắc R01.
4. **Quy tắc loại bỏ** R02–R06. Dòng vi phạm được ghi mã lý do vào cột `reject_reason`, rồi chuyển sang `silver/quarantine/` thay vì xoá, để còn tra lại.
5. **Quy tắc gắn cờ** F01–F11: dòng vẫn được giữ, thêm cột true/false. Người phân tích tự quyết có dùng dòng đó hay không.
6. Thêm cột tính sẵn: tên hãng, thời lượng (phút), thời gian chờ, tổng tiền khách trả, tỷ lệ tài xế nhận.
7. Ghi Silver (4 file) và quarantine (1 file) theo partition `year/month`. `partitionOverwriteMode=dynamic` đảm bảo chỉ ghi đè partition của kỳ đang chạy, không đụng các tháng khác.
8. **Đối soát:** đọc lại số dòng vừa ghi, kiểm tra `Bronze = Silver + cách ly + trùng`. Không khớp thì kỳ đó FAILED.
9. Ghi số dòng vi phạm từng quy tắc vào `meta.dq_result`, ghi `meta.silver_log`, cập nhật `period_state`.

| Mã | Loại | Điều kiện |
|---|---|---|
| R01 | Loại | Dòng trùng hoàn toàn |
| R02 | Loại | Thiếu mã hãng, giờ đón/trả hoặc mã khu vực |
| R03 | Loại | Mã hãng ngoài HV0002–HV0005, mã khu vực không có trong danh mục, cờ khác Y/N |
| R04 | Loại | Giờ đón không thuộc tháng của file |
| R05 | Loại | `trip_time <= 0` |
| R06 | Loại | Giá cước hoặc tiền tài xế âm |
| F01 | Cờ | Bị ảnh hưởng đổi giờ mùa hè (dữ liệu lưu giờ địa phương, không có múi giờ) |
| F02 | Cờ | Giờ đặt xe sau giờ đón |
| F03 | Cờ | `trip_time` lệch quá 120 giây so với giờ trả − giờ đón |
| F04 | Cờ | Quãng đường = 0 |
| F05 | Cờ | Tốc độ > 80 dặm/giờ, hoặc < 1 dặm/giờ khi đi trên 1 dặm |
| F06 | Cờ | Giá cước = 0 |
| F07–F09 | Cờ | Phí sân bay, phí CBD, phụ phí ùn tắc không đúng mức quy định |
| F10 | Cờ | Được ghép đi chung nhưng không yêu cầu |
| F11 | Cờ | Khu vực 264/265 (không xác định) |

Danh sách đầy đủ kèm lý do nằm trong bảng `meta.dq_rule` (`sql/init/02_silver_meta.sql`).

### 3.6 `dq_silver`: cổng chất lượng trước khi vào kho

`scripts/quality_check.py silver <kỳ>` kiểm tra:

- Lần chạy Silver gần nhất là SUCCESS và đối soát khớp.
- Tỷ lệ giữ lại ≥ 99% số dòng Bronze.
- Số dòng nằm trong khoảng trung bình ± 3 độ lệch chuẩn (3σ) của các tháng khác, để bắt file thiếu dữ liệu. Đây là giới hạn kiểm soát của biểu đồ Shewhart; cần ít nhất 3 tháng khác mới kiểm tra.
- Tỷ lệ vi phạm từng quy tắc dưới ngưỡng: R ≤ 0,5%; F02 ≤ 2%; F06 ≤ 1,5%; F11 ≤ 6%; các cờ khác ≤ 1%. Ngưỡng đặt dựa trên số liệu thực tế 12 tháng 2025.

Có kiểm tra không đạt thì script thoát mã 1, `load_dw` không chạy. Dữ liệu bất thường không lọt vào kho. Mọi kết quả, đạt hay không, đều ghi vào `meta.dq_check_log`. Task này đặt `retries=0` vì dữ liệu không tự đổi, thử lại cũng vô ích.

### 3.7 `load_dw`: nạp vào Data Warehouse

`scripts/load_dw.py <kỳ>`:

1. Chỉ nạp khi Silver của kỳ đã SUCCESS.
2. Spark đọc Silver, đổi sang dạng fact: tính khoá ngày `YYYYMMDD`, khoá hãng, mã hoá 5 cờ Y/N thành `trip_type_key` và 11 cờ chất lượng thành `dq_flag_key` (xem 4.2).
3. Ghi ra CSV tạm, rồi dùng lệnh `COPY` của PostgreSQL. Cách này nhanh hơn INSERT từng dòng hàng chục lần.
4. Trong **một giao dịch**:
   - Tạo partition `dw.fact_trip_YYYY_MM` nếu chưa có.
   - Thêm các ngày của tháng vào `dim_date`, kèm ngày nghỉ lễ liên bang tự tính cho năm bất kỳ.
   - `TRUNCATE` partition tháng đó.
   - `COPY` dữ liệu mới vào.

   Lỗi giữa chừng thì rollback toàn bộ, kho giữ nguyên dữ liệu cũ.
5. Đối soát số dòng fact với Silver, chạy `ANALYZE`, ghi `meta.dw_log`, cập nhật `period_state`.

### 3.8 `dq_warehouse`: kiểm tra sau khi nạp

`quality_check.py warehouse <kỳ>`: số dòng fact = số dòng Silver, đủ số ngày của tháng, không có tiền âm, không có thời lượng ≤ 0.

### 3.9 `build_mart`: tổng hợp phục vụ phân tích

`scripts/build_mart.py <kỳ>` gom bảng fact của tháng (khoảng 20 triệu dòng) thành bảng `dw.agg_trip_daily`, mỗi dòng là một tổ hợp ngày × hãng × khu vực đón (khoảng 30 nghìn dòng/tháng). Bảng lưu sẵn tổng số chuyến, tiền, thời gian chờ (dạng tổng và số đếm để tính trung bình đúng khi gộp nhiều ngày), số chuyến vào CBD.

Cũng cập nhật tăng dần: xoá phần của tháng rồi tính lại trong một giao dịch, sau đó đối chiếu tổng số chuyến trong mart với số dòng fact. Lệch thì rollback.

Công cụ phân tích hoặc BI có thể đọc bảng này thay vì phải quét 240 triệu dòng.

## 4. Data Warehouse

### 4.1 Star schema

```
                 dim_date (date_key = YYYYMMDD)
                        │
 dim_zone ──(pu, do)── fact_trip ── dim_company (Uber, Lyft, ...)
                        │      │
          dim_trip_type ┘      └ dim_dq_flag
```

- **Grain** (mỗi dòng fact là gì): một chuyến đi.
- **Fact `dw.fact_trip`:** các khoá dim, giờ đón, quãng đường, thời lượng, thời gian chờ và 9 khoản tiền.
- Tiền dùng `numeric(8,2)` thay cho số thực. Số thực cộng sai lặt vặt (0,1 + 0,2 ≠ 0,3), cộng 20 triệu dòng sẽ lệch tiền.
- Fact không có khoá chính, vì dữ liệu TLC không có mã chuyến. Việc chống trùng do 2 cơ chế: Silver bỏ trùng, và nạp lại tháng nào thì làm trống partition tháng đó trước.

### 4.2 Junk dimension và bitmask

5 cờ Y/N của chuyến và 11 cờ chất lượng nếu để nguyên trong fact sẽ tốn 16 cột. Hệ thống gom chúng thành 2 **junk dimension**:

- `dim_trip_type`: 2⁵ = 32 tổ hợp. Khoá là số nhị phân của 5 cờ, ví dụ bit 0 là shared_request, bit 3 là wav_request.
- `dim_dq_flag`: 2¹¹ = 2048 tổ hợp, bit 0 là F01, bit 10 là F11.

Mọi tổ hợp được sinh sẵn, nên lúc nạp fact chỉ cần tính khoá bằng phép cộng bit (`load_dw.py`, hàm `to_fact`), không phải join. Muốn lấy chuyến có cờ F04 (bit 3), dùng một trong hai cách:

```sql
where f.dq_flag_key & 8 > 0
-- hoặc join dim_dq_flag rồi lọc is_zero_distance
```

### 4.3 Partition theo tháng

`fact_trip` được chia partition theo `pickup_date_key`, mỗi tháng một bảng con. Lợi ích:

- Nạp lại một tháng chỉ cần `TRUNCATE` bảng con, rất nhanh, không phải `DELETE` hàng chục triệu dòng.
- Truy vấn có lọc theo ngày thì Postgres chỉ quét các tháng liên quan (partition pruning).
- Tháng mới thì `load_dw.py` tự tạo partition mới, không phải sửa SQL.

## 5. Schema `meta`: log và trạng thái

| Bảng | Ai ghi | Nội dung |
|---|---|---|
| `ingestion_log` | ingest_bronze | Mỗi lần nạp file: sha256, số dòng, SUCCESS/SKIPPED/FAILED |
| `silver_log` | clean_silver | Số dòng Bronze/trùng/cách ly/Silver, đối soát khớp hay không |
| `dq_rule` | sql/init | Danh mục quy tắc R01–R06, F01–F11 |
| `dq_result` | clean_silver | Số dòng vi phạm từng quy tắc theo kỳ |
| `dw_log` | load_dw | Số dòng Silver/fact, đối soát |
| `dq_check_log` | quality_check | Từng kiểm tra của 2 cổng chất lượng |
| `period_state` | mọi bước | **Trạng thái hiện tại** của mỗi kỳ ở 3 tầng |

Các bảng `*_log` là lịch sử: mỗi lần chạy thêm dòng mới, không sửa dòng cũ. `period_state` thì mỗi kỳ chỉ có một dòng, luôn là trạng thái mới nhất. Nhìn vào một bảng này là biết toàn hệ thống đang ở đâu (`sql/demo_incremental.sql`, truy vấn 1).

## 6. Cập nhật tăng dần hoạt động thế nào

Hệ thống có 3 cơ chế, mỗi cơ chế lo một trường hợp:

**(a) Tháng mới: Airflow schedule + catchup + sensor.** DAG có `start_date=2025-01-01`, `schedule="@monthly"` và không có `end_date`. Mỗi đầu tháng Airflow tạo một lần chạy mới cho tháng vừa qua. `wait_for_tlc` chờ tới khi TLC đăng file. Bật DAG lần đầu thì `catchup=True` chạy bù lần lượt mọi tháng từ 2025-01; `max_active_runs=1` bắt các tháng chạy tuần tự để không tràn RAM.

**(b) Tháng cũ bị TLC sửa: sha256.** Tên file giữ nguyên nhưng nội dung đổi thì hash đổi. `check_changes` phát hiện, chỉ tháng đó chạy lại. Ở `ingest_bronze` cũng có một lớp so hash thứ hai với object trên MinIO.

**(c) Chạy lại không sinh dữ liệu trùng: idempotent.** Mọi bước ghi đều thay thế đúng phần của kỳ:

- Bronze: ghi đè object.
- Silver: ghi đè partition động; xoá quarantine cũ của kỳ trước khi ghi.
- DW: `TRUNCATE` + `COPY` trong cùng một giao dịch.
- `dq_result`: `DELETE` kỳ rồi `INSERT`.

Chạy một tháng 1 lần hay 10 lần, kết quả trong kho như nhau.

Vòng đời trạng thái của một kỳ trong `period_state`:

```
(chưa có) ──ingest──► bronze=SUCCESS, silver=PENDING, dw=PENDING
                      ──clean_silver──► silver=SUCCESS, dw=PENDING
                                        ──load_dw──► dw=SUCCESS   ◄── check_changes bỏ qua kỳ này
File đổi hash ──► check_changes thấy khác ──► chạy lại từ ingest
Bước nào lỗi  ──► trạng thái FAILED ──► lần sau check_changes thấy "chưa xong" ──► chạy lại
```

### Kịch bản demo

Mở `sql/demo_incremental.sql` song song với Airflow UI.

- **A. Thêm tháng mới.** Kho có 2025. Bật DAG → Airflow tạo các lần chạy 2026-01, 2026-02... Mỗi lần chỉ xử lý đúng tháng đó. Partition `fact_trip_2026_01` tự xuất hiện (truy vấn 2).
- **B. Chạy lại tháng không đổi.** Trigger `{"period": "2025-03"}`. `check_changes` in "BỎ QUA", các task sau thành skipped, mất vài giây.
- **C. TLC sửa file.** Chạy dòng `update ... 'hash_cu_gia_lap'` ở cuối file SQL, rồi trigger tháng đó → `check_changes` báo "File nguồn thay đổi", chỉ tháng đó chạy lại.
- **D. Dữ liệu lỗi bị chặn.** Nạp file hỏng trong `data/raw/test/` → `ingest_bronze` FAILED. Hoặc hạ ngưỡng trong `quality_check.py` → `dq_silver` đỏ, `load_dw` không chạy.
- **So sánh thời gian:** truy vấn 6 cho thời gian xử lý một tháng. Nạp lại toàn bộ N tháng tốn khoảng N lần như vậy; nạp tăng dần chỉ tốn một lần.

## 7. Giám sát và kiểm thử

### Giám sát bằng Grafana

Container `nyc-grafana` chạy ở http://localhost:3000. Nguồn dữ liệu và dashboard "Data Pipeline Monitoring" được nạp tự động từ thư mục `grafana/`, gồm:

- **Chỉ số chính:** số kỳ đã xong cả 3 lớp, số kỳ bị lệch số bản ghi, tốc độ xử lý của kỳ mới nhất (bản ghi/giây), dung lượng kho.
- **Trạng thái từng kỳ:** trạng thái 3 lớp, số bản ghi gốc, số bị loại, độ lệch và lý do xử lý gần nhất. Đọc từ `meta.period_state`, `meta.silver_log`.
- **Tỷ lệ vi phạm quy tắc theo tháng:** đọc từ `meta.dq_result`, ngưỡng lấy từ `meta.dq_check_log`. Ô cam là tháng cao hơn trung bình các tháng khác quá 3 độ lệch chuẩn (chỉ xét từ 0,01%), ô đỏ là vượt ngưỡng.
- **Thời gian xử lý từng kỳ:** thời gian làm sạch và nạp kho, đọc từ `meta.silver_log`, `meta.dw_log`.
- **Thời gian truy vấn:** so sánh bảng fact với bảng tổng hợp ở 5 truy vấn, đọc từ `meta.query_benchmark` (kết quả của `scripts/benchmark_query.py`).
- **Nhật ký lỗi:** các lần pipeline dừng, gồm bước lỗi và lý do. Đọc từ các bảng log trong `meta`.

### Unit test

Quy tắc làm sạch nằm trong `scripts/rules.py`, phần biến đổi sang fact và lịch nghỉ lễ nằm trong `scripts/dw_transform.py`. Hai file này tách riêng khỏi các script chạy chính nên test được mà không cần MinIO hay Postgres. Thư mục `tests/` có 43 test:

- `test_rules.py`: mỗi quy tắc R02–R06 và F01–F11 có một dòng vi phạm; dòng hợp lệ không bị loại; vi phạm nhiều quy tắc thì ghi quy tắc đầu; kỳ 2026 không bị nhầm sang 2025.
- `test_dw_transform.py`: khoá ngày, hãng, mã hoá bit `trip_type_key` và `dq_flag_key`; ngày nghỉ lễ 2025 khớp lịch OPM, ngày lễ rơi vào cuối tuần được nghỉ bù.
- `test_state.py`: đọc mã kỳ, sha256.

Chạy test:

```powershell
docker exec nyc-spark python3 -m pytest -q tests
```

Trên máy có Java 17 thì chạy được bằng `.venv` (`python -m pytest -q tests`). Test từng phát hiện một lỗi thật: công thức tốc độ chia cho `trip_time`, mà `trip_time` có thể bằng 0. Spark 3.5 trả NULL nên trước đây không lộ, còn Spark 4 báo lỗi. Code giờ chỉ tính tốc độ khi `trip_time > 0`.

## 8. Dựng lại từ đầu

```powershell
docker compose down -v          # xoá cả volume: mất toàn bộ dữ liệu trong Postgres
docker compose up -d --build
```

Khi volume Postgres trống, Postgres tự chạy `sql/init/` theo thứ tự:

1. `01_meta.sql`: schema `meta`, `dw`, các bảng log và trạng thái.
2. `02_silver_meta.sql`: bảng quy tắc và kết quả quy tắc.
3. `03_dw.sql`: bảng dim, fact (chưa có partition), `dw_log`.
4. `04_dims.sql`: nạp `dim_company`, `dim_trip_type`, `dim_dq_flag`, `dim_zone` từ CSV.

Sau đó bật DAG là đủ. Bảng `dw.agg_trip_daily` cũng được tạo sẵn ở `03_dw.sql`. Dữ liệu MinIO nằm trong `./minio-data`; `down -v` không xoá thư mục này.

## 9. Câu hội đồng hay hỏi

**Vì sao cần Bronze khi đã có file trong `data/raw`?** `data/raw` là vùng tạm trên một máy. Bronze là kho lưu trữ chính thức, có cấu trúc thư mục theo kỳ và hash trong metadata. Khi đổi quy tắc làm sạch, chỉ cần chạy lại từ Bronze.

**Vì sao không xoá dòng lỗi mà đưa vào quarantine?** Để kiểm tra lại được và đối soát được: Bronze = Silver + cách ly + trùng. Xoá đi thì không chứng minh được không mất dữ liệu.

**Vì sao có dòng chỉ gắn cờ mà không loại?** Dòng có cờ vẫn là chuyến thật, chỉ có một trường đáng ngờ. Ví dụ quãng đường = 0 nhưng tiền và thời gian vẫn đúng. Loại đi thì sai doanh thu. Để cờ thì người phân tích tự lọc theo mục đích.

**Làm sao biết dữ liệu không bị nạp trùng?** Nạp theo partition tháng, `TRUNCATE` rồi `COPY` trong một giao dịch, sau đó đối soát số dòng fact với Silver (`dw_log.is_matched`, `dq_warehouse`).

**Nếu Spark chết giữa chừng?** Task đỏ, Airflow retry 1 lần. Silver ghi đè partition nên lần sau ghi lại từ đầu. DW rollback giao dịch nên kho không có nửa tháng. `period_state` ghi FAILED nên lần chạy sau `check_changes` biết phải làm lại.

**Vì sao Airflow gọi `docker exec` mà không dùng SparkSubmitOperator?** Airflow và Spark nằm ở 2 container khác nhau. `docker exec` qua docker.sock là cách đơn giản nhất cho môi trường một máy, và log của script vẫn hiện trên Airflow. Nhược điểm: container Airflow có quyền điều khiển Docker. Trên môi trường thật nên dùng `SparkSubmitOperator` trỏ tới Spark cluster, hoặc `KubernetesPodOperator`.

**Dữ liệu lớn hơn thì sao?** Spark chạy trên cluster thay vì `local[4]`. MinIO thay bằng S3. Kho có thể chuyển sang hệ cột như ClickHouse, BigQuery hay Redshift; Postgres là hệ lưu theo dòng nên truy vấn tổng hợp trên hàng trăm triệu dòng sẽ chậm dần.

## 10. Hạn chế và hướng phát triển

- Spark và Airflow chạy trên một máy, mỗi lúc xử lý một tháng.
- `dim_zone` nạp một lần, không theo dõi lịch sử thay đổi khu vực (chưa có SCD type 2). Danh mục của TLC gần như không đổi nên chấp nhận được.
- Bảng mart tổng hợp theo ngày; muốn phân tích theo giờ hoặc theo điểm trả khách thì phải thêm bảng tổng hợp khác hoặc truy vấn thẳng bảng fact.
- Test mới phủ phần quy tắc và biến đổi; chưa có test tích hợp chạy cả pipeline trên dữ liệu mẫu.
- Chưa gửi cảnh báo (email/Slack) khi pipeline lỗi; hiện chỉ xem trên Airflow UI.
