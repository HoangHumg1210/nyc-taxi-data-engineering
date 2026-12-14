-- Active: 1794462697409@@127.0.0.1@5433
-- bang danh sach quy tac lam sach
CREATE TABLE IF NOT EXISTS meta.dq_rule (
    rule_id VARCHAR(10) PRIMARY KEY,
    rule_name VARCHAR(100),
    dimension VARCHAR(20),
    action VARCHAR(10),
    condition_desc TEXT,
    reason TEXT
);

-- log moi lan lam sach 1 thang
CREATE TABLE IF NOT EXISTS meta.silver_log (
    id SERIAL PRIMARY KEY,
    run_id VARCHAR(50),
    period VARCHAR(7),
    bronze_rows BIGINT,
    duplicate_rows BIGINT,
    rejected_rows BIGINT,
    silver_rows BIGINT,
    is_matched BOOLEAN,
    status VARCHAR(20),
    message TEXT,
    started_at TIMESTAMP,
    finished_at TIMESTAMP
);

-- so dong vi pham tung quy tac theo thang
CREATE TABLE IF NOT EXISTS meta.dq_result (
    period VARCHAR(7),
    rule_id VARCHAR(10) REFERENCES meta.dq_rule(rule_id),
    total_rows BIGINT,
    failed_rows BIGINT,
    pass_rate NUMERIC(6,3),
    run_id VARCHAR(50),
    checked_at TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (period, rule_id)
);



INSERT INTO meta.dq_rule VALUES
('R01', 'Trùng lặp', 'Uniqueness', 'REJECT', 'Trùng tất cả các cột', 'Tránh đếm 1 chuyến 2 lần khi dữ liệu được nạp lại'),
('R02', 'Thiếu thông tin bắt buộc', 'Completeness', 'REJECT', 'Thiếu mã hãng, giờ đón, giờ trả hoặc mã khu vực', 'Không xác định được chuyến đi'),
('R03', 'Sai mã danh mục', 'Validity', 'REJECT', 'Mã hãng ngoài HV0002-HV0005, mã khu vực ngoài taxi_zone_lookup, cờ khác Y/N', 'Không nối được với danh mục trong metadata'),
('R04', 'Sai tháng', 'Timeliness', 'REJECT', 'Giờ đón ngoài tháng của file', 'Dữ liệu phải đúng kỳ để xử lý độc lập từng tháng'),
('R05', 'Không có thời lượng', 'Validity', 'REJECT', 'trip_time <= 0', 'Không có thời gian chở khách thì không phải chuyến đi'),
('R06', 'Tiền âm', 'Validity', 'REJECT', 'base_passenger_fare < 0 hoặc driver_pay < 0', 'Có thể là giao dịch điều chỉnh, làm sai lệch doanh thu'),
('F01', 'Ảnh hưởng đổi giờ', 'Consistency', 'FLAG', 'Giờ trả < giờ đón hoặc đón trong giờ không tồn tại khi bắt đầu giờ mùa hè', 'Do lưu giờ địa phương không kèm múi giờ; thời lượng lấy từ trip_time'),
('F02', 'Đặt xe sau khi đón', 'Consistency', 'FLAG', 'request_datetime > pickup_datetime', 'Có thể là giờ hẹn của chuyến đặt trước; không dùng khi tính thời gian chờ'),
('F03', 'trip_time không khớp', 'Consistency', 'FLAG', 'trip_time lệch quá 2 phút (120 giây) so với giờ trả - giờ đón (trừ ngày đổi giờ)', 'Chưa rõ nguyên nhân'),
('F04', 'Quãng đường = 0', 'Accuracy', 'FLAG', 'trip_miles = 0', 'Phần lớn vẫn có thời gian và giá cước; không dùng khi tính chỉ số theo quãng đường'),
('F05', 'Tốc độ bất thường', 'Accuracy', 'FLAG', 'Tốc độ > 80 dặm/giờ hoặc < 1 dặm/giờ khi đi trên 1 dặm', 'Quãng đường hoặc thời gian bị ghi sai'),
('F06', 'Giá cước = 0', 'Completeness', 'FLAG', 'base_passenger_fare = 0', 'Tài xế vẫn được trả tiền, thiếu thông tin cước; không dùng khi tính doanh thu'),
('F07', 'Phí sân bay sai', 'Validity', 'FLAG', 'airport_fee ngoài 0; 1,25; 2,5; 5 hoặc có phí nhưng không đón, trả tại sân bay', 'Không khớp quy định của Port Authority'),
('F08', 'Phí CBD sai', 'Validity', 'FLAG', 'cbd_congestion_fee ngoài 0; 1,5', 'Không khớp quy định của MTA'),
('F09', 'Phụ phí ùn tắc sai', 'Validity', 'FLAG', 'congestion_surcharge ngoài 0; 0,75; 2,75 hoặc chuyến MTA vẫn bị thu', 'Không khớp quy định của bang New York'),
('F10', 'Mâu thuẫn cờ đi chung', 'Consistency', 'FLAG', 'shared_match_flag = Y và shared_request_flag = N', 'Được ghép đi chung nhưng không yêu cầu'),
('F11', 'Khu vực không xác định', 'Completeness', 'FLAG', 'Mã khu vực 264 hoặc 265', 'Không xác định được vị trí; không dùng khi phân tích theo khu vực');
