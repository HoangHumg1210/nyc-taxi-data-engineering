"""Truy vấn kiểm chứng các nhận xét ở mục 3.4 của báo cáo. Chỉ đọc tệp gốc 12 tháng năm 2025.

Chạy: docker exec nyc-spark /opt/spark/bin/spark-submit --driver-memory 3g /opt/app/scripts/khao_sat_insight.py
"""
from pyspark.sql import SparkSession

RAW = "/opt/app/data/raw"
s = (SparkSession.builder.master("local[6]").appName("khao_sat_insight")
     .config("spark.sql.shuffle.partitions", "24").config("spark.ui.enabled", "false").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
s.read.parquet(*[f"{RAW}/fhvhv_tripdata_2025-{m:02d}.parquet" for m in range(1, 13)]).createOrReplaceTempView("r")
s.read.csv(f"{RAW}/taxi_zone_lookup.csv", header=True, inferSchema=True).createOrReplaceTempView("z")
# cho = thời gian chờ (giây); sb_don, sb_tra = đầu chuyến nằm ở sân bay (Newark 1, JFK 132, LaGuardia 138)
s.sql("""create or replace temp view t as select *, if(hvfhs_license_num='HV0003','Uber','Lyft') hang,
 to_date(pickup_datetime) ngay, hour(pickup_datetime) gio, month(pickup_datetime) thang,
 unix_timestamp(pickup_datetime)-unix_timestamp(request_datetime) cho,
 PULocationID in (1,132,138) sb_don, DOLocationID in (1,132,138) sb_tra,
 trip_miles/(trip_time/3600) toc_do from r""")

Q = [
    ("3.4.1 Lyft thiếu on_scene trước/sau 06/03", "select ngay<date'2025-03-06' truoc, count(*) n, sum(int(on_scene_datetime is null)) thieu from t where hang='Lyft' group by 1"),
    ("3.4.2 Đặt sau khi đón: giờ đặt tròn 5 phút", "select hang, cho<0 am, count(*) n, round(100*avg(int(minute(request_datetime)%5=0 and second(request_datetime)=0)),2) pct_tron from t group by 1,2 order by 1,2"),
    ("3.4.2 Đặt sau khi đón: tài xế đến trước giờ đặt", "select hang, round(100*avg(int(on_scene_datetime<request_datetime)),2) pct from t where cho<0 group by 1"),
    ("3.4.2 Đặt sau khi đón: theo giờ", "select gio, round(100*avg(int(cho<0)),2) pct from t group by 1 order by 1"),
    ("3.4.2 Lyft, theo yêu cầu xe lăn", "select wav_request_flag, count(*) n, round(100*avg(int(cho<0)),2) pct from t where hang='Lyft' and access_a_ride_flag='N' group by 1"),
    ("3.4.3 Quãng đường bằng 0", "select hang, count(*) n, round(avg(trip_time)/60,1) phut, round(100*avg(int(PULocationID=DOLocationID)),1) pct_cung_khu from t where trip_miles=0 group by 1"),
    ("3.4.3 Trên 100 dặm", "select count(*) n, round(avg(toc_do),1) toc_do, round(100*avg(int(DOLocationID=265)),1) pct_ngoai_ny from t where trip_miles>100 and trip_time>0"),
    ("3.4.3 Trên 80 dặm/giờ", "select hang, count(*) n, sum(int(trip_time=1)) mot_giay from t where trip_time>0 and toc_do>80 group by 1"),
    ("3.4.4 Cước âm", "select hang, count(*) n, round(avg(base_passenger_fare),2) cuoc, round(100*avg(int(driver_pay>0)),1) pct_tai_xe_co_tien from t where base_passenger_fare<0 group by 1"),
    ("3.4.4 Lyft cước 0, các ngày nhiều nhất", "select ngay, sum(int(base_passenger_fare=0)) n, round(100*avg(int(base_passenger_fare=0)),1) pct from t where hang='Lyft' group by 1 order by 2 desc limit 5"),
    ("3.4.4 Phí sân bay 1,25 và 5", "select airport_fee, count(*) n, sum(int(shared_request_flag='Y')) di_chung, sum(int(sb_don and sb_tra)) hai_dau_san_bay from t where airport_fee in (1.25,5) group by 1"),
    ("3.4.4 Có phí sân bay, không qua sân bay", "select hang, thang, count(*) n from t where airport_fee>0 and not sb_don and not sb_tra group by 1,2 order by 1,2"),
    ("3.4.4 Phí CBD trên 1,50", "select cbd_congestion_fee, hang, count(*) n from t where cbd_congestion_fee>1.5 group by 1,2"),
    ("3.4.5 Mã 264/265", "select count(*) n, sum(int(DOLocationID=265)) tra_ngoai_ny from t where PULocationID in (264,265) or DOLocationID in (264,265)"),
    ("3.4.5 Ghép khách nhưng không yêu cầu", "select hang, count(*) n from t where shared_request_flag='N' and shared_match_flag='Y' group by 1"),
    ("3.4.7 Theo giờ", "select if(dayofweek(ngay) in (1,7),'cuoi_tuan','ngay_thuong') loai, gio, round(count(*)/count(distinct ngay)) tb from t group by 1,2 order by 1,2"),
    ("3.4.7 Tốc độ, thời gian chờ theo giờ", "select gio, round(sum(trip_miles)/(sum(trip_time)/3600),2) toc_do, round(avg(if(cho>=0,cho,null))/60,2) cho_phut from t where trip_time>0 group by 1 order by 1"),
    ("3.4.7 Ngày lễ và cùng thứ", "select ngay, count(*) n from t where ngay in (date'2025-05-19',date'2025-05-26',date'2025-06-02',date'2025-12-18',date'2025-12-25') group by 1 order by 1"),
    ("3.4.7 Số chuyến theo quận, tháng 01", "select Borough, count(*) n from t join z on LocationID=PULocationID where thang=1 group by 1 order by 2 desc"),
    ("3.4.7 Số chuyến theo quận, cả năm", "select Borough, count(*) n from t join z on LocationID=PULocationID group by 1 order by 2 desc"),
]
for ten, q in Q:
    print(f"\n== {ten}", flush=True)
    s.sql(q).show(60, truncate=False)
s.stop()
