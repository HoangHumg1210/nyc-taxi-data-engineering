-- ===== dim_date =====
-- Không sinh sẵn ở đây: load_dw.py tự thêm các ngày của tháng đang nạp (kèm ngày nghỉ lễ
-- liên bang tính theo luật 5 U.S.C. 6103), nên năm nào cũng dùng được.

-- ===== dim_company: ma hang theo data dictionary HVFHV cua TLC =====
-- khoa = so cuoi cua ma (HV0003 -> 3) cho de nho

insert into dw.dim_company values
    (2, 'HV0002', 'Juno'),
    (3, 'HV0003', 'Uber'),
    (4, 'HV0004', 'Via'),
    (5, 'HV0005', 'Lyft')
on conflict (company_key) do nothing;

-- ===== dim_trip_type: junk dimension cho 5 co Y/N =====
-- tạo dư 2^5 = 32 tổ hợp, khóa chính là day bit cua 5 co:
-- bit 0 shared_request, bit 1 shared_match, bit 2 access_a_ride, bit 3 wav_request, bit 4 wav_match
-- nho vay luc nap fact chi can tinh khoa tu 5 co, khong phai join

insert into dw.dim_trip_type
select
    n,
    case when n & 1 > 0 then 'Y' else 'N' end,
    case when n & 2 > 0 then 'Y' else 'N' end,
    case when n & 4 > 0 then 'Y' else 'N' end,
    case when n & 8 > 0 then 'Y' else 'N' end,
    case when n & 16 > 0 then 'Y' else 'N' end
from generate_series(0, 31) as n
on conflict (trip_type_key) do nothing;

-- ===== dim_dq_flag: junk dimension cho 11 co chat luong F01-F11 =====
-- tao du 2^11 = 2048 to hop, bit 0 = F01 ... bit 10 = F11

insert into dw.dim_dq_flag
select
    n,
    n & 1 > 0,      -- F01
    n & 2 > 0,      -- F02
    n & 4 > 0,      -- F03
    n & 8 > 0,      -- F04
    n & 16 > 0,     -- F05
    n & 32 > 0,     -- F06
    n & 64 > 0,     -- F07
    n & 128 > 0,    -- F08
    n & 256 > 0,    -- F09
    n & 512 > 0,    -- F10
    n & 1024 > 0    -- F11
from generate_series(0, 2047) as n
on conflict (dq_flag_key) do nothing;

-- ===== dim_zone: 265 khu vực từ taxi_zone_lookup.csv của TLC =====
-- File được mount vào container ở /seed (xem docker-compose.yml)
create temp table stg_zone (
    location_id int,
    borough varchar(50),
    zone varchar(100),
    service_zone varchar(50)
);
copy stg_zone from '/seed/taxi_zone_lookup.csv' with (format csv, header true);

insert into dw.dim_zone
select
    location_id,
    zone,
    borough,
    service_zone,
    location_id in (1, 132, 138),   -- Newark, JFK, LaGuardia
    location_id in (264, 265)       -- Unknown, Outside of NYC
from stg_zone
on conflict (zone_key) do nothing;

-- ===== kiem tra =====
select 'dim_date' as bang, count(*) as so_dong from dw.dim_date
union all select 'dim_zone', count(*) from dw.dim_zone
union all select 'dim_company', count(*) from dw.dim_company
union all select 'dim_trip_type', count(*) from dw.dim_trip_type
union all select 'dim_dq_flag', count(*) from dw.dim_dq_flag;
