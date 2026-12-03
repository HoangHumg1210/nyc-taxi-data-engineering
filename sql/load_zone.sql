-- ===== Phan 1 =====
create table if not exists dw.stg_zone (
    "LocationID" int,
    "Borough" varchar(50),
    "Zone" varchar(100),
    service_zone varchar(50)
);
truncate dw.stg_zone;

-- ===== Phan 2 =====
insert into dw.dim_zone
select
    "LocationID",
    "Zone",
    "Borough",
    service_zone,
    "LocationID" in (1, 132, 138),   -- Newark, JFK, LaGuardia
    "LocationID" in (264, 265)       -- Unknown, Outside of NYC
from dw.stg_zone
on conflict (zone_key) do nothing;

drop table dw.stg_zone;

select count(*) as so_khu_vuc,
       count(*) filter (where is_airport) as san_bay,
       count(*) filter (where is_unknown) as khong_xac_dinh
from dw.dim_zone;
