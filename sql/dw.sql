create schema if not exists dw;

-- ===== Bang dim =====
create table if not exists dw.dim_date (
    date_key int primary key,          -- dang YYYYMMDD, vd 20250105
    full_date date not null unique,
    day_of_week smallint not null,
    day_name varchar(10) not null,
    is_weekend boolean not null,
    is_holiday boolean not null,
    holiday_name varchar(50),
    week_of_year smallint not null,
    month smallint not null,
    month_name varchar(10) not null,
    quarter smallint not null,
    year smallint not null
);
create table if not exists dw.dim_zone (
    zone_key smallint primary key,     -- = LocationID trong taxi_zone_lookup
    zone_name varchar(50),
    borough varchar(15),
    service_zone varchar(15),
    is_airport boolean not null,       -- 1, 132, 138
    is_unknown boolean not null        -- 264, 265
);

create table if not exists dw.dim_company (
    company_key smallint primary key,
    hvfhs_license_num varchar(6) not null unique,
    company_name varchar(20) not null
);

create table if not exists dw.dim_trip_type (
    trip_type_key smallint primary key,
    shared_request_flag char(1) not null,
    shared_match_flag char(1) not null,
    access_a_ride_flag char(1) not null,
    wav_request_flag char(1) not null,
    wav_match_flag char(1) not null,
    unique (shared_request_flag, shared_match_flag, access_a_ride_flag, wav_request_flag, wav_match_flag)
);

create table if not exists dw.dim_dq_flag (
    dq_flag_key smallint primary key,
    is_dst_affected boolean not null,            -- F01
    is_request_after_pickup boolean not null,    -- F02
    is_trip_time_mismatch boolean not null,      -- F03
    is_zero_distance boolean not null,           -- F04
    is_abnormal_speed boolean not null,          -- F05
    is_zero_fare boolean not null,               -- F06
    is_invalid_airport_fee boolean not null,     -- F07
    is_invalid_cbd_fee boolean not null,         -- F08
    is_invalid_congestion_fee boolean not null,  -- F09
    is_shared_conflict boolean not null,         -- F10
    is_unknown_zone boolean not null,            -- F11
    unique (is_dst_affected, is_request_after_pickup, is_trip_time_mismatch, is_zero_distance,
            is_abnormal_speed, is_zero_fare, is_invalid_airport_fee, is_invalid_cbd_fee,
            is_invalid_congestion_fee, is_shared_conflict, is_unknown_zone)
);

-- ===== Bang fact, chia partition theo thang =====
-- khong dat khoa chinh vi du lieu khong co ma chuyen
-- chong trung: nap lai thang nao thi lam trong partition thang do, roi doi soat voi Silver

create table if not exists dw.fact_trip (
    pickup_date_key int not null references dw.dim_date (date_key),
    pickup_hour smallint not null,
    pu_zone_key smallint not null references dw.dim_zone (zone_key),
    do_zone_key smallint not null references dw.dim_zone (zone_key),
    company_key smallint not null references dw.dim_company (company_key),
    trip_type_key smallint not null references dw.dim_trip_type (trip_type_key),
    dq_flag_key smallint not null references dw.dim_dq_flag (dq_flag_key),
    trip_miles real,
    trip_time_sec int,
    wait_time_sec int,                 -- null khi co co F02
    base_passenger_fare numeric(8,2),
    tolls numeric(8,2),
    bcf numeric(8,2),
    sales_tax numeric(8,2),
    congestion_surcharge numeric(8,2),
    airport_fee numeric(8,2),
    cbd_congestion_fee numeric(8,2),
    tips numeric(8,2),
    driver_pay numeric(8,2)
) partition by range (pickup_date_key);

create table if not exists dw.fact_trip_2025_01 partition of dw.fact_trip for values from (20250101) to (20250201);
create table if not exists dw.fact_trip_2025_02 partition of dw.fact_trip for values from (20250201) to (20250301);
create table if not exists dw.fact_trip_2025_03 partition of dw.fact_trip for values from (20250301) to (20250401);
create table if not exists dw.fact_trip_2025_04 partition of dw.fact_trip for values from (20250401) to (20250501);
create table if not exists dw.fact_trip_2025_05 partition of dw.fact_trip for values from (20250501) to (20250601);
create table if not exists dw.fact_trip_2025_06 partition of dw.fact_trip for values from (20250601) to (20250701);
create table if not exists dw.fact_trip_2025_07 partition of dw.fact_trip for values from (20250701) to (20250801);
create table if not exists dw.fact_trip_2025_08 partition of dw.fact_trip for values from (20250801) to (20250901);
create table if not exists dw.fact_trip_2025_09 partition of dw.fact_trip for values from (20250901) to (20251001);
create table if not exists dw.fact_trip_2025_10 partition of dw.fact_trip for values from (20251001) to (20251101);
create table if not exists dw.fact_trip_2025_11 partition of dw.fact_trip for values from (20251101) to (20251201);
create table if not exists dw.fact_trip_2025_12 partition of dw.fact_trip for values from (20251201) to (20260101);

-- ===== Log nap kho, dung de doi soat Silver = fact =====

create table if not exists meta.dw_log (
    run_id varchar(20) not null,
    period varchar(7) not null,        -- vd 2025-01
    silver_rows bigint,
    fact_rows bigint,
    is_matched boolean,
    status varchar(10) not null,
    message text,
    started_at timestamp,
    finished_at timestamp
);