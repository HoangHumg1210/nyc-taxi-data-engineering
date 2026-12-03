-- ===== dim_date: 365 ngay nam 2025 =====
-- ngay le: lich nghi le lien bang 2025 cua OPM (11 ngay theo 5 U.S.C. 6103)
-- Inauguration Day 20/01 trung ngay voi Birthday of Martin Luther King, Jr. nen chi ghi 1 ten

insert into dw.dim_date
select
    to_char(d, 'YYYYMMDD')::int as date_key,
    d::date as full_date,
    extract(isodow from d)::smallint as day_of_week,
    trim(to_char(d, 'Day')) as day_name,
    extract(isodow from d) in (6, 7) as is_weekend,
    h.holiday_name is not null as is_holiday,
    h.holiday_name,
    extract(week from d)::smallint as week_of_year,
    extract(month from d)::smallint as month,
    trim(to_char(d, 'Month')) as month_name,
    extract(quarter from d)::smallint as quarter,
    extract(year from d)::smallint as year
from generate_series('2025-01-01'::date, '2025-12-31'::date, interval '1 day') as d
left join (values
    ('2025-01-01'::date, 'New Year''s Day'),
    ('2025-01-20'::date, 'Birthday of Martin Luther King, Jr.'),
    ('2025-02-17'::date, 'Washington''s Birthday'),
    ('2025-05-26'::date, 'Memorial Day'),
    ('2025-06-19'::date, 'Juneteenth National Independence Day'),
    ('2025-07-04'::date, 'Independence Day'),
    ('2025-09-01'::date, 'Labor Day'),
    ('2025-10-13'::date, 'Columbus Day'),
    ('2025-11-11'::date, 'Veterans Day'),
    ('2025-11-27'::date, 'Thanksgiving Day'),
    ('2025-12-25'::date, 'Christmas Day')
) as h(holiday_date, holiday_name) on h.holiday_date = d::date
on conflict (date_key) do nothing;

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

-- ===== kiem tra =====
select 'dim_date' as bang, count(*) as so_dong from dw.dim_date
union all select 'dim_company', count(*) from dw.dim_company
union all select 'dim_trip_type', count(*) from dw.dim_trip_type
union all select 'dim_dq_flag', count(*) from dw.dim_dq_flag;
