--Q1: số chuyến và tiền cước theo tháng, theo hãng

select d.year as nam,
       d.month as thang,
        c.company_name as hang,
        count(*) as so_chuyen,
        sum(f.base_passenger_fare) as tong_tien_cuoc
from dw.fact_trip f
join dw.dim_date d on d.date_key = f.pickup_date_key
join dw.dim_company c on c.company_key = f.company_key
group by d.year, d.month, c.company_name
order by d.year, d.month, company_name

-- Q2. Mỗi quận đón được bao nhiêu chuyến?
select z.borough as quan,
    count(*) as so_chuyen,
    round(100.0 * count(*) / sum(count(*)) over (), 2) as ty_le
from dw.fact_trip f
join dw.dim_zone z on z.zone_key = f.pu_zone_key
group by z.borough
order by so_chuyen desc


-- Q3: thoi gian cho xe trung binh theo quan, theo thang
select d.year as nam,
       d.month as thang,
       z.borough as quan_don,
       round(avg(f.wait_time_sec) / 60.0, 2) as cho_tb_phut,
       count(f.wait_time_sec) as so_chuyen_tinh_duoc
from dw.fact_trip f
join dw.dim_date d on d.date_key = f.pickup_date_key
join dw.dim_zone z on z.zone_key = f.pu_zone_key
group by d.year, d.month, z.borough
order by d.year, d.month, z.borough;

-- Q4: thu nhap tai xe theo thang, theo hang
select d.year as nam,
       d.month as thang,
       c.company_name as hang,
       sum(f.driver_pay) as tong_driver_pay,
       sum(f.tips) as tong_tips,
       round(avg(f.driver_pay + f.tips), 2) as tb_moi_chuyen
from dw.fact_trip f
join dw.dim_date d on d.date_key = f.pickup_date_key
join dw.dim_company c on c.company_key = f.company_key
group by d.year, d.month, c.company_name
order by d.year, d.month, c.company_name;

-- Q5: số chuyến vào vùng CBD và tiền phí theo tháng
select d.year as nam,
       d.month as thang,
       count(*) filter (where f.cbd_congestion_fee > 0) as so_chuyen_cbd,
       round(100.0 * count(*) filter (where f.cbd_congestion_fee > 0) / count(*), 2) as ty_le_phan_tram,
       sum(f.cbd_congestion_fee) as tong_phi_cbd,
       sum(f.congestion_surcharge) as tong_phu_phi_un_tac
from dw.fact_trip f
join dw.dim_date d on d.date_key = f.pickup_date_key
group by d.year, d.month
order by d.year, d.month;


-- Đo thời gian
-- do thoi gian chay 5 truy van Q1-Q5
do $$
declare
    t0 timestamp;
    n bigint;
begin
    -- Q1
    t0 := clock_timestamp();
    select count(*) into n from (
        select d.year, d.month, c.company_name, count(*), sum(f.base_passenger_fare)
        from dw.fact_trip f
        join dw.dim_date d on d.date_key = f.pickup_date_key
        join dw.dim_company c on c.company_key = f.company_key
        group by d.year, d.month, c.company_name
    ) q;
    raise notice 'Q1: % dong, %', n, clock_timestamp() - t0;

    -- Q2
    t0 := clock_timestamp();
    select count(*) into n from (
        select z.borough, count(*)
        from dw.fact_trip f
        join dw.dim_zone z on z.zone_key = f.pu_zone_key
        group by z.borough
    ) q;
    raise notice 'Q2: % dong, %', n, clock_timestamp() - t0;

    -- Q3
    t0 := clock_timestamp();
    select count(*) into n from (
        select d.year, d.month, z.borough, avg(f.wait_time_sec), count(f.wait_time_sec)
        from dw.fact_trip f
        join dw.dim_date d on d.date_key = f.pickup_date_key
        join dw.dim_zone z on z.zone_key = f.pu_zone_key
        group by d.year, d.month, z.borough
    ) q;
    raise notice 'Q3: % dong, %', n, clock_timestamp() - t0;

    -- Q4
    t0 := clock_timestamp();
    select count(*) into n from (
        select d.year, d.month, c.company_name, sum(f.driver_pay), sum(f.tips), avg(f.driver_pay + f.tips)
        from dw.fact_trip f
        join dw.dim_date d on d.date_key = f.pickup_date_key
        join dw.dim_company c on c.company_key = f.company_key
        group by d.year, d.month, c.company_name
    ) q;
    raise notice 'Q4: % dong, %', n, clock_timestamp() - t0;

    -- Q5
    t0 := clock_timestamp();
    select count(*) into n from (
        select d.year, d.month,
               count(*) filter (where f.cbd_congestion_fee > 0),
               sum(f.cbd_congestion_fee), sum(f.congestion_surcharge)
        from dw.fact_trip f
        join dw.dim_date d on d.date_key = f.pickup_date_key
        group by d.year, d.month
    ) q;
    raise notice 'Q5: % dong, %', n, clock_timestamp() - t0;
end $$;