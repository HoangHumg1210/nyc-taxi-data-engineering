"""Dashboard khai thác kho dữ liệu HVFHV. Đọc bảng tổng hợp dw.agg_trip_daily (build_mart.py)
và các bảng meta, nên mỗi biểu đồ chỉ mất vài trăm mili giây.

Chạy: docker compose up -d dashboard  ->  http://localhost:8501
"""
import os

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="NYC HVFHV – Kho dữ liệu", layout="wide")

# Bảng màu phân loại (theo thứ tự cố định, màu đi theo hãng chứ không theo thứ hạng)
COMPANY_COLORS = {"Uber": "#257de0", "Lyft": "#f47230", "Via": "#00b894", "Juno": "#f2a600"}
SINGLE = "#257de0"
TEXT_2 = "#666666"


@st.cache_resource
def connect():
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST", "postgres"), port=os.getenv("POSTGRES_PORT", "5432"),
                            dbname=os.getenv("POSTGRES_DB"), user=os.getenv("POSTGRES_USER"),
                            password=os.getenv("POSTGRES_PASSWORD"))


@st.cache_data(ttl=300)
def query(sql, params=None):
    conn = connect()
    try:
        return pd.read_sql_query(sql, conn, params=params)
    except Exception:
        conn.rollback()
        raise


def axis_chart(base):
    return base.configure_axis(gridColor="#ececec", labelColor=TEXT_2, titleColor=TEXT_2, domain=False) \
               .configure_view(strokeWidth=0).configure_legend(labelColor=TEXT_2, titleColor=TEXT_2, orient="top")


def company_scale(names):
    names = [n for n in COMPANY_COLORS if n in names]
    return alt.Scale(domain=names, range=[COMPANY_COLORS[n] for n in names])


st.title("Dữ liệu chuyến đi xe công nghệ New York (HVFHV)")

try:
    months = query("""select distinct d.year, d.month from dw.agg_trip_daily a
                      join dw.dim_date d on d.date_key = a.pickup_date_key order by 1, 2""")
except Exception as e:
    st.error(f"Chưa đọc được dw.agg_trip_daily. Chạy scripts/build_mart.py trước. ({e})")
    st.stop()
if months.empty:
    st.warning("Kho chưa có dữ liệu tổng hợp. Chạy pipeline hoặc scripts/build_mart.py.")
    st.stop()

labels = [f"{y}-{m:02d}" for y, m in zip(months.year, months.month)]

# ---- Bộ lọc: 1 hàng phía trên các biểu đồ ----
c1, c2 = st.columns([3, 2])
start, end = c1.select_slider("Khoảng thời gian", options=labels, value=(labels[0], labels[-1]))
companies = query("select company_name from dw.dim_company order by company_key").company_name.tolist()
picked = c2.multiselect("Hãng", companies, default=[c for c in companies if c in ("Uber", "Lyft")])
k0, k1 = int(start.replace("-", "")) * 100, int(end.replace("-", "")) * 100 + 99
names = tuple(picked) or tuple(companies)

FILTER = """from dw.agg_trip_daily a
            join dw.dim_date d on d.date_key = a.pickup_date_key
            join dw.dim_company c on c.company_key = a.company_key
            join dw.dim_zone z on z.zone_key = a.pu_zone_key
            where a.pickup_date_key between %(k0)s and %(k1)s and c.company_name in %(names)s"""
P = {"k0": k0, "k1": k1, "names": names}

tab1, tab2, tab3 = st.tabs(["Tổng quan", "Chất lượng dữ liệu", "Trạng thái pipeline"])

with tab1:
    kpi = query(f"""select sum(trips) trips, sum(total_passenger_amount) amount, sum(driver_pay) pay,
                           sum(wait_time_sec_sum)::float / nullif(sum(wait_time_count), 0) / 60 wait_min,
                           100.0 * sum(cbd_trips) / nullif(sum(trips), 0) cbd_pct {FILTER}""", P).iloc[0]
    m = st.columns(5)
    m[0].metric("Số chuyến (triệu)", f"{kpi.trips / 1e6:,.1f}")
    m[1].metric("Khách trả (tỷ USD)", f"{kpi.amount / 1e9:,.2f}")
    m[2].metric("Tài xế nhận (tỷ USD)", f"{kpi.pay / 1e9:,.2f}")
    m[3].metric("Chờ xe TB (phút)", f"{kpi.wait_min:,.1f}")
    m[4].metric("Chuyến vào CBD", f"{kpi.cbd_pct:,.1f}%")

    monthly = query(f"""select to_date(d.year || '-' || d.month || '-01', 'YYYY-MM-DD') thang,
                               c.company_name hang, sum(trips) so_chuyen,
                               sum(base_passenger_fare) tien_cuoc, sum(driver_pay) tai_xe_nhan
                        {FILTER} group by 1, 2 order by 1, 2""", P)
    scale = company_scale(monthly.hang.unique())

    left, right = st.columns(2)
    with left:
        st.subheader("Số chuyến theo tháng (Q1)")
        base = alt.Chart(monthly).encode(
            x=alt.X("thang:T", title=None, axis=alt.Axis(format="%m/%Y")),
            y=alt.Y("so_chuyen:Q", title="Số chuyến"),
            color=alt.Color("hang:N", title="Hãng", scale=scale),
            tooltip=[alt.Tooltip("thang:T", title="Tháng", format="%m/%Y"), alt.Tooltip("hang:N", title="Hãng"),
                     alt.Tooltip("so_chuyen:Q", title="Số chuyến", format=",")])
        st.altair_chart(axis_chart(base.mark_line(strokeWidth=2) + base.mark_point(size=40, filled=True)),
                        use_container_width=True)
    with right:
        st.subheader("Tài xế nhận theo tháng (Q4)")
        base = alt.Chart(monthly).encode(
            x=alt.X("thang:T", title=None, axis=alt.Axis(format="%m/%Y")),
            y=alt.Y("tai_xe_nhan:Q", title="USD"),
            color=alt.Color("hang:N", title="Hãng", scale=scale),
            tooltip=[alt.Tooltip("thang:T", title="Tháng", format="%m/%Y"), alt.Tooltip("hang:N", title="Hãng"),
                     alt.Tooltip("tai_xe_nhan:Q", title="Tài xế nhận", format="$,.0f"),
                     alt.Tooltip("tien_cuoc:Q", title="Tiền cước", format="$,.0f")])
        st.altair_chart(axis_chart(base.mark_line(strokeWidth=2) + base.mark_point(size=40, filled=True)),
                        use_container_width=True)

    left, right = st.columns(2)
    with left:
        st.subheader("Số chuyến theo quận đón (Q2)")
        boro = query(f"""select z.borough quan, sum(trips) so_chuyen {FILTER}
                         group by 1 order by 2 desc""", P)
        boro["ty_le"] = boro.so_chuyen / boro.so_chuyen.sum()
        bars = alt.Chart(boro).mark_bar(color=SINGLE, cornerRadiusEnd=4, size=18).encode(
            x=alt.X("so_chuyen:Q", title="Số chuyến"),
            y=alt.Y("quan:N", sort="-x", title=None),
            tooltip=[alt.Tooltip("quan:N", title="Quận"), alt.Tooltip("so_chuyen:Q", title="Số chuyến", format=","),
                     alt.Tooltip("ty_le:Q", title="Tỷ lệ", format=".1%")])
        text = bars.mark_text(align="left", dx=4, color=TEXT_2).encode(text=alt.Text("ty_le:Q", format=".1%"))
        st.altair_chart(axis_chart(bars + text), use_container_width=True)
    with right:
        st.subheader("Thời gian chờ xe trung bình theo quận (Q3)")
        st.caption("Không tính sân bay Newark (EWR): rất ít chuyến, phần lớn đặt trước nên thời gian chờ khoảng 40 phút.")
        wait = query(f"""select z.borough quan,
                                sum(wait_time_sec_sum)::float / nullif(sum(wait_time_count), 0) / 60 cho_phut
                         {FILTER} and z.borough not in ('Unknown', 'N/A', 'EWR')
                         group by 1 order by 2 desc""", P)
        bars = alt.Chart(wait).mark_bar(color=SINGLE, cornerRadiusEnd=4, size=18).encode(
            x=alt.X("cho_phut:Q", title="Phút"),
            y=alt.Y("quan:N", sort="-x", title=None),
            tooltip=[alt.Tooltip("quan:N", title="Quận"), alt.Tooltip("cho_phut:Q", title="Chờ TB (phút)", format=".2f")])
        text = bars.mark_text(align="left", dx=4, color=TEXT_2).encode(text=alt.Text("cho_phut:Q", format=".1f"))
        st.altair_chart(axis_chart(bars + text), use_container_width=True)

    st.subheader("Phí vào vùng CBD theo tháng (Q5)")
    st.caption("Phí ùn tắc CBD của MTA áp dụng từ 05/01/2025.")
    cbd = query(f"""select lpad(d.month::text, 2, '0') || '/' || d.year thang, d.year, d.month,
                           sum(cbd_congestion_fee) phi_cbd, sum(cbd_trips) so_chuyen_cbd,
                           100.0 * sum(cbd_trips) / sum(trips) ty_le
                    {FILTER} group by 1, 2, 3 order by 2, 3""", P)
    bars = alt.Chart(cbd).mark_bar(color=SINGLE, cornerRadiusEnd=4, size=22).encode(
        x=alt.X("thang:O", title=None, sort=None, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("phi_cbd:Q", title="Phí CBD (USD)"),
        tooltip=[alt.Tooltip("thang:O", title="Tháng"),
                 alt.Tooltip("phi_cbd:Q", title="Phí CBD", format="$,.0f"),
                 alt.Tooltip("so_chuyen_cbd:Q", title="Số chuyến CBD", format=","),
                 alt.Tooltip("ty_le:Q", title="Tỷ lệ chuyến (%)", format=".1f")])
    st.altair_chart(axis_chart(bars), use_container_width=True)

    with st.expander("Bảng số liệu theo tháng và hãng"):
        st.dataframe(monthly, use_container_width=True, hide_index=True)

with tab2:
    st.subheader("Tỷ lệ dòng vi phạm từng quy tắc theo tháng")
    st.caption("R01–R06: dòng bị loại sang quarantine. F01–F11: dòng được giữ nhưng gắn cờ. Ô càng đậm, tỷ lệ vi phạm càng cao.")
    dq = query("""select r.period, r.rule_id, q.rule_name, 100 - r.pass_rate vi_pham, r.failed_rows
                  from meta.dq_result r join meta.dq_rule q using (rule_id)
                  where r.period between %(a)s and %(b)s order by 1, 2""", {"a": start, "b": end})
    heat = alt.Chart(dq, height=460).mark_rect(stroke="white", strokeWidth=2).encode(
        x=alt.X("period:O", title=None, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("rule_id:O", title=None),
        color=alt.Color("vi_pham:Q", title="% vi phạm", scale=alt.Scale(scheme="blues")),
        tooltip=[alt.Tooltip("period:O", title="Kỳ"), alt.Tooltip("rule_id:O", title="Quy tắc"),
                 alt.Tooltip("rule_name:N", title="Tên"), alt.Tooltip("vi_pham:Q", title="% vi phạm", format=".3f"),
                 alt.Tooltip("failed_rows:Q", title="Số dòng", format=",")])
    st.altair_chart(axis_chart(heat), use_container_width=True)

    st.subheader("Kết quả 2 cổng kiểm tra chất lượng (lần chạy gần nhất mỗi kỳ)")
    checks = query("""select distinct on (period, stage, check_name) period, stage, check_name,
                             actual_value, threshold, passed, checked_at
                      from meta.dq_check_log order by period, stage, check_name, checked_at desc""")
    if checks.empty:
        st.info("Chưa có kết quả trong meta.dq_check_log.")
    else:
        summary = checks.groupby(["period", "stage"]).passed.agg(["sum", "count"]).reset_index()
        summary["ket_qua"] = summary.apply(lambda r: "✓ Đạt" if r["sum"] == r["count"]
                                           else f"✗ {r['count'] - r['sum']} kiểm tra không đạt", axis=1)
        st.dataframe(summary.rename(columns={"period": "Kỳ", "stage": "Tầng", "sum": "Đạt", "count": "Tổng",
                                             "ket_qua": "Kết quả"}), use_container_width=True, hide_index=True)
        with st.expander("Chi tiết từng kiểm tra"):
            st.dataframe(checks, use_container_width=True, hide_index=True)

with tab3:
    st.subheader("Trạng thái từng kỳ ở 3 tầng (meta.period_state)")
    state = query("""select period "Kỳ", bronze_status "Bronze", silver_status "Silver", dw_status "DW",
                            bronze_rows "Dòng Bronze", silver_rows "Dòng Silver", fact_rows "Dòng fact",
                            reprocess_reason "Lý do xử lý gần nhất", updated_at "Cập nhật"
                     from meta.period_state order by period""")
    st.dataframe(state, use_container_width=True, hide_index=True)

    st.subheader("Thời gian xử lý mỗi kỳ")
    runtime = query("""select s.period, extract(epoch from s.finished_at - s.started_at) / 60 silver_phut,
                              extract(epoch from d.finished_at - d.started_at) / 60 dw_phut
                       from (select distinct on (period) * from meta.silver_log where status = 'SUCCESS'
                             order by period, finished_at desc) s
                       left join (select distinct on (period) * from meta.dw_log where status = 'SUCCESS'
                                  order by period, finished_at desc) d using (period)
                       order by 1""")
    long = runtime.melt("period", var_name="tang", value_name="phut")
    long["tang"] = long.tang.map({"silver_phut": "Làm sạch Silver", "dw_phut": "Nạp kho"})
    bars = alt.Chart(long).mark_bar(cornerRadiusEnd=4).encode(
        x=alt.X("period:O", title=None),
        y=alt.Y("phut:Q", title="Phút", stack=True),
        color=alt.Color("tang:N", title=None,
                        scale=alt.Scale(domain=["Làm sạch Silver", "Nạp kho"], range=["#257de0", "#f47230"])),
        tooltip=[alt.Tooltip("period:O", title="Kỳ"), alt.Tooltip("tang:N", title="Bước"),
                 alt.Tooltip("phut:Q", title="Phút", format=".1f")])
    st.altair_chart(axis_chart(bars), use_container_width=True)
