"""Kiểm tra phần biến đổi Silver -> fact (scripts/dw_transform.py) và lịch nghỉ lễ của dim_date."""
from datetime import date

from conftest import ZONE_IDS
from dw_transform import FACT_COLS, holidays, to_fact
from rules import check_rules, standardize


def fact_row(make_raw, change):
    silver = check_rules(standardize(make_raw(change)), 2025, 3, ZONE_IDS)
    return to_fact(silver).collect()[0].asDict()


def test_cot_fact_dung_thu_tu_copy(make_raw):
    silver = check_rules(standardize(make_raw({})), 2025, 3, ZONE_IDS)
    assert to_fact(silver).columns == FACT_COLS


def test_khoa_ngay_gio_hang(make_raw):
    row = fact_row(make_raw, {})
    assert row["pickup_date_key"] == 20250305
    assert row["pickup_hour"] == 10
    assert row["company_key"] == 3           # HV0003 -> 3
    assert row["wait_time_sec"] == 300
    assert row["trip_type_key"] == 0         # 5 cờ đều N
    assert row["dq_flag_key"] == 0           # không có cờ chất lượng


def test_ma_hoa_bit_trip_type(make_raw):
    # bit 0 = shared_request, bit 4 = wav_match -> 1 + 16 = 17
    row = fact_row(make_raw, {"shared_request_flag": "Y", "wav_match_flag": "Y"})
    assert row["trip_type_key"] == 17


def test_ma_hoa_bit_dq_flag(make_raw):
    # F04 (quãng đường 0) là bit 3 -> 8
    assert fact_row(make_raw, {"trip_miles": "0"})["dq_flag_key"] == 8
    # F02 là bit 1 -> 2, và thời gian chờ để trống
    row = fact_row(make_raw, {"request_datetime": "2025-03-05 10:10:00"})
    assert row["dq_flag_key"] == 2
    assert row["wait_time_sec"] is None


def test_ngay_le_2025_khop_lich_opm():
    assert sorted(holidays(2025)) == [
        date(2025, 1, 1), date(2025, 1, 20), date(2025, 2, 17), date(2025, 5, 26),
        date(2025, 6, 19), date(2025, 7, 4), date(2025, 9, 1), date(2025, 10, 13),
        date(2025, 11, 11), date(2025, 11, 27), date(2025, 12, 25)]


def test_ngay_le_roi_vao_cuoi_tuan_duoc_nghi_bu():
    h = holidays(2026)
    assert h[date(2026, 7, 3)] == "Independence Day"     # 04/07/2026 là thứ Bảy -> nghỉ thứ Sáu
    assert len(h) == 11
