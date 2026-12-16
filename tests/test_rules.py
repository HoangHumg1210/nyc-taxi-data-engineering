"""Kiểm tra quy tắc làm sạch Silver (scripts/rules.py): mỗi quy tắc R/F có 1 dòng vi phạm và 1 dòng hợp lệ."""
import pytest
from conftest import ZONE_IDS
from rules import FLAG_RULES, check_rules, standardize


def run(make_raw, *changes, year=2025, month=3):
    """Chạy chuẩn hoá + quy tắc, trả về list dict (mỗi dòng 1 dict)."""
    df = check_rules(standardize(make_raw(*changes)), year, month, ZONE_IDS)
    return [r.asDict() for r in df.collect()]


def flags_on(row):
    """Danh sách mã cờ F đang bật của 1 dòng."""
    return sorted(rid for rid, col in FLAG_RULES.items() if row[col])


def test_dong_hop_le_khong_bi_loai_khong_co_co(make_raw):
    row = run(make_raw, {})[0]
    assert row["reject_reason"] is None
    assert flags_on(row) == []
    assert row["company"] == "Uber"
    assert row["trip_duration_min"] == 20.0
    assert row["wait_time_min"] == 5.0
    # tổng khách trả = cước + cầu đường + bcf + thuế + ùn tắc + sân bay + CBD + tip
    assert row["total_passenger_amount"] == pytest.approx(20 + 0.5 + 1.8 + 2.75)


def test_thieu_cot_thi_dung(make_raw):
    with pytest.raises(Exception, match="Thiếu cột"):
        standardize(make_raw({}).drop("trip_time"))


@pytest.mark.parametrize("change, expected", [
    ({"pickup_datetime": None}, "R02"),
    ({"PULocationID": None}, "R02"),
    ({"hvfhs_license_num": "HV0009"}, "R03"),             # hãng không có trong danh mục
    ({"DOLocationID": "999"}, "R03"),                     # khu vực không có trong danh mục
    ({"wav_match_flag": "X"}, "R03"),                     # cờ khác Y/N
    ({"pickup_datetime": "2025-04-01 00:10:00",
      "dropoff_datetime": "2025-04-01 00:30:00"}, "R04"),  # file tháng 3 mà giờ đón tháng 4
    ({"trip_time": "0"}, "R05"),
    ({"base_passenger_fare": "-5"}, "R06"),
    ({"driver_pay": "-1"}, "R06"),
])
def test_quy_tac_loai_bo(make_raw, change, expected):
    assert run(make_raw, change)[0]["reject_reason"] == expected


def test_vi_pham_nhieu_quy_tac_thi_ghi_quy_tac_dau_tien(make_raw):
    # vừa thiếu giờ đón (R02) vừa sai mã hãng (R03) -> ghi R02
    row = run(make_raw, {"pickup_datetime": None, "hvfhs_license_num": "HV0009"})[0]
    assert row["reject_reason"] == "R02"


@pytest.mark.parametrize("change, expected", [
    ({"request_datetime": "2025-03-05 10:10:00"}, ["F02"]),           # đặt xe sau khi đón
    ({"trip_time": "2000"}, ["F03"]),                                 # lệch 800 giây > 120
    ({"trip_miles": "0"}, ["F04"]),
    ({"trip_miles": "100"}, ["F05"]),                                 # 300 dặm/giờ
    ({"trip_miles": "2", "trip_time": "7300",
      "dropoff_datetime": "2025-03-05 12:06:40"}, ["F05"]),           # chậm < 1 dặm/giờ
    ({"base_passenger_fare": "0"}, ["F06"]),
    ({"airport_fee": "2.5"}, ["F07"]),                                # có phí sân bay nhưng không ở sân bay
    ({"airport_fee": "3"}, ["F07"]),                                  # mức phí không tồn tại
    ({"cbd_congestion_fee": "0.75"}, ["F08"]),
    ({"congestion_surcharge": "1"}, ["F09"]),
    ({"access_a_ride_flag": "Y"}, ["F09"]),                           # chuyến MTA vẫn bị thu phụ phí
    ({"shared_match_flag": "Y", "shared_request_flag": "N"}, ["F10"]),
    ({"PULocationID": "264"}, ["F11"]),
])
def test_quy_tac_gan_co(make_raw, change, expected):
    row = run(make_raw, change)[0]
    assert row["reject_reason"] is None        # gắn cờ thì vẫn giữ dòng
    assert flags_on(row) == expected


def test_phi_san_bay_hop_le_khi_don_o_san_bay(make_raw):
    row = run(make_raw, {"PULocationID": "132", "airport_fee": "2.5"})[0]   # JFK
    assert flags_on(row) == []


def test_doi_gio_gio_tra_truoc_gio_don(make_raw):
    # Chủ nhật 02/11/2025 hết giờ mùa hè: 01:50 đón, 01:10 trả (đồng hồ lùi 1 tiếng)
    row = run(make_raw, {"request_datetime": "2025-11-02 01:45:00",
                         "pickup_datetime": "2025-11-02 01:50:00",
                         "dropoff_datetime": "2025-11-02 01:10:00",
                         "trip_time": "1200"}, month=11)[0]
    assert flags_on(row) == ["F01"]            # F01 bật, F03 không tính chồng
    assert row["trip_duration_min"] == 20.0    # thời lượng lấy từ trip_time


def test_ky_2026_khong_bi_nham_sang_2025(make_raw):
    change = {"request_datetime": "2026-01-10 08:00:00", "pickup_datetime": "2026-01-10 08:05:00",
              "dropoff_datetime": "2026-01-10 08:25:00"}
    assert run(make_raw, change, year=2026, month=1)[0]["reject_reason"] is None
    # cùng dòng đó mà xử lý như kỳ 2025-01 thì sai tháng -> R04
    assert run(make_raw, change, year=2025, month=1)[0]["reject_reason"] == "R04"
