"""Kiểm tra cách đọc mã kỳ (scripts/state.py)."""
import pytest
from state import get_sha256, parse_period, periods_from_args


def test_doc_ma_ky():
    assert parse_period("2025-01") == (2025, "01")
    assert parse_period("2026-12") == (2026, "12")


@pytest.mark.parametrize("bad", ["2026-13", "2026-00", "26-01", "2026-1", "2026/01", ""])
def test_ma_ky_sai_thi_bao_loi(bad):
    with pytest.raises(ValueError):
        parse_period(bad)


def test_tham_so_dong_lenh():
    assert periods_from_args(["2025-05", "2026-01"]) == ["2025-05", "2026-01"]
    with pytest.raises(ValueError):
        periods_from_args(["2025-5"])


def test_sha256_doi_khi_noi_dung_doi(tmp_path):
    f = tmp_path / "a.parquet"
    f.write_bytes(b"du lieu cu")
    cu = get_sha256(f)
    f.write_bytes(b"du lieu moi")
    assert get_sha256(f) != cu
    assert len(cu) == 64
