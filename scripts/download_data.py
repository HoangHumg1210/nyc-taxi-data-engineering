import os
import shutil
import sys
from datetime import date
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from state import parse_period

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data" / "raw"
DATA_DIR.mkdir(parents=True, exist_ok=True)
BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
FIRST_PERIOD = "2025-01"      # kỳ đầu tiên của hệ thống


def remote_size(url):
    with urlopen(Request(url, method="HEAD"), timeout=60) as r:
        return int(r.headers.get("Content-Length", 0))


def is_published(url):
    """TLC đã công bố file chưa? File chưa có thì CloudFront trả 403/404."""
    try:
        return remote_size(url) > 0
    except HTTPError as e:
        if e.code in (403, 404):
            return False
        raise


def all_periods_until_now():
    """Mọi kỳ từ FIRST_PERIOD đến tháng hiện tại."""
    y, m = parse_period(FIRST_PERIOD)
    m = int(m)
    today = date.today()
    out = []
    while (y, m) <= (today.year, today.month):
        out.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def download_file(filename, url, folder=DATA_DIR):
    destination = folder / filename
    temporary = folder / (filename + ".part")

    if destination.exists() and destination.stat().st_size > 0:
        try:
            size = remote_size(url)
        except Exception as e:
            print(f"Đã có: {filename} (không kiểm tra được bản trên TLC: {e})")
            return True
        if size == destination.stat().st_size:
            print(f"Đã có: {filename}, giống bản trên TLC")
            return True
        print(f"{filename}: kích thước trên TLC khác file đang có -> tải lại")

    print(f"Đang tải: {filename}")
    try:
        with urlopen(url, timeout=120) as response, temporary.open("wb") as output:
            shutil.copyfileobj(response, output, length=8 * 1024 * 1024)
        if temporary.stat().st_size == 0:
            raise ValueError("File rỗng")
        temporary.replace(destination)
        print(f"Thành công: {filename} ({destination.stat().st_size / 1024**2:.1f} MB)")
        return True
    except Exception as e:
        print(f"Tải thất bại: {filename} - {e}")
        temporary.unlink(missing_ok=True)
        return False


# Ví dụ: download_data.py 2026-01 -> tải đúng kỳ đó, TLC chưa công bố thì báo lỗi
#         download_data.py         -> tải mọi kỳ từ FIRST_PERIOD đến nay, kỳ nào chưa công bố thì bỏ qua
explicit = bool(sys.argv[1:])
periods = sys.argv[1:] or all_periods_until_now()

ok = True
for p in periods:
    parse_period(p)
    name = f"fhvhv_tripdata_{p}.parquet"
    url = f"{BASE_URL}/trip-data/{name}"
    if not explicit and not (DATA_DIR / name).exists() and not is_published(url):
        print(f"Chưa công bố: {name} -> bỏ qua")
        continue
    ok = download_file(name, url) and ok
ok = download_file("taxi_zone_lookup.csv", f"{BASE_URL}/misc/taxi_zone_lookup.csv") and ok
ok = download_file("taxi_zones.zip", f"{BASE_URL}/misc/taxi_zones.zip") and ok

print("Hoàn thành!")
if not ok:
    sys.exit(1)   # báo lỗi cho Airflow