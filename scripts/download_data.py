import shutil
import sys
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data" / "raw"
DATA_DIR.mkdir(parents=True, exist_ok=True)
BASE_URL = "https://d37ci6vzurychx.cloudfront.net"


def remote_size(url):
    with urlopen(Request(url, method="HEAD"), timeout=60) as r:
        return int(r.headers.get("Content-Length", 0))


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


# Ví dụ: download_data.py 2025-05 (không truyền thì tải cả 12 tháng)
periods = sys.argv[1:] or [f"2025-{m:02d}" for m in range(1, 13)]

ok = True
for p in periods:
    name = f"fhvhv_tripdata_{p}.parquet"
    ok = download_file(name, f"{BASE_URL}/trip-data/{name}") and ok
ok = download_file("taxi_zone_lookup.csv", f"{BASE_URL}/misc/taxi_zone_lookup.csv") and ok
ok = download_file("taxi_zones.zip", f"{BASE_URL}/misc/taxi_zones.zip") and ok

print("Hoàn thành!")
if not ok:
    sys.exit(1)   # báo lỗi cho Airflow