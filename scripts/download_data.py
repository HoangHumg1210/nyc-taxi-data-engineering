from pathlib import Path
from urllib.request import urlopen
import shutil

# Thu muc goc cua project
ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data" / "raw"

DATA_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"


def download_file(filename, url, folder=DATA_DIR):
    destination = folder / filename
    temporary = folder / (filename + ".part")

    if destination.exists() and destination.stat().st_size > 0:
        print(f"Đã có: {filename}")
        return

    print(f"Đang tải: {filename}")

    try:
        with urlopen(url, timeout=120) as response:
            with temporary.open("wb") as output:
                shutil.copyfileobj(response, output, length=8 * 1024 * 1024)

        if temporary.stat().st_size == 0:
            raise ValueError("File rỗng")

        temporary.replace(destination)
        size_mb = destination.stat().st_size / 1024**2
        print(f"Thành công: {filename} ({size_mb:.1f} MB)")

    except Exception as e:
        print(f"Tải thất bại: {filename} - {e}")
        temporary.unlink(missing_ok=True)


YEAR = [2025]
for y in YEAR:
    for month in range(1, 13):
        filename = f"fhvhv_tripdata_{y}-{month:02d}.parquet"
        url = f"{BASE_URL}/trip-data/{filename}"
        download_file(filename, url, DATA_DIR)

download_file(
    "taxi_zone_lookup.csv",
    f"{BASE_URL}/misc/taxi_zone_lookup.csv", DATA_DIR)

download_file(
    "taxi_zones.zip",
    f"{BASE_URL}/misc/taxi_zones.zip", DATA_DIR)

print("Hoàn thành!")